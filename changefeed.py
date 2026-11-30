"""SQLite key/value commits with durable ordered change delivery and acknowledgements."""
import heapq
import json
import os
import secrets
import sqlite3
import time
from contextlib import closing


def _namespace_of(key):
    # A key belongs to the nonempty text before its first "/" when both sides
    # are nonempty ("blue/a/b" -> "blue"); every other key is full-feed only.
    slash = key.find("/")
    if 0 < slash < len(key) - 1:
        return key[:slash]
    return None


def _check_text(value, what):
    if not isinstance(value, str) or not value:
        raise ValueError(what + " must be a nonempty string")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError(what + " must be encodable as UTF-8") from None


class ObservationConflict(ValueError):
    """Raised when a committed change touched an observed range after its cut."""


class LogCommitTooLarge(Exception):
    """The value payload of a single commit exceeds the configured hot budget."""


class ColdStorageUnavailable(Exception):
    """A request needs cold-tier payload bytes that the cold disk cannot serve."""


# Test-only hooks around the durable boundaries of a cold-tier offload and the
# middle of a cold read. Hooks run inside the registering process; subprocesses
# use the CHANGEFEED_TIER_CRASH environment variable with the pre/post commit
# point names, or CHANGEFEED_TIER_READ_GATE for a file-based read barrier.
#   pre_commit: cold archive durable, primary transaction not yet committed;
#   post_commit: primary commit durable, response not yet returned;
#   cold_read: both read transactions are open and the bytes are fetched.
_tier_hooks = {}


def set_tier_hook(point, hook):
    """Register a zero-argument test hook at an internal tiering boundary."""
    if point not in ("pre_commit", "post_commit", "cold_read"):
        raise ValueError("unknown tier hook point")
    _tier_hooks[point] = hook


def _tier_crash_point(point):
    hook = _tier_hooks.get(point)
    if hook is not None:
        hook()
    if point in ("pre_commit", "post_commit") \
            and os.environ.get("CHANGEFEED_TIER_CRASH") == point:
        raise RuntimeError("injected tier failure at " + point)
    if point == "cold_read":
        # Cross-process deterministic barrier: the reader announces readiness
        # next to the gate file and waits until an operator (the test) removes
        # the gate, holding its primary and cold read locks the whole time.
        gate = os.environ.get("CHANGEFEED_TIER_READ_GATE")
        if gate:
            with open(gate + ".ready", "w"):
                pass
            while os.path.exists(gate):
                time.sleep(0.02)


class ChangeFeed:
    _MAX_BOOTSTRAPS = 4
    _MAX_SCOPES = 8
    _MAX_PARALLEL = 32
    _MAX_OBSERVATIONS = 16
    _MAX_BATCH_CONSUMERS = 32
    _OBSERVATION_WINDOW = 512
    _MAX_BATCH_OPS = 64
    _MAX_OBSERVE_RANGES = 8
    _MAX_OBSERVE_ROWS = 256
    _MAX_KEY_BYTES = 256
    _MAX_VALUE_BYTES = 4096
    _MIN_HOT_BYTES = 1
    _MAX_HOT_BYTES = 64 * 1024 * 1024

    def __init__(self, path, clock=None, _allow_tiered=False):
        # ``clock`` is a zero-argument callable returning non-regressing
        # seconds. It is stored in the database file as absolute deadlines, so
        # every connection (including processes that reopen the database) must
        # share the same time base; the default is the system wall clock.
        self._clock = time.time if clock is None else clock
        self.path = str(path)
        self._tiered = False
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS changes (seq INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL, operation TEXT NOT NULL CHECK(operation IN ('put','delete')), old_value BLOB, new_value BLOB);
                CREATE TABLE IF NOT EXISTS consumers (name TEXT PRIMARY KEY, ack INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS bootstraps (ticket TEXT PRIMARY KEY, consumer TEXT NOT NULL UNIQUE, cut INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS bootstrap_items (ticket TEXT NOT NULL, key TEXT NOT NULL, value BLOB NOT NULL, PRIMARY KEY (ticket, key)) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS meta (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS consumer_scopes (consumer TEXT NOT NULL, namespace TEXT NOT NULL, PRIMARY KEY (consumer, namespace)) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS parallel_consumers (name TEXT PRIMARY KEY, start_seq INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS parallel_scopes (consumer TEXT NOT NULL, namespace TEXT NOT NULL, PRIMARY KEY (consumer, namespace)) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS parallel_keys (consumer TEXT NOT NULL, key TEXT NOT NULL, done_seq INTEGER NOT NULL, PRIMARY KEY (consumer, key)) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS parallel_claims (token TEXT PRIMARY KEY, consumer TEXT NOT NULL, seq INTEGER NOT NULL, key TEXT NOT NULL, expires_at REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS observations (ticket TEXT PRIMARY KEY, cut INTEGER NOT NULL, conflicted INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE IF NOT EXISTS observation_ranges (ticket TEXT NOT NULL, lower TEXT NOT NULL, upper TEXT NOT NULL, PRIMARY KEY (ticket, lower)) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS batch_consumers (name TEXT PRIMARY KEY, ack INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS tier_config (
                    id INTEGER PRIMARY KEY CHECK(id=1),
                    cold_dir TEXT NOT NULL,
                    hot_bytes INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cold_groups (
                    group_tail INTEGER PRIMARY KEY,
                    archive_id INTEGER NOT NULL,
                    payload_bytes INTEGER NOT NULL,
                    referenced_bytes INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS cold_row_bytes (
                    seq INTEGER PRIMARY KEY,
                    nbytes INTEGER NOT NULL
                ) WITHOUT ROWID;
            """)
            # Databases written before scoped delivery gain the namespace column
            # in place; their old rows keep NULL and simply never match a scope.
            if "ns" not in [row[1] for row in db.execute("PRAGMA table_info(changes)")]:
                db.execute("ALTER TABLE changes ADD COLUMN ns TEXT")
            # Batch commits stamp every row of the transaction with the group's
            # final sequence; legacy/single-key rows stay NULL and each forms its
            # own group (COALESCE(commit_tail, seq) on every read path).
            if "commit_tail" not in [row[1] for row in db.execute("PRAGMA table_info(changes)")]:
                db.execute("ALTER TABLE changes ADD COLUMN commit_tail INTEGER")
            db.executescript("""
                CREATE INDEX IF NOT EXISTS changes_ns ON changes(ns);
                CREATE INDEX IF NOT EXISTS changes_ns_key_seq ON changes(ns, key, seq);
                CREATE INDEX IF NOT EXISTS changes_commit_tail ON changes(commit_tail) WHERE commit_tail IS NOT NULL;
                CREATE INDEX IF NOT EXISTS consumer_scopes_namespace ON consumer_scopes(namespace);
                CREATE INDEX IF NOT EXISTS parallel_scopes_namespace ON parallel_scopes(namespace);
                CREATE INDEX IF NOT EXISTS parallel_claims_consumer_key ON parallel_claims(consumer, key);
                CREATE INDEX IF NOT EXISTS parallel_claims_expires ON parallel_claims(expires_at);
                CREATE INDEX IF NOT EXISTS observation_ranges_bounds ON observation_ranges(lower, upper);
                CREATE INDEX IF NOT EXISTS cold_groups_archive ON cold_groups(archive_id);
            """)
        # A tiered database must always come through ChangeFeed.tiered so the
        # hot-budget and cold-disk contract can never be silently bypassed.
        tiered = self._has_tier_config()
        if tiered and not _allow_tiered:
            raise ValueError(
                "this database is tiered; open it with ChangeFeed.tiered(path)")
        self._tiered = tiered

    def _db(self): return sqlite3.connect(self.path)

    @classmethod
    def managed(cls, control_path, *, source=None, clock=None):
        """Open (or first enable) a ChangeFeed whose primary file can relocate.

        Pass an existing database as ``source`` the first time; afterwards only
        the immutable ``control_path`` is needed. The returned object keeps the
        full business interface and follows every committed cutover, including
        objects opened in this process before the switch.
        """
        return _ManagedChangeFeed(control_path, source=source, clock=clock)

    # ------------------------------------------------------------------
    # Hot/cold tiered storage: retained event value payloads are spilled to a
    # separate local archive database once their on-primary footprint crosses
    # a fixed hot budget. All identity, sequence, KV, lease and subscription
    # state stays in the primary; only old/new value bytes move.
    # ------------------------------------------------------------------

    @classmethod
    def tiered(cls, path, *, cold_dir=None, hot_bytes=None, clock=None):
        """Open (or first enable) a ChangeFeed with a hot byte budget.

        The first call supplies a local archive directory and a hot budget of
        1..64 MiB; later reopenings pass only ``path`` (and optionally the
        clock). The cold directory is pinned by its absolute path in the
        primary and is never silently recreated when the cold disk is missing.
        """
        primary = _plain_path(path, "path")
        feed = cls(primary, clock=clock, _allow_tiered=True)
        with closing(feed._db()) as probe:
            already_tiered = probe.execute(
                "SELECT 1 FROM tier_config WHERE id=1").fetchone() is not None
        if not already_tiered:
            # Rollback-journal mode turns a collector's commit into a real
            # synchronization point: it blocks until every read transaction that
            # already selected the about-to-be-deleted bytes has finished, so
            # collection never strands an in-flight, still-valid read.
            with closing(feed._db()) as mode_db:
                mode_db.execute("PRAGMA journal_mode=DELETE")
        with closing(feed._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT cold_dir, hot_bytes FROM tier_config WHERE id=1").fetchone()
            if row is None:
                if cold_dir is None or hot_bytes is None:
                    raise ValueError(
                        "cold_dir and hot_bytes are required when enabling tiering for the first time")
                if type(hot_bytes) is bool or not isinstance(hot_bytes, int):
                    raise ValueError("hot_bytes must be a non-boolean integer")
                if not feed._MIN_HOT_BYTES <= hot_bytes <= feed._MAX_HOT_BYTES:
                    raise ValueError(
                        "hot_bytes must be between %d and %d"
                        % (feed._MIN_HOT_BYTES, feed._MAX_HOT_BYTES))
                cold_abs = _plain_path(cold_dir, "cold_dir")
                # A managed source already carries relocation capture machinery;
                # tiered stores are an independent deployment, never a source.
                if db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='_relocation_marks'"
                    ).fetchone() is not None or db.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='_relay_log'"
                    ).fetchone() is not None:
                    raise ValueError("managed relocation databases cannot be enabled as tiered stores")
                retained = feed._payload_sum(db)
                if retained > hot_bytes:
                    raise ValueError(
                        "retained event payloads (%d bytes) already exceed the hot budget (%d bytes)"
                        % (retained, hot_bytes))
                # The archive is created while the cold disk is known good; an
                # unavailable disk aborts the whole enablement, leaving the
                # original database fully usable as a plain ChangeFeed.
                feed._init_cold_archive(cold_abs)
                db.execute("INSERT INTO tier_config(id,cold_dir,hot_bytes) VALUES(1,?,?)",
                           (cold_abs, hot_bytes))
                db.execute("INSERT OR IGNORE INTO meta(name,value) VALUES('hot_used',0)")
                db.execute("UPDATE meta SET value=? WHERE name='hot_used'", (retained,))
            else:
                stored_dir, stored_budget = row
                if cold_dir is not None and _plain_path(cold_dir, "cold_dir") != stored_dir:
                    raise ValueError("cold_dir does not match the persisted tier configuration")
                if hot_bytes is not None:
                    if type(hot_bytes) is bool or not isinstance(hot_bytes, int) \
                            or hot_bytes != stored_budget:
                        raise ValueError("hot_bytes does not match the persisted tier configuration")
                # The cold disk may be offline on reopen: the primary alone is
                # enough to open, and the missing archive must not be recreated.
        feed._tiered = True
        return feed

    @staticmethod
    def _payload_len(value):
        return 0 if value is None else len(value)

    @staticmethod
    def _payload_sum(db):
        # Only the retained value bytes on the fast disk count; the KV table,
        # bootstrap snapshots and SQLite page overhead are excluded.
        row = db.execute(
            "SELECT COALESCE(SUM(length(old_value)),0) + COALESCE(SUM(length(new_value)),0)"
            " FROM changes").fetchone()
        return int(row[0])

    def _require_tiered(self):
        if not getattr(self, "_tiered", False):
            raise RuntimeError("tiered operation on a non-tiered ChangeFeed")

    def _tier_settings(self, db):
        row = db.execute("SELECT cold_dir, hot_bytes FROM tier_config WHERE id=1").fetchone()
        if row is None:
            raise RuntimeError("database is not tiered")
        return row[0], row[1]

    def _cold_archive_path(self, db):
        cold_dir, _ = self._tier_settings(db)
        return os.path.join(cold_dir, "cold-archive.db")

    def _cold_connect(self, db):
        # Every cold operation opens its own short-lived connection so the
        # object is safe across processes and never holds an offline disk open.
        archive = self._cold_archive_path(db)
        if not os.path.isfile(archive):
            # An enabled-but-missing archive is never rebuilt as an empty file:
            # callers must retry after the operator restores the cold disk.
            raise ColdStorageUnavailable("cold archive is missing: " + archive)
        try:
            cold = sqlite3.connect(archive, timeout=30)
            cold.execute("PRAGMA busy_timeout=30000")
            cold.execute("SELECT 1 FROM cold_payloads LIMIT 1")
        except sqlite3.Error as exc:
            raise ColdStorageUnavailable("cold storage is unavailable: " + str(exc)) from None
        return cold

    @staticmethod
    def _init_cold_archive(cold_dir):
        try:
            os.makedirs(cold_dir, exist_ok=True)
            archive = os.path.join(cold_dir, "cold-archive.db")
            with closing(sqlite3.connect(archive, timeout=30)) as cold:
                cold.execute("PRAGMA busy_timeout=30000")
                # Rollback-journal (not WAL) mode: a collector that deletes an
                # archive unit must wait at commit for every reader already
                # serving its bytes, so collection can never strand a selected,
                # still-referenced read.
                cold.execute("PRAGMA journal_mode=DELETE")
                cold.executescript("""
                    CREATE TABLE IF NOT EXISTS cold_archives (
                        archive_id INTEGER PRIMARY KEY,
                        group_tail INTEGER NOT NULL,
                        payload_bytes INTEGER NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS cold_payloads (
                        archive_id INTEGER NOT NULL,
                        seq INTEGER NOT NULL,
                        old_value BLOB,
                        new_value BLOB,
                        PRIMARY KEY (archive_id, seq)
                    ) WITHOUT ROWID;
                """)
        except OSError as exc:
            raise ColdStorageUnavailable("cold storage cannot be created: " + str(exc)) from None
        except sqlite3.Error:
            raise ColdStorageUnavailable("cold storage cannot be created") from None

    def _has_tier_config(self):
        with closing(self._db()) as db:
            return db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tier_config'").fetchone() is not None \
                and db.execute("SELECT 1 FROM tier_config WHERE id=1").fetchone() is not None

    def _hot_used(self, db):
        row = db.execute("SELECT value FROM meta WHERE name='hot_used'").fetchone()
        return 0 if row is None else int(row[0])

    def _bump_hot_used(self, db, delta):
        db.execute("INSERT OR IGNORE INTO meta(name,value) VALUES('hot_used',0)")
        db.execute("UPDATE meta SET value=value+? WHERE name='hot_used'", (delta,))

    def log_storage(self):
        """Return ``(hot, cold)`` retained event payload bytes per tier."""
        with closing(self._db()) as db:
            db.execute("BEGIN")
            if not self._has_tier_config():
                return self._payload_sum(db), 0
            hot = self._hot_used(db)
            # Only bytes still referenced by retained rows are billed; archive
            # units waiting for collect_cold keep their disk space but no longer
            # count once prune released the last referencing row.
            cold = db.execute(
                "SELECT COALESCE(SUM(referenced_bytes),0) FROM cold_groups").fetchone()[0]
            return int(hot), int(cold)

    def _offload_group(self, db, group_tail, cold):
        # Move the whole retained group's value payloads into the caller's open
        # cold transaction and mark the group cold in the (still open) primary
        # transaction. Neither side commits here, so a failure anywhere leaves
        # both tiers exactly as they were before the write.
        rows = db.execute(
            "SELECT seq, old_value, new_value FROM changes"
            " WHERE commit_tail=? OR (commit_tail IS NULL AND seq=?) ORDER BY seq",
            (group_tail, group_tail)).fetchall()
        if not rows:
            return 0
        payload_bytes = sum(self._payload_len(old) + self._payload_len(new)
                            for _, old, new in rows)
        archive_id = group_tail
        # An archive with the same id can only be an orphan left by a process
        # killed before the primary committed; overwrite it.
        cold.execute("DELETE FROM cold_payloads WHERE archive_id=?", (archive_id,))
        cold.execute("DELETE FROM cold_archives WHERE archive_id=?", (archive_id,))
        cold.execute("INSERT INTO cold_archives VALUES(?,?,?)",
                     (archive_id, group_tail, payload_bytes))
        cold.executemany(
            "INSERT INTO cold_payloads(archive_id,seq,old_value,new_value) VALUES(?,?,?,?)",
            ((archive_id, seq, old, new) for seq, old, new in rows))
        db.execute(
            "INSERT OR REPLACE INTO cold_groups(group_tail,archive_id,payload_bytes,referenced_bytes)"
            " VALUES(?,?,?,?)",
            (group_tail, archive_id, payload_bytes, payload_bytes))
        db.executemany(
            "INSERT OR REPLACE INTO cold_row_bytes(seq,nbytes) VALUES(?,?)",
            ((seq, self._payload_len(old) + self._payload_len(new))
             for seq, old, new in rows))
        db.execute(
            "UPDATE changes SET old_value=NULL, new_value=NULL"
            " WHERE commit_tail=? OR (commit_tail IS NULL AND seq=?)",
            (group_tail, group_tail))
        self._bump_hot_used(db, -payload_bytes)
        return payload_bytes

    def _enforce_hot_budget(self, db, new_payload_bytes):
        # Called inside the primary write transaction after the new events are
        # inserted. A single commit larger than the whole budget can never be
        # served; otherwise whole oldest retained hot groups move cold until
        # the new commit fits, and the new commit always stays hot.
        _cold_dir, hot_bytes = self._tier_settings(db)
        if new_payload_bytes > hot_bytes:
            raise LogCommitTooLarge(
                "commit payload of %d bytes exceeds the hot budget of %d bytes"
                % (new_payload_bytes, hot_bytes))
        current = self._hot_used(db) + new_payload_bytes
        if current <= hot_bytes:
            self._bump_hot_used(db, new_payload_bytes)
            return
        # Spilling is required, so this write cannot succeed without a writable
        # cold disk. The cold write lock is taken while the primary write
        # transaction is held; collect_cold takes its locks in the same order
        # (primary first, cold second), so a collector can never remove an
        # archive a concurrent spill is about to reference.
        cold = self._cold_connect(db)
        try:
            try:
                cold.execute("BEGIN IMMEDIATE")
                while current > hot_bytes:
                    # The oldest surviving change belongs to the oldest retained
                    # group. Only groups still carrying hot payloads (no
                    # cold_groups row) are eligible: already-cold groups hold no
                    # hot bytes to free.
                    row = db.execute(
                        "SELECT COALESCE(c.commit_tail, c.seq) FROM changes c"
                        " WHERE NOT EXISTS (SELECT 1 FROM cold_groups g"
                        " WHERE g.group_tail=COALESCE(c.commit_tail,c.seq))"
                        " ORDER BY c.seq LIMIT 1").fetchone()
                    if row is None:
                        raise ColdStorageUnavailable(
                            "no retained hot group remains to free for the hot budget")
                    group_tail = row[0]
                    if group_tail >= self._watermark(db):
                        # The new commit itself is the only candidate; it stays hot.
                        raise ColdStorageUnavailable(
                            "the cold tier is required but no older group can be moved")
                    current -= self._offload_group(db, group_tail, cold)
                cold.commit()
            except sqlite3.Error:
                cold.rollback()
                raise ColdStorageUnavailable(
                    "cold storage rejected the archive write") from None
        except BaseException:
            cold.close()
            raise
        cold.close()
        # The cold bytes are durable; a crash from here on leaves a collectible
        # orphan when the primary commit never lands, while a committed primary
        # already carries every matching cold_groups reference.
        _tier_crash_point("pre_commit")
        self._bump_hot_used(db, new_payload_bytes)

    def _load_cold_payloads(self, db, events):
        # Fill ``old``/``new`` for the events whose groups are cold. Every cold
        # group selected by this read must be fully servable: a missing archive
        # or payload fails the whole call rather than returning a partial page.
        by_tail = {}
        for event in events:
            tail = event.get("_group_tail")
            if tail is not None and event["old"] is None and event["new"] is None:
                # Hot groups keep their inline bytes; only NULL-marked rows can
                # be cold, so an all-hot page never touches the cold disk.
                by_tail.setdefault(tail, []).append(event)
        if not by_tail:
            return
        # Defensive: a NULL inline value means the row must have a cold
        # reference. Restrict the check to this read's groups so a local read
        # never scans the whole retained backlog.
        tails = tuple(by_tail)
        placeholders = ",".join("?" * len(tails))
        known = {r[0] for r in db.execute(
            "SELECT group_tail FROM cold_groups WHERE group_tail IN (%s)" % placeholders,
            tails)}
        unknown = [tail for tail in by_tail if tail not in known]
        if unknown:
            raise ColdStorageUnavailable(
                "cold reference missing for commit groups: " + ", ".join(map(str, sorted(unknown))))
        cold = self._cold_connect(db)
        try:
            cold.execute("BEGIN")
            for tail, group_events in by_tail.items():
                archive = cold.execute(
                    "SELECT archive_id FROM cold_archives WHERE group_tail=?", (tail,)).fetchone()
                if archive is None:
                    raise ColdStorageUnavailable(
                        "cold archive for commit group %d is missing" % tail)
                archive_id = archive[0]
                rows = cold.execute(
                    "SELECT seq, old_value, new_value FROM cold_payloads WHERE archive_id=?",
                    (archive_id,)).fetchall()
                payload = {seq: (old, new) for seq, old, new in rows}
                for event in group_events:
                    if event["seq"] not in payload:
                        raise ColdStorageUnavailable(
                            "cold payload for event %d is missing" % event["seq"])
                    event["old"], event["new"] = payload[event["seq"]]
            # Both the primary read transaction and this cold read transaction
            # are still open: the deterministic barrier used by concurrency
            # tests runs while every selected byte is genuinely in flight.
            _tier_crash_point("cold_read")
        finally:
            cold.close()

    def collect_cold(self):
        """Release cold archive units that no primary change row references.

        Returns the raw payload bytes freed in this call. Safe to run while
        other processes read and write: the primary lock fixes the set of
        unreferenced units, and a unit an in-flight reader is still serving
        cannot have lost all of its references. Idempotent; repeat calls that
        free nothing return zero.
        """
        self._require_tiered()
        db = self._db()
        try:
            db.execute("BEGIN IMMEDIATE")
            cold = self._cold_connect(db)
            try:
                # The primary write lock serializes against writers and prune;
                # the cold lock then fixes the archive side of the decision.
                # Because every spill holds its primary transaction from before
                # its first cold write until its commit, no in-flight archive can
                # appear unreferenced here: lock order is always primary, cold.
                cold.execute("BEGIN IMMEDIATE")
                dead = db.execute(
                    "SELECT archive_id, payload_bytes FROM cold_groups WHERE referenced_bytes=0"
                ).fetchall()
                referenced_ids = tuple(r[0] for r in db.execute("SELECT archive_id FROM cold_groups"))
                if referenced_ids:
                    placeholders = ",".join("?" * len(referenced_ids))
                    orphans = cold.execute(
                        "SELECT archive_id, payload_bytes FROM cold_archives"
                        " WHERE archive_id NOT IN (%s)" % placeholders,
                        referenced_ids).fetchall()
                else:
                    orphans = cold.execute(
                        "SELECT archive_id, payload_bytes FROM cold_archives").fetchall()
                released = 0
                for archive_id, payload_bytes in dead:
                    cold.execute("DELETE FROM cold_payloads WHERE archive_id=?", (archive_id,))
                    cold.execute("DELETE FROM cold_archives WHERE archive_id=?", (archive_id,))
                    db.execute("DELETE FROM cold_groups WHERE archive_id=?", (archive_id,))
                    released += int(payload_bytes)
                # Orphans are archives written durably by a spill whose primary
                # transaction never committed (a process killed at pre_commit),
                # plus any stray bytes from an interrupted cold write.
                for archive_id, payload_bytes in orphans:
                    cold.execute("DELETE FROM cold_payloads WHERE archive_id=?", (archive_id,))
                    cold.execute("DELETE FROM cold_archives WHERE archive_id=?", (archive_id,))
                    released += int(payload_bytes)
                cold.commit()
                db.commit()
            except BaseException:
                cold.rollback()
                raise
            finally:
                cold.close()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
        return released

    @staticmethod
    def _watermark(db):
        # AUTOINCREMENT keeps sqlite_sequence after every row is pruned, so the
        # committed high-water mark never regresses even when ``changes`` is empty.
        return db.execute("SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='changes'),0)").fetchone()[0]

    @staticmethod
    def _mark_observation_conflicts(db, key, exclude_ticket=None):
        # Flag every live observation whose ranges contain ``key``. The marker
        # travels with the ticket rather than the change row, so it survives
        # pruning and even a fully reclaimed log; rolled-back writes roll this
        # back too. A batch never conflicts with its own ticket.
        if exclude_ticket is None:
            db.execute("""
                UPDATE observations SET conflicted=1 WHERE ticket IN (
                    SELECT ticket FROM observation_ranges WHERE lower<=? AND upper>?
                )
            """, (key, key))
        else:
            db.execute("""
                UPDATE observations SET conflicted=1 WHERE ticket IN (
                    SELECT ticket FROM observation_ranges
                    WHERE lower<=? AND upper>? AND ticket<>?
                )
            """, (key, key, exclude_ticket))

    @staticmethod
    def _apply_put(db, key, value, exclude_ticket=None):
        # Shared semantics for single-key and batch writes: no-op puts insert
        # nothing (and therefore create no conflict), real puts record old/new
        # values and mark any overlapping observation as conflicted.
        ns = _namespace_of(key)
        row = db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
        old = None if row is None else row[0]
        if old == value:
            return None
        db.execute("INSERT INTO kv VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))
        seq = db.execute(
            "INSERT INTO changes(key,operation,old_value,new_value,ns) VALUES(?,'put',?,?,?)",
            (key, old, value, ns)).lastrowid
        ChangeFeed._mark_observation_conflicts(db, key, exclude_ticket)
        return seq

    @staticmethod
    def _apply_delete(db, key, exclude_ticket=None):
        row = db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
        if row is None:
            return None
        db.execute("DELETE FROM kv WHERE key=?", (key,))
        seq = db.execute(
            "INSERT INTO changes(key,operation,old_value,new_value,ns) VALUES(?,'delete',?,NULL,?)",
            (key, row[0], _namespace_of(key))).lastrowid
        ChangeFeed._mark_observation_conflicts(db, key, exclude_ticket)
        return seq

    @staticmethod
    def _check_key(key):
        if not isinstance(key, str) or not key:
            raise ValueError("key must be a nonempty UTF-8 string")
        try:
            encoded = key.encode("utf-8")
        except UnicodeEncodeError:
            raise ValueError("key must be encodable as UTF-8") from None
        if len(encoded) > ChangeFeed._MAX_KEY_BYTES:
            raise ValueError("key must be at most %d UTF-8 bytes" % ChangeFeed._MAX_KEY_BYTES)

    def _purge_expired_observations(self, db):
        # Conflict data is reclaimed with the window: tickets whose cut is more
        # than _OBSERVATION_WINDOW behind the watermark are ended and their
        # ranges dropped, so the auxiliary tables never grow with total history.
        tip = self._watermark(db)
        rows = db.execute(
            "SELECT ticket FROM observations WHERE ?-cut>?",
            (tip, self._OBSERVATION_WINDOW)).fetchall()
        for (ticket,) in rows:
            db.execute("DELETE FROM observation_ranges WHERE ticket=?", (ticket,))
            db.execute("DELETE FROM observations WHERE ticket=?", (ticket,))

    def put(self, key, value):
        if not isinstance(key, str) or not key or not isinstance(value, bytes): raise ValueError("expected nonempty key and bytes")
        if self._tiered:
            return self._tiered_put(key, value)
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            return self._apply_put(db, key, value)

    def _tiered_put(self, key, value):
        db = self._db()
        try:
            db.execute("BEGIN IMMEDIATE")
            seq = self._apply_put(db, key, value)
            if seq is None:
                db.commit()  # no-op write: no payload, no cold disk needed
                return None
            added = self._new_payload_bytes(db, (seq,))
            self._enforce_hot_budget(db, added)
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
        _tier_crash_point("post_commit")
        return seq

    def delete(self, key):
        if self._tiered:
            return self._tiered_delete(key)
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            return self._apply_delete(db, key)

    def _tiered_delete(self, key):
        db = self._db()
        try:
            db.execute("BEGIN IMMEDIATE")
            seq = self._apply_delete(db, key)
            if seq is None:
                db.commit()  # deleting a missing key creates no event
                return None
            added = self._new_payload_bytes(db, (seq,))
            self._enforce_hot_budget(db, added)
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
        _tier_crash_point("post_commit")
        return seq

    @staticmethod
    def _new_payload_bytes(db, seqs):
        if not seqs:
            return 0
        placeholders = ",".join("?" * len(seqs))
        row = db.execute(
            "SELECT COALESCE(SUM(length(old_value)),0) + COALESCE(SUM(length(new_value)),0)"
            " FROM changes WHERE seq IN (%s)" % placeholders, tuple(seqs)).fetchone()
        return int(row[0])

    def get(self, key):
        with closing(self._db()) as db:
            row = db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone(); return None if row is None else row[0]

    def register(self, consumer):
        if not consumer: raise ValueError("consumer name must be nonempty")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM consumer_scopes WHERE consumer=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer is registered with namespace scopes")
            if db.execute("SELECT 1 FROM parallel_consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer is a parallel subscription")
            if db.execute("SELECT 1 FROM batch_consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer is a batch subscription")
            exists = db.execute("SELECT 1 FROM consumers WHERE name=?", (consumer,)).fetchone()
            loading = db.execute("SELECT 1 FROM bootstraps WHERE consumer=?", (consumer,)).fetchone()
            if loading is not None and exists is None:
                raise ValueError("consumer is being bootstrapped and cannot register yet")
            tip = self._watermark(db)
            db.execute("INSERT OR IGNORE INTO consumers VALUES(?,?)", (consumer,tip))
            return db.execute("SELECT ack FROM consumers WHERE name=?", (consumer,)).fetchone()[0]

    def register_scoped(self, consumer, scopes):
        """Subscribe ``consumer`` to only the events in the given key namespaces."""
        _check_text(consumer, "consumer name")
        if not isinstance(scopes, (list, tuple)) or not 1 <= len(scopes) <= self._MAX_SCOPES:
            raise ValueError("scopes must be a list or tuple of 1..%d namespaces" % self._MAX_SCOPES)
        for namespace in scopes:
            _check_text(namespace, "namespace")
            if "/" in namespace: raise ValueError("namespace must not contain '/'")
        if len(set(scopes)) != len(scopes): raise ValueError("scopes must be distinct")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM parallel_consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer is a parallel subscription")
            if db.execute("SELECT 1 FROM batch_consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer is a batch subscription")
            row = db.execute("SELECT ack FROM consumers WHERE name=?", (consumer,)).fetchone()
            if row is not None:
                stored = {r[0] for r in db.execute("SELECT namespace FROM consumer_scopes WHERE consumer=?", (consumer,))}
                if not stored: raise ValueError("consumer is registered without scopes")
                if stored != set(scopes): raise ValueError("scopes of an existing subscription cannot be changed")
                return row[0]
            if db.execute("SELECT 1 FROM bootstraps WHERE consumer=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer is being bootstrapped and cannot register yet")
            # Start at the committed high-water mark: only changes committed
            # after this point are delivered, even if the log was pruned.
            tip = self._watermark(db)
            db.execute("INSERT INTO consumers VALUES(?,?)", (consumer, tip))
            db.executemany("INSERT INTO consumer_scopes VALUES(?,?)", ((consumer, ns) for ns in scopes))
            return tip

    def register_parallel(self, consumer, scopes):
        """Subscribe ``consumer`` to parallel, key-relayed index work.

        Only changes committed after the returned high-water mark are
        delivered. Re-registering the same name with the same scopes returns
        the original watermark and keeps every per-key claim/completion.
        """
        _check_text(consumer, "consumer name")
        if not isinstance(scopes, (list, tuple)) or not 1 <= len(scopes) <= self._MAX_SCOPES:
            raise ValueError("scopes must be a list or tuple of 1..%d namespaces" % self._MAX_SCOPES)
        for namespace in scopes:
            _check_text(namespace, "namespace")
            if "/" in namespace: raise ValueError("namespace must not contain '/'")
        if len(set(scopes)) != len(scopes): raise ValueError("scopes must be distinct")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT start_seq FROM parallel_consumers WHERE name=?", (consumer,)).fetchone()
            if row is not None:
                stored = {r[0] for r in db.execute("SELECT namespace FROM parallel_scopes WHERE consumer=?", (consumer,))}
                if stored != set(scopes): raise ValueError("scopes of an existing subscription cannot be changed")
                return row[0]
            if db.execute("SELECT 1 FROM consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer name is already used by an old-style subscription")
            if db.execute("SELECT 1 FROM batch_consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer name is already used by a batch subscription")
            if db.execute("SELECT 1 FROM bootstraps WHERE consumer=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer is being bootstrapped and cannot register yet")
            if db.execute("SELECT COUNT(*) FROM parallel_consumers").fetchone()[0] >= self._MAX_PARALLEL:
                raise ValueError("too many parallel subscriptions")
            tip = self._watermark(db)
            db.execute("INSERT INTO parallel_consumers VALUES(?,?)", (consumer, tip))
            db.executemany("INSERT INTO parallel_scopes VALUES(?,?)", ((consumer, ns) for ns in scopes))
            return tip

    def claim_parallel(self, consumer, *, limit=100, lease_seconds=30):
        """Lease the earliest outstanding event of each free matching key.

        Returns a tuple of ``(token, event)`` pairs ordered by ``seq``. A key
        is skipped while an unexpired lease on it exists and while an earlier
        event of the same key is unfinished, so per-key delete/recreate order
        is always relayed in commit order.
        """
        if type(limit) is not int or not 1 <= limit <= 100: raise ValueError("limit must be an integer in 1..100")
        if type(lease_seconds) is not int or not 1 <= lease_seconds <= 3600:
            raise ValueError("lease_seconds must be an integer in 1..3600")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT start_seq FROM parallel_consumers WHERE name=?", (consumer,)).fetchone()
            if row is None: raise KeyError(consumer)
            start_seq = row[0]
            now = self._clock()
            # Lapsed leases are dead at this instant; drop them so their keys
            # can be relayed again with a fresh, different token.
            db.execute("DELETE FROM parallel_claims WHERE expires_at<=?", (now,))
            namespaces = tuple(r[0] for r in db.execute(
                "SELECT namespace FROM parallel_scopes WHERE consumer=?", (consumer,)))
            if not namespaces:
                return ()
            blocked = {r[0] for r in db.execute(
                "SELECT DISTINCT key FROM parallel_claims WHERE consumer=?", (consumer,))}
            # Walk each namespace's (key, seq) index instead of scanning a hot
            # key's full history: the first row of a key is one index seek, and
            # keys whose whole prefix is already finished take at most a second.
            candidates = []
            marks = {}
            for namespace in namespaces:
                after_key = None
                while True:
                    if after_key is None:
                        row = db.execute(
                            "SELECT key, seq FROM changes WHERE ns=? ORDER BY key, seq LIMIT 1",
                            (namespace,)).fetchone()
                    else:
                        row = db.execute(
                            "SELECT key, seq FROM changes WHERE ns=? AND key>? ORDER BY key, seq LIMIT 1",
                            (namespace, after_key)).fetchone()
                    if row is None: break
                    marks[row[0]] = namespace  # a key always maps to one namespace
                    after_key = row[0]
            for key, namespace in marks.items():
                if key in blocked:
                    continue
                done = db.execute(
                    "SELECT done_seq FROM parallel_keys WHERE consumer=? AND key=?", (consumer, key)).fetchone()
                # The first row this subscription actually owes is past both
                # the registration watermark and the per-key completion point.
                horizon = max(start_seq, done[0] if done is not None else start_seq)
                nxt = db.execute(
                    "SELECT seq FROM changes WHERE ns=? AND key=? AND seq>? ORDER BY seq LIMIT 1",
                    (namespace, key, horizon)).fetchone()
                if nxt is None:
                    continue
                candidates.append((nxt[0], key))
            candidates.sort()
            candidates = candidates[:limit]
            if not candidates:
                return ()
            if self._tiered:
                # Resolve every selected event's bytes before creating any
                # lease: an unreadable cold group fails the claim and leaves no
                # valid token behind.
                pending = []
                for seq, key in candidates:
                    event = db.execute(
                        "SELECT seq,key,operation,old_value,new_value,COALESCE(commit_tail,seq)"
                        " FROM changes WHERE seq=?", (seq,)).fetchone()
                    pending.append({"seq": event[0], "key": event[1], "operation": event[2],
                                    "old": event[3], "new": event[4],
                                    "_group_tail": event[5]})
                self._load_cold_payloads(db, pending)
                for event in pending:
                    event.pop("_group_tail", None)
            db.execute("INSERT OR IGNORE INTO meta VALUES('claim_token',0)")
            results = []
            for index, (seq, key) in enumerate(candidates):
                db.execute("UPDATE meta SET value=value+1 WHERE name='claim_token'")
                number = db.execute("SELECT value FROM meta WHERE name='claim_token'").fetchone()[0]
                token = "claim-" + format(number, "x") + "-" + secrets.token_hex(8)
                db.execute("INSERT INTO parallel_claims VALUES(?,?,?,?,?)",
                           (token, consumer, seq, key, now + lease_seconds))
                if self._tiered:
                    event_dict = pending[index]
                else:
                    event = db.execute(
                        "SELECT seq,key,operation,old_value,new_value FROM changes WHERE seq=?",
                        (seq,)).fetchone()
                    event_dict = {"seq": event[0], "key": event[1], "operation": event[2],
                                  "old": event[3], "new": event[4]}
                results.append((token, event_dict))
            return tuple(results)

    def complete_parallel(self, consumer, token):
        """Finish one live lease; return the completed event's sequence."""
        if not isinstance(token, str) or not token: raise ValueError("invalid completion token")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM parallel_consumers WHERE name=?", (consumer,)).fetchone() is None:
                raise KeyError(consumer)
            now = self._clock()
            lease = db.execute(
                "SELECT seq, key, expires_at, consumer FROM parallel_claims WHERE token=?",
                (token,)).fetchone()
            # Unknown, already used (consumed tokens are deleted), expired, or
            # foreign tokens are all rejected without touching any state.
            if lease is None or lease[2] <= now or lease[3] != consumer:
                raise ValueError("unknown, expired or foreign completion token")
            seq, key = lease[0], lease[1]
            db.execute("""
                INSERT INTO parallel_keys(consumer,key,done_seq) VALUES(?,?,?)
                ON CONFLICT(consumer,key) DO UPDATE SET done_seq=excluded.done_seq
            """, (consumer, key, seq))
            db.execute("DELETE FROM parallel_claims WHERE token=?", (token,))
            return seq

    def read(self, consumer, *, limit=100):
        if type(limit) is not int or limit < 1: raise ValueError("limit must be positive")
        with closing(self._db()) as db:
            # One read transaction for the cursor and the subscription state so a
            # concurrent finish/abort cannot pair a stale ack with a new view.
            db.execute("BEGIN")
            row = db.execute("SELECT ack FROM consumers WHERE name=?", (consumer,)).fetchone()
            if row is None: raise KeyError(consumer)
            ack = row[0]
            if db.execute("SELECT 1 FROM consumer_scopes WHERE consumer=? LIMIT 1", (consumer,)).fetchone() is not None:
                # Scoped rows committed before registration are never owed, and
                # prune keeps every matching row past the ack, so the legal gaps
                # left by reclamation need no retention check on this path.
                rows = db.execute(
                    "SELECT c.seq,c.key,c.operation,c.old_value,c.new_value,COALESCE(c.commit_tail,c.seq)"
                    " FROM consumer_scopes cs CROSS JOIN changes c ON c.ns=cs.namespace"
                    " WHERE cs.consumer=? AND c.seq>? ORDER BY c.seq LIMIT ?", (consumer, ack, limit))
                events = tuple({"seq": r[0], "key": r[1], "operation": r[2],
                                "old": r[3], "new": r[4], "_group_tail": r[5]} for r in rows)
            else:
                bootstrap = db.execute("SELECT cut FROM bootstraps WHERE consumer=?", (consumer,)).fetchone()
                oldest = db.execute("SELECT MIN(seq) FROM changes").fetchone()[0]
                if oldest is not None and ack < oldest - 1:
                    raise RuntimeError("change log retention invariant violated")
                columns = ("SELECT seq,key,operation,old_value,new_value,COALESCE(commit_tail,seq)"
                           " FROM changes WHERE seq>?")
                if bootstrap is None:
                    rows = db.execute(columns + " ORDER BY seq LIMIT ?", (ack, limit))
                else:
                    rows = db.execute(columns + " AND seq<=? ORDER BY seq LIMIT ?",
                                      (ack, bootstrap[0], limit))
                events = tuple({"seq": r[0], "key": r[1], "operation": r[2],
                                "old": r[3], "new": r[4], "_group_tail": r[5]} for r in rows)
            if self._tiered:
                # Selection (ack position, scope, limits) happens entirely on
                # the primary; only afterwards are the chosen bytes fetched.
                # One unreadable cold group fails the whole read, even when the
                # same page also contains hot events.
                self._load_cold_payloads(db, events)
            for event in events:
                event.pop("_group_tail", None)
            return events

    def acknowledge(self, consumer, seq):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE"); row = db.execute("SELECT ack FROM consumers WHERE name=?",(consumer,)).fetchone()
            if row is None or type(seq) is not int: raise ValueError("unknown consumer or invalid acknowledgement")
            if db.execute("SELECT 1 FROM consumer_scopes WHERE consumer=? LIMIT 1", (consumer,)).fetchone() is not None:
                # Re-acknowledging the current position always succeeds, even
                # where no matching event exists; moving forward must land on a
                # change this subscription actually matches, skipping unrelated
                # sequences being the caller's promise about everything before.
                current = row[0]
                if seq == current: return None
                if seq < current: raise ValueError("unknown consumer or invalid acknowledgement")
                hit = db.execute(
                    "SELECT 1 FROM consumer_scopes cs CROSS JOIN changes c ON c.ns=cs.namespace"
                    " WHERE cs.consumer=? AND c.seq=? LIMIT 1", (consumer, seq)).fetchone()
                if hit is None: raise ValueError("unknown consumer or invalid acknowledgement")
                db.execute("UPDATE consumers SET ack=? WHERE name=?", (seq, consumer))
                return None
            bootstrap = db.execute("SELECT cut FROM bootstraps WHERE consumer=?",(consumer,)).fetchone()
            if bootstrap is not None:
                # While a load is in flight the old cursor may only move within
                # the snapshot cut, even if later events already exist.
                upper = bootstrap[0]
            else:
                upper = db.execute("SELECT COALESCE(MAX(seq),0) FROM changes").fetchone()[0]
            if not row[0] <= seq <= upper: raise ValueError("unknown consumer or invalid acknowledgement")
            db.execute("UPDATE consumers SET ack=? WHERE name=?",(seq,consumer))

    def prune(self):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            # Only full consumers and active bootstrap cuts hold a global
            # horizon; scoped subscriptions protect their own matching rows one
            # by one and must not hold back the rest of the log.
            ack = db.execute("SELECT MIN(ack) FROM consumers WHERE name NOT IN (SELECT consumer FROM consumer_scopes)").fetchone()[0]
            batch_ack = db.execute("SELECT MIN(ack) FROM batch_consumers").fetchone()[0]
            cut = db.execute("SELECT MIN(cut) FROM bootstraps").fetchone()[0]
            if ack is None and cut is None and batch_ack is None:
                if (db.execute("SELECT 1 FROM consumers LIMIT 1").fetchone() is None
                        and db.execute("SELECT 1 FROM parallel_consumers LIMIT 1").fetchone() is None
                        and db.execute("SELECT 1 FROM batch_consumers LIMIT 1").fetchone() is None):
                    return 0
            # A row is still owed to a scoped subscription while that
            # subscription's ack has not reached it and the scope actually
            # covers the row's namespace; anything else at or before the
            # horizon is reclaimable even when its neighbours must stay.
            guard = ("NOT EXISTS (SELECT 1 FROM consumer_scopes cs JOIN consumers c2 ON c2.name=cs.consumer"
                     " WHERE cs.namespace=changes.ns AND c2.ack<changes.seq)")
            # A parallel subscription retains every matching change past its
            # registration watermark until that exact key has been completed up
            # to the change's sequence. Leases do not matter here: a timed-out
            # delivery is still owed and must not be reclaimed.
            pguard = ("NOT EXISTS (SELECT 1 FROM parallel_scopes ps JOIN parallel_consumers pc ON pc.name=ps.consumer"
                      " WHERE ps.namespace=changes.ns AND pc.start_seq<changes.seq"
                      " AND COALESCE((SELECT pk.done_seq FROM parallel_keys pk"
                      " WHERE pk.consumer=ps.consumer AND pk.key=changes.key), pc.start_seq)<changes.seq)")
            # Batch consumers keep the whole unacknowledged suffix as complete
            # groups; the smallest batch ack is therefore another global horizon.
            horizons = [h for h in (ack, cut, batch_ack) if h is not None]
            if horizons:
                condition = "seq<=? AND " + guard + " AND " + pguard
                params = (min(horizons),)
            else:
                condition = guard + " AND " + pguard
                params = ()
            if self._tiered:
                # Reclaim bookkeeping inside the same transaction: freed hot
                # bytes leave the hot counter, and each pruned cold row drops
                # its share of the archive's referenced bytes. Once the last
                # referencing row of a group disappears, collect_cold may free
                # the whole archive unit later; this never needs the cold disk.
                freed_hot = db.execute(
                    "SELECT COALESCE(SUM(length(changes.old_value)),0) + COALESCE(SUM(length(changes.new_value)),0)"
                    " FROM changes WHERE " + condition, params).fetchone()[0]
                doomed = db.execute(
                    "SELECT DISTINCT COALESCE(commit_tail,seq) FROM changes WHERE " + condition,
                    params).fetchall()
                db.execute(
                    "DELETE FROM cold_row_bytes WHERE seq IN"
                    " (SELECT seq FROM changes WHERE " + condition + ")", params)
                deleted = db.execute("DELETE FROM changes WHERE " + condition, params).rowcount
                for (tail,) in doomed:
                    remaining = db.execute(
                        "SELECT COALESCE(SUM(b.nbytes),0) FROM changes c"
                        " JOIN cold_row_bytes b ON b.seq=c.seq"
                        " WHERE COALESCE(c.commit_tail,c.seq)=?", (tail,)).fetchone()[0]
                    db.execute("UPDATE cold_groups SET referenced_bytes=? WHERE group_tail=?",
                               (int(remaining), tail))
                if freed_hot:
                    self._bump_hot_used(db, -int(freed_hot))
                return deleted
            if horizons:
                return db.execute("DELETE FROM changes WHERE " + condition, params).rowcount
            return db.execute("DELETE FROM changes WHERE " + condition, params).rowcount

    def start_bootstrap(self, consumer):
        """Begin a snapshot load for ``consumer``; return ``(ticket, cut)``."""
        if not isinstance(consumer, str) or not consumer: raise ValueError("consumer name must be nonempty")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM consumer_scopes WHERE consumer=?", (consumer,)).fetchone() is not None:
                raise ValueError("scoped subscriptions cannot be bootstrapped")
            if db.execute("SELECT 1 FROM parallel_consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("parallel subscriptions cannot be bootstrapped")
            if db.execute("SELECT 1 FROM batch_consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("batch subscriptions cannot be bootstrapped")
            if db.execute("SELECT 1 FROM bootstraps WHERE consumer=?", (consumer,)).fetchone() is not None:
                raise ValueError("a bootstrap is already active for this consumer")
            if db.execute("SELECT COUNT(*) FROM bootstraps").fetchone()[0] >= self._MAX_BOOTSTRAPS:
                raise ValueError("too many active bootstraps")
            cut = self._watermark(db)
            # Monotonic counter keeps tickets unique for the lifetime of the
            # database, so an ended ticket can never be handed out again.
            db.execute("INSERT OR IGNORE INTO meta VALUES('bootstrap_ticket',0)")
            db.execute("UPDATE meta SET value=value+1 WHERE name='bootstrap_ticket'")
            number = db.execute("SELECT value FROM meta WHERE name='bootstrap_ticket'").fetchone()[0]
            ticket = "bootstrap-" + format(number, "x") + "-" + secrets.token_hex(8)
            # Materialise the cut snapshot inside the database; neither this
            # process nor the loader ever holds the full key set in memory.
            db.execute("INSERT INTO bootstraps VALUES(?,?,?)", (ticket, consumer, cut))
            db.execute("INSERT INTO bootstrap_items(ticket,key,value) SELECT ?,key,value FROM kv", (ticket,))
            return ticket, cut

    def bootstrap_page(self, ticket, *, after=None, limit=100):
        """Return up to ``limit`` ``(key, value)`` pairs after ``after``."""
        if type(limit) is not int or not 1 <= limit <= 256: raise ValueError("limit must be an integer in 1..256")
        if after is not None:
            if not isinstance(after, str): raise ValueError("after must be a string or None")
            try:
                after.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError("after must be valid UTF-8 text") from None
        with closing(self._db()) as db:
            db.execute("BEGIN")
            if db.execute("SELECT 1 FROM bootstraps WHERE ticket=?", (ticket,)).fetchone() is None:
                raise KeyError(ticket)
            if after is None:
                rows = db.execute("SELECT key,value FROM bootstrap_items WHERE ticket=? ORDER BY key LIMIT ?", (ticket, limit))
            else:
                rows = db.execute("SELECT key,value FROM bootstrap_items WHERE ticket=? AND key>? ORDER BY key LIMIT ?", (ticket, after, limit))
            return tuple((key, value) for key, value in rows)

    def finish_bootstrap(self, ticket):
        """Commit the loaded copy and continue the consumer from the cut."""
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT consumer,cut FROM bootstraps WHERE ticket=?", (ticket,)).fetchone()
            if row is None: raise KeyError(ticket)
            consumer, cut = row
            existing = db.execute("SELECT 1 FROM consumers WHERE name=?", (consumer,)).fetchone()
            if existing is None:
                db.execute("INSERT INTO consumers VALUES(?,?)", (consumer, cut))
            else:
                # Existing consumers resume at the cut: everything up to it is
                # already represented by the loaded snapshot, regardless of how
                # far the old index had actually acknowledged.
                db.execute("UPDATE consumers SET ack=? WHERE name=?", (cut, consumer))
            db.execute("DELETE FROM bootstrap_items WHERE ticket=?", (ticket,))
            db.execute("DELETE FROM bootstraps WHERE ticket=?", (ticket,))
            return cut

    def abort_bootstrap(self, ticket):
        """Drop this load's protection but leave consumer cursors untouched."""
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM bootstraps WHERE ticket=?", (ticket,)).fetchone() is None:
                raise KeyError(ticket)
            db.execute("DELETE FROM bootstrap_items WHERE ticket=?", (ticket,))
            db.execute("DELETE FROM bootstraps WHERE ticket=?", (ticket,))
        return None

    # ------------------------------------------------------------------
    # Conditional batch commits against observed key ranges
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_ranges(ranges):
        if not isinstance(ranges, (list, tuple)) or not 1 <= len(ranges) <= ChangeFeed._MAX_OBSERVE_RANGES:
            raise ValueError("ranges must be a list or tuple of 1..%d (lower, upper) pairs"
                             % ChangeFeed._MAX_OBSERVE_RANGES)
        normalized = []
        for pair in ranges:
            if not isinstance(pair, (list, tuple)) or len(pair) != 2:
                raise ValueError("each range must be an (lower, upper) pair")
            lower, upper = pair
            for endpoint, what in ((lower, "lower"), (upper, "upper")):
                if not isinstance(endpoint, str) or not endpoint:
                    raise ValueError(what + " must be a nonempty UTF-8 string")
                try:
                    encoded = endpoint.encode("utf-8")
                except UnicodeEncodeError:
                    raise ValueError(what + " must be encodable as UTF-8") from None
                if len(encoded) > ChangeFeed._MAX_KEY_BYTES:
                    raise ValueError(what + " must be at most %d UTF-8 bytes" % ChangeFeed._MAX_KEY_BYTES)
            if not lower < upper:
                raise ValueError("each range must satisfy lower < upper")
            normalized.append((lower, upper))
        normalized.sort()
        for (_, prev_upper), (lower, _) in zip(normalized, normalized[1:]):
            if lower < prev_upper:
                raise ValueError("ranges must not overlap")
        return normalized

    def observe_ranges(self, ranges):
        """Snapshot 1..8 disjoint half-open key ranges and return a ticket.

        Returns ``(ticket, cut, rows)`` where ``cut`` is the last globally
        committed change sequence at observation time and ``rows`` are the
        ``(key, value)`` pairs inside the ranges, sorted by key. The ticket can
        be presented from any connection or process and gates later conditional
        batches via :meth:`commit_batch`.
        """
        normalized = self._validate_ranges(ranges)
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._purge_expired_observations(db)
            if db.execute("SELECT COUNT(*) FROM observations").fetchone()[0] >= self._MAX_OBSERVATIONS:
                raise ValueError("too many active observations")
            cut = self._watermark(db)
            db.execute("INSERT OR IGNORE INTO meta VALUES('observation_ticket',0)")
            db.execute("UPDATE meta SET value=value+1 WHERE name='observation_ticket'")
            number = db.execute("SELECT value FROM meta WHERE name='observation_ticket'").fetchone()[0]
            ticket = "observe-" + format(number, "x") + "-" + secrets.token_hex(8)
            db.execute("INSERT INTO observations(ticket, cut) VALUES(?,?)", (ticket, cut))
            db.executemany("INSERT INTO observation_ranges(ticket,lower,upper) VALUES(?,?,?)",
                           ((ticket, lower, upper) for lower, upper in normalized))
            # The count, the key/value snapshot and the cut all come from this
            # one serializable state; a failing observation never inserts rows.
            where = " OR ".join("(key>=? AND key<?)" for _ in normalized)
            parameters = tuple(v for pair in normalized for v in pair)
            total = db.execute(
                "SELECT COUNT(*) FROM kv WHERE " + where, parameters).fetchone()[0]
            if total > self._MAX_OBSERVE_ROWS:
                raise ValueError("observed ranges contain more than %d keys" % self._MAX_OBSERVE_ROWS)
            rows = tuple((key, value) for key, value in db.execute(
                "SELECT key,value FROM kv WHERE " + where + " ORDER BY key", parameters))
            return ticket, cut, rows

    def discard_observation(self, ticket):
        """End an active (including conflicted) observation; return None."""
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            self._purge_expired_observations(db)
            if db.execute("SELECT 1 FROM observations WHERE ticket=?", (ticket,)).fetchone() is None:
                raise KeyError(ticket)
            db.execute("DELETE FROM observation_ranges WHERE ticket=?", (ticket,))
            db.execute("DELETE FROM observations WHERE ticket=?", (ticket,))
        return None

    @staticmethod
    def _validate_batch(operations):
        if not isinstance(operations, (list, tuple)) or not 1 <= len(operations) <= ChangeFeed._MAX_BATCH_OPS:
            raise ValueError("operations must be a list or tuple of 1..%d entries" % ChangeFeed._MAX_BATCH_OPS)
        parsed = []
        seen = set()
        for entry in operations:
            if not isinstance(entry, (list, tuple)) or len(entry) < 2:
                raise ValueError("each operation must be ('put', key, value) or ('delete', key)")
            kind = entry[0]
            if kind == "put":
                if len(entry) != 3:
                    raise ValueError("put operations need (\"put\", key, value)")
                _, key, value = entry
                if not isinstance(value, bytes):
                    raise ValueError("put values must be bytes")
                if len(value) > ChangeFeed._MAX_VALUE_BYTES:
                    raise ValueError("put values must be at most %d bytes" % ChangeFeed._MAX_VALUE_BYTES)
            elif kind == "delete":
                if len(entry) != 2:
                    raise ValueError("delete operations need (\"delete\", key)")
                _, key = entry
                value = None
            else:
                raise ValueError("operation must be 'put' or 'delete'")
            ChangeFeed._check_key(key)
            if key in seen:
                raise ValueError("keys must be unique within a batch")
            seen.add(key)
            parsed.append((kind, key, value))
        return parsed

    def commit_batch(self, ticket, operations):
        """Conditionally apply a batch under an observation ticket.

        Format errors are reported before any state is touched; the ticket is
        then revalidated, every key is checked against the observed ranges, and
        only afterwards is the observation conflict test applied. On success the
        operations run in input order inside one SQLite transaction and the
        tuple of produced change sequences is returned; a fully no-op batch
        returns ``()`` and ends the ticket without advancing the watermark.
        """
        parsed = self._validate_batch(operations)
        if not self._tiered:
            with closing(self._db()) as db, db:
                db.execute("BEGIN IMMEDIATE")
                produced = self._commit_batch_txn(db, ticket, parsed)
                return tuple(produced)
        # Tiered path commits manually so the post-commit crash boundary is
        # strictly after durability, matching the single put/delete paths.
        db = self._db()
        try:
            db.execute("BEGIN IMMEDIATE")
            produced = self._commit_batch_txn(db, ticket, parsed)
            if produced:
                # Budget enforcement precedes ticket consumption: a
                # LogCommitTooLarge or cold failure keeps the ticket live and
                # rolls back every KV/event/conflict effect, so the batch
                # remains retryable under the original rules.
                self._enforce_hot_budget(db, self._new_payload_bytes(db, tuple(produced)))
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
        if produced:
            _tier_crash_point("post_commit")
        return tuple(produced)

    def _commit_batch_txn(self, db, ticket, parsed):
        self._purge_expired_observations(db)
        row = db.execute("SELECT conflicted FROM observations WHERE ticket=?", (ticket,)).fetchone()
        if row is None:
            raise KeyError(ticket)
        conflicted = row[0]
        ranges = tuple(db.execute(
            "SELECT lower, upper FROM observation_ranges WHERE ticket=? ORDER BY lower", (ticket,)))
        # Coverage first, conflict second, even when nothing would change.
        for _, key, _ in parsed:
            if not any(lower <= key < upper for lower, upper in ranges):
                raise ValueError("batch key is outside the observed ranges: %r" % key)
        if conflicted:
            raise ObservationConflict("the observed ranges changed after the ticket cut")
        produced = []
        for index, (kind, key, value) in enumerate(parsed):
            if kind == "put":
                seq = self._apply_put(db, key, value, exclude_ticket=ticket)
            else:
                seq = self._apply_delete(db, key, exclude_ticket=ticket)
            if seq is not None:
                produced.append(seq)
            # Test-only injection: failing inside the batch transaction
            # proves a SQL error leaves no half-batch behind anywhere.
            if index == 0 and os.environ.get("CHANGEFEED_FAIL_BATCH") == "1":
                raise RuntimeError("injected failure after the first batch operation")
        if produced:
            # All rows of this transaction share the group's final seq so
            # batch consumers always receive the migration as one group.
            tail = produced[-1]
            db.execute("UPDATE changes SET commit_tail=? WHERE seq>=?", (tail, produced[0]))
        # A SQL error above rolls the whole transaction back, so the ticket
        # stays open and no KV/event/watermark/conflict effect survives.
        db.execute("DELETE FROM observation_ranges WHERE ticket=?", (ticket,))
        db.execute("DELETE FROM observations WHERE ticket=?", (ticket,))
        return produced

    # ------------------------------------------------------------------
    # Whole-commit batch consumers for index replicas
    # ------------------------------------------------------------------

    def register_commits(self, consumer):
        """Register a consumer that reads whole commit groups."""
        _check_text(consumer, "consumer name")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT ack FROM batch_consumers WHERE name=?", (consumer,)).fetchone()
            if row is not None:
                return row[0]
            if db.execute("SELECT 1 FROM consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer name is already used by an old-style subscription")
            if db.execute("SELECT 1 FROM parallel_consumers WHERE name=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer name is already used by a parallel subscription")
            if db.execute("SELECT 1 FROM bootstraps WHERE consumer=?", (consumer,)).fetchone() is not None:
                raise ValueError("consumer is being bootstrapped and cannot register yet")
            if db.execute("SELECT COUNT(*) FROM batch_consumers").fetchone()[0] >= self._MAX_BATCH_CONSUMERS:
                raise ValueError("too many batch subscriptions")
            tip = self._watermark(db)
            db.execute("INSERT INTO batch_consumers VALUES(?,?)", (consumer, tip))
            return tip

    def read_commits(self, consumer, *, event_limit=100):
        """Return whole commit groups as ``(last_seq, events)`` pairs."""
        if type(event_limit) is not int or not 1 <= event_limit <= 256:
            raise ValueError("event_limit must be a non-boolean integer in 1..256")
        with closing(self._db()) as db:
            db.execute("BEGIN")
            row = db.execute("SELECT ack FROM batch_consumers WHERE name=?", (consumer,)).fetchone()
            if row is None:
                raise KeyError(consumer)
            ack = row[0]
            # Surviving rows past the ack always contain every event of each
            # unacknowledged group: prune cannot split a group while any batch
            # consumer still owes it. Two index-backed streams are merged here
            # instead of scanning COALESCE over a long retained log:
            #   * legacy/single-key rows (NULL tail) form one-event groups,
            #     read straight from the primary key of changes;
            #   * batch rows contribute their distinct group tails via the
            #     commit_tail index.
            single = (r[0] for r in db.execute(
                "SELECT seq FROM changes WHERE commit_tail IS NULL AND seq>? ORDER BY seq", (ack,)))
            batched = (r[0] for r in db.execute(
                "SELECT DISTINCT commit_tail FROM changes"
                " WHERE commit_tail IS NOT NULL AND commit_tail>? ORDER BY commit_tail", (ack,)))
            tails = list(heapq.merge(single, batched))
            groups = []
            used = 0
            for tail in tails:
                # The OR form lets SQLite use both the commit_tail index and
                # the integer primary key instead of scanning the whole log.
                event_rows = db.execute(
                    "SELECT seq,key,operation,old_value,new_value FROM changes"
                    " WHERE commit_tail=? OR (commit_tail IS NULL AND seq=?) ORDER BY seq",
                    (tail, tail)).fetchall()
                events = tuple({"seq": r[0], "key": r[1], "operation": r[2],
                                "old": r[3], "new": r[4], "_group_tail": tail}
                               for r in event_rows)
                if not groups:
                    groups.append((tail, events))  # first group always ships whole
                    used = len(events)
                elif used + len(events) <= event_limit:
                    groups.append((tail, events))
                    used += len(events)
                else:
                    break
            if self._tiered:
                # The whole page is selected on the primary under one read
                # transaction; cold bytes are then fetched as an all-or-nothing
                # step so a group is never split across a cold outage.
                selected = [event for _, events in groups for event in events]
                self._load_cold_payloads(db, selected)
            for _, events in groups:
                for event in events:
                    event.pop("_group_tail", None)
            return tuple(groups)

    def acknowledge_commit(self, consumer, last_seq):
        """Mark every complete group up to ``last_seq`` as applied."""
        if type(last_seq) is not int:
            raise ValueError("last_seq must be a non-boolean integer")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT ack FROM batch_consumers WHERE name=?", (consumer,)).fetchone()
            if row is None:
                raise KeyError(consumer)
            current = row[0]
            if last_seq == current:
                return None  # re-acknowledging the position always works
            if last_seq < current:
                raise ValueError("cannot acknowledge backwards")
            # Forward acks must land on the final sequence of a real, still
            # known commit; middle events, pruned-away futures and the high-water
            # mark of a no-op batch are all rejected.
            hit = db.execute(
                "SELECT 1 FROM changes WHERE commit_tail=? OR (commit_tail IS NULL AND seq=?) LIMIT 1",
                (last_seq, last_seq)).fetchone()
            if hit is None:
                raise ValueError("acknowledgement must end on a real commit")
            db.execute("UPDATE batch_consumers SET ack=? WHERE name=?", (last_seq, consumer))


# ---------------------------------------------------------------------------
# Managed relocation of the live primary database to a new file
# ---------------------------------------------------------------------------
#
# The control file never moves: it records which database is currently primary
# and the bookkeeping of at most one in-flight relocation. The source database
# keeps the change-capture machinery itself (triggers + an append-only relay
# log), so business writes during a relocation never require the destination
# disk. Every step is bounded, resumable and idempotent; neither startup,
# reopen, a step nor activation reads or copies the whole database.

# (table, primary-key columns, all columns in storage order). The order fixes
# the snapshot sweep; the relay references rows by the same primary keys.
_RELOC_TABLES = (
    ("kv", ("key",), ("key", "value")),
    ("changes", ("seq",),
     ("seq", "key", "operation", "old_value", "new_value", "ns", "commit_tail")),
    ("consumers", ("name",), ("name", "ack")),
    ("bootstraps", ("ticket",), ("ticket", "consumer", "cut")),
    ("bootstrap_items", ("ticket", "key"), ("ticket", "key", "value")),
    ("meta", ("name",), ("name", "value")),
    ("consumer_scopes", ("consumer", "namespace"), ("consumer", "namespace")),
    ("parallel_consumers", ("name",), ("name", "start_seq")),
    ("parallel_scopes", ("consumer", "namespace"), ("consumer", "namespace")),
    ("parallel_keys", ("consumer", "key"), ("consumer", "key", "done_seq")),
    ("parallel_claims", ("token",), ("token", "consumer", "seq", "key", "expires_at")),
    ("observations", ("ticket",), ("ticket", "cut", "conflicted")),
    ("observation_ranges", ("ticket", "lower"), ("ticket", "lower", "upper")),
    ("batch_consumers", ("name",), ("name", "ack")),
)

# Test-only failure injection points ("pre_publish", "post_publish"). Hooks run
# inside the process that registered them; subprocesses use the
# CHANGEFEED_RELOCATION_CRASH environment variable with the same point names.
_relocation_hooks = {}


def set_relocation_hook(point, hook):
    """Register a zero-argument test hook at an internal relocation point."""
    if point not in ("pre_publish", "post_publish"):
        raise ValueError("unknown relocation hook point")
    _relocation_hooks[point] = hook


def _relocation_crash_point(point):
    hook = _relocation_hooks.get(point)
    if hook is not None:
        hook()
    if os.environ.get("CHANGEFEED_RELOCATION_CRASH") == point:
        raise RuntimeError("injected relocation failure at " + point)


def _plain_path(path, what):
    if not isinstance(path, (str, os.PathLike)):
        raise ValueError(what + " must be a string or os.PathLike path")
    text = os.fspath(path)
    if not isinstance(text, str) or not text:
        raise ValueError(what + " must be a nonempty path")
    return os.path.abspath(text)


def _enable_wal(path):
    # WAL gives every reader a point-in-time view of only committed data, so a
    # relocation snapshot can never copy another transaction's uncommitted
    # (and possibly rolled-back) rows in rollback-journal mode. The mode is
    # persisted in the database file; writers keep going while readers page.
    with closing(sqlite3.connect(path, timeout=30)) as db:
        db.execute("PRAGMA busy_timeout=30000")
        db.execute("PRAGMA journal_mode=WAL")


def _relay_trigger_ddl():
    # Each business table gains two triggers:
    #   * a BEFORE trigger that aborts the whole statement (and the caller's
    #     transaction) once the file has been demoted, so no write can ever
    #     succeed on a retired primary;
    #   * an AFTER trigger that appends the changed row's primary key to the
    #     append-only relay. The guard makes it a no-op on a demoted file,
    #     which is only reachable if the BEFORE trigger could not fire (it
    #     always does) and keeps the two mechanisms independent.
    # Names must be qualified with NEW./OLD.: a FROM-less SELECT inside a
    # trigger does not resolve bare names to the changed row. The relay's key
    # columns use BLOB affinity so integer primary keys (changes.seq) keep
    # their storage class.
    statements = []
    for table, keys, _ in _RELOC_TABLES:
        key_cols = list(keys) + [None] * (4 - len(keys))
        for event in ("INSERT", "UPDATE", "DELETE"):
            statements.append(
                "CREATE TRIGGER IF NOT EXISTS _guard_%s_%s BEFORE %s ON %s BEGIN "
                "SELECT RAISE(ABORT, 'database has been demoted by a relocation cutover')"
                " WHERE EXISTS (SELECT 1 FROM _relocation_marks WHERE name='demoted'); END"
                % (table, event.lower(), event, table))
        for event, op, prefix in (("INSERT", "upsert", "NEW"),
                                  ("UPDATE", "upsert", "NEW"),
                                  ("DELETE", "delete", "OLD")):
            key_select = ", ".join(prefix + "." + col if col is not None else "NULL"
                                   for col in key_cols)
            statements.append(
                "CREATE TRIGGER IF NOT EXISTS _relay_%s_%s AFTER %s ON %s BEGIN "
                "INSERT INTO _relay_log(tbl, op, key1, key2, key3, key4) "
                "SELECT '%s', '%s', %s WHERE NOT EXISTS "
                "(SELECT 1 FROM _relocation_marks WHERE name='demoted'); END"
                % (table, event.lower(), event, table, table, op, key_select))
    return statements


class _ManagedChangeFeed:
    """Proxy keeping one logical ChangeFeed across a relocated primary file."""

    _BUSINESS_METHODS = frozenset((
        "put", "delete", "get", "register", "register_scoped",
        "register_parallel", "claim_parallel", "complete_parallel", "read",
        "acknowledge", "prune", "start_bootstrap", "bootstrap_page",
        "finish_bootstrap", "abort_bootstrap", "observe_ranges",
        "discard_observation", "commit_batch", "register_commits",
        "read_commits", "acknowledge_commit",
    ))

    def __init__(self, control_path, *, source=None, clock=None):
        object.__setattr__(self, "_control", _plain_path(control_path, "control_path"))
        object.__setattr__(self, "_clock", time.time if clock is None else clock)
        fresh = not os.path.exists(self._control)
        if fresh:
            if source is None:
                raise ValueError("source is required when enabling management for the first time")
            source_path = _plain_path(source, "source")
            if not os.path.isfile(source_path):
                raise ValueError("source database does not exist: " + source_path)
            if source_path == self._control:
                raise ValueError("control and source paths must be distinct files")
            with closing(sqlite3.connect(source_path)) as probe:
                if probe.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tier_config'").fetchone() \
                        and probe.execute("SELECT 1 FROM tier_config WHERE id=1").fetchone():
                    raise ValueError(
                        "tiered databases are an independent deployment and cannot be managed sources")
            _enable_wal(source_path)
            _enable_wal(self._control)
            with closing(self._control_db()) as db, db:
                db.executescript("""
                    CREATE TABLE managed_meta (name TEXT PRIMARY KEY, value TEXT NOT NULL);
                    CREATE TABLE relocations (
                        ticket TEXT PRIMARY KEY,
                        destination TEXT NOT NULL,
                        status TEXT NOT NULL,
                        snapshot_table TEXT,
                        snapshot_cursor TEXT,
                        relay_cursor INTEGER NOT NULL,
                        created_seq INTEGER NOT NULL
                    );
                """)
                db.execute("INSERT INTO managed_meta VALUES('active_path',?)", (source_path,))
                db.execute("INSERT INTO managed_meta VALUES('relocation_ticket','0')")
        elif source is not None:
            raise ValueError("source must only be supplied when the control file is first enabled")
        active = self._read_active_path()
        if not os.path.isfile(active):
            raise ValueError("active database is missing: " + active)
        object.__setattr__(self, "_feed", ChangeFeed(active, clock=self._clock))
        self._ensure_active()

    # -- connection helpers -------------------------------------------------

    def _control_db(self):
        db = sqlite3.connect(self._control, timeout=30)
        db.execute("PRAGMA busy_timeout=30000")
        return db

    def _source_db(self, path):
        db = sqlite3.connect(path, timeout=30)
        db.execute("PRAGMA busy_timeout=30000")
        return db

    def _destination_txn(self, path, work):
        # Run ``work(db)`` in one write transaction with an explicit commit.
        # The sqlite3 context manager does not commit a transaction opened by
        # an explicit BEGIN, so the commit/rollback is driven manually here.
        db = self._source_db(path)
        try:
            db.execute("BEGIN IMMEDIATE")
            work(db)
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def _read_active_path(self):
        with closing(self._control_db()) as db:
            row = db.execute("SELECT value FROM managed_meta WHERE name='active_path'").fetchone()
        if row is None:
            raise RuntimeError("control file is missing its active path")
        return row[0]

    def _read_demotion_mark(self, path):
        # The mark table only exists in databases that have hosted a
        # relocation; its absence means this file is still primary.
        if not os.path.exists(path):
            return None
        try:
            with closing(sqlite3.connect(path, timeout=30)) as db:
                db.execute("PRAGMA busy_timeout=30000")
                row = db.execute(
                    "SELECT value FROM _relocation_marks WHERE name='demoted'").fetchone()
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc):
                return None
            raise
        return None if row is None else row[0]

    def _clear_demotion_mark(self, path):
        # Explicit commit(): the sqlite3 context manager would not commit a
        # transaction opened by an explicit BEGIN statement.
        db = self._source_db(path)
        try:
            db.execute("BEGIN IMMEDIATE")
            db.execute("DELETE FROM _relocation_marks WHERE name='demoted'")
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def _switch_to(self, path):
        self._feed.path = path
        return self._feed

    def _ensure_active(self):
        """Resolve every call against the committed primary in the control."""
        current = self._feed.path
        if not os.path.exists(current):
            # The old disk has been removed: never let an old object recreate
            # an empty database at the retired path.
            active = self._read_active_path()
            if os.path.abspath(active) != os.path.abspath(current):
                return self._switch_to(active)
        mark = self._read_demotion_mark(current)
        if mark is None:
            return self._feed
        active = self._read_active_path()
        if os.path.abspath(active) == os.path.abspath(current):
            # A cutover demoted this file but the control publish never
            # committed: the mark is stale and this file stays primary.
            self._clear_demotion_mark(current)
            return self._feed
        return self._switch_to(active)

    # -- public surface -----------------------------------------------------

    @property
    def path(self):
        return self._ensure_active().path

    def active_path(self):
        return os.path.abspath(self._ensure_active().path)

    def __getattr__(self, name):
        if name in self._BUSINESS_METHODS:
            return getattr(self._ensure_active(), name)
        raise AttributeError(name)

    # -- relocation lifecycle ----------------------------------------------

    def start_relocation(self, destination):
        dest = _plain_path(destination, "destination")
        source = self._ensure_active().path
        if dest == source or dest == self._control:
            raise ValueError("control, source and destination must be distinct files")
        with closing(self._control_db()) as ctl, ctl:
            ctl.execute("BEGIN IMMEDIATE")
            active = ctl.execute(
                "SELECT value FROM managed_meta WHERE name='active_path'").fetchone()[0]
            if dest == os.path.abspath(active):
                raise ValueError("destination must not already exist: " + dest)
            existing = ctl.execute(
                "SELECT ticket, destination FROM relocations WHERE status='active'").fetchone()
            if existing is not None:
                # An in-flight relocation to the same target is idempotent; a
                # different target conflicts. This precedes the existence check
                # because the in-flight target file has already been created.
                if existing[1] == dest:
                    return existing[0]
                raise ValueError("a relocation to a different destination is already in flight")
            if os.path.exists(dest):
                raise ValueError("destination must not already exist: " + dest)
            ctl.execute("UPDATE managed_meta SET value=value+1 WHERE name='relocation_ticket'")
            number = int(ctl.execute(
                "SELECT value FROM managed_meta WHERE name='relocation_ticket'").fetchone()[0])
            ticket = "relocate-" + format(number, "x") + "-" + secrets.token_hex(8)

            # Capture is installed before any row is copied, so no committed
            # business change can slip past the relocation. The relay tables
            # are created first (DDL), then the triggers installed in one
            # explicitly committed transaction.
            capture = self._source_db(source)
            try:
                capture.executescript("""
                    CREATE TABLE IF NOT EXISTS _relay_log (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        tbl TEXT NOT NULL, op TEXT NOT NULL,
                        key1 BLOB, key2 BLOB, key3 BLOB, key4 BLOB
                    );
                    CREATE TABLE IF NOT EXISTS _relocation_marks (
                        name TEXT PRIMARY KEY, value TEXT NOT NULL
                    );
                """)
                capture.execute("BEGIN IMMEDIATE")
                for statement in _relay_trigger_ddl():
                    capture.execute(statement)
                start_id = capture.execute(
                    "SELECT COALESCE(MAX(id),0) FROM _relay_log").fetchone()[0]
                capture.commit()
            except BaseException:
                capture.rollback()
                raise
            finally:
                capture.close()

            # Building the destination schema moves no business rows.
            ChangeFeed(dest, clock=self._clock)
            _enable_wal(dest)
            ctl.execute(
                "INSERT INTO relocations VALUES(?,?,?,?,?,?,?)",
                (ticket, dest, "active", _RELOC_TABLES[0][0], None, start_id, start_id))
            return ticket

    def _get_active_relocation(self, ticket, *, for_step=False):
        if not isinstance(ticket, str) or not ticket:
            raise KeyError(ticket)
        with closing(self._control_db()) as ctl:
            row = ctl.execute(
                "SELECT destination,status,snapshot_table,snapshot_cursor,relay_cursor"
                " FROM relocations WHERE ticket=?", (ticket,)).fetchone()
        if row is None:
            raise KeyError(ticket)
        if for_step and row[1] != "active":
            raise KeyError(ticket)
        return row

    def step_relocation(self, ticket, *, row_limit=64):
        # Validates the ticket (KeyError when unknown or already activated) and
        # the row limit before taking the serializing control-file lock.
        destination, _status, _snap, _cursor, _relay = \
            self._get_active_relocation(ticket, for_step=True)
        if type(row_limit) is not int or not 1 <= row_limit <= 256:
            raise ValueError("row_limit must be a non-boolean integer in 1..256")
        source = self._ensure_active().path
        moved = 0

        # One control-file write transaction serializes every stepper (also in
        # other processes) so two processes can never checkpoint overlapping
        # cursors. The lock only guards relocation bookkeeping: business writes
        # touch the source/destination databases, never this control file, so
        # the live service is not blocked and needs no destination disk.
        ctl = self._control_db()
        try:
            ctl.execute("BEGIN IMMEDIATE")
            snap_table, snap_cursor, relay_cursor = ctl.execute(
                "SELECT snapshot_table,snapshot_cursor,relay_cursor FROM relocations"
                " WHERE ticket=?", (ticket,)).fetchone()

            # Phase 1: bounded ordered snapshot of every business table.
            if snap_table is not None:
                cursor = None if snap_cursor is None else json.loads(snap_cursor)
                table_index = next(i for i, (name, _, _) in enumerate(_RELOC_TABLES)
                                   if name == snap_table)
                while moved < row_limit and table_index < len(_RELOC_TABLES):
                    table, keys, columns = _RELOC_TABLES[table_index]
                    budget = row_limit - moved
                    with closing(self._source_db(source)) as db:
                        if cursor is None:
                            rows = db.execute(
                                "SELECT %s FROM %s ORDER BY %s LIMIT ?"
                                % (",".join(columns), table, ",".join(keys)),
                                (budget,)).fetchall()
                        elif len(keys) == 1:
                            rows = db.execute(
                                "SELECT %s FROM %s WHERE %s>? ORDER BY %s LIMIT ?"
                                % (",".join(columns), table, keys[0], keys[0]),
                                (cursor[0], budget)).fetchall()
                        else:
                            rows = db.execute(
                                "SELECT %s FROM %s WHERE (%s)>(%s) ORDER BY %s LIMIT ?"
                                % (",".join(columns), table, ",".join(keys),
                                   ",".join("?" * len(keys)), ",".join(keys)),
                                (*cursor, budget)).fetchall()
                    if rows:
                        placeholders = ",".join("?" * len(columns))
                        self._destination_txn(destination, lambda dst: (
                            dst.executemany(
                                "INSERT OR REPLACE INTO %s(%s) VALUES(%s)"
                                % (table, ",".join(columns), placeholders), rows),
                            self._sync_watermark(source, dst)))
                        moved += len(rows)
                        cursor = [row[:len(keys)] for row in rows][-1]
                    if len(rows) < budget:
                        table_index += 1
                        cursor = None
                snap_table = (_RELOC_TABLES[table_index][0]
                              if table_index < len(_RELOC_TABLES) else None)
                snap_cursor = None if snap_table is None else json.dumps(cursor)
                ctl.execute(
                    "UPDATE relocations SET snapshot_table=?, snapshot_cursor=? WHERE ticket=?",
                    (snap_table, snap_cursor, ticket))

            # Phase 2: drain the append-only relay of committed changes.
            if snap_table is None:
                while moved < row_limit:
                    with closing(self._source_db(source)) as db:
                        # A read transaction gives one committed snapshot of the
                        # relay tail; anything committed later is a future step.
                        db.execute("BEGIN")
                        entries = db.execute(
                            "SELECT id,tbl,op,key1,key2,key3,key4 FROM _relay_log"
                            " WHERE id>? ORDER BY id LIMIT ?",
                            (relay_cursor, row_limit - moved)).fetchall()
                    if not entries:
                        break
                    def apply_entries(dst, entries=entries):
                        for entry in entries:
                            self._apply_relay_entry(source, dst, entry)
                        self._sync_watermark(source, dst)
                    self._destination_txn(destination, apply_entries)
                    relay_cursor = entries[-1][0]
                    moved += len(entries)
                    ctl.execute(
                        "UPDATE relocations SET relay_cursor=? WHERE ticket=?",
                        (relay_cursor, ticket))

            ready = False
            if snap_table is None:
                with closing(self._source_db(source)) as db:
                    max_id = db.execute(
                        "SELECT COALESCE(MAX(id),0) FROM _relay_log").fetchone()[0]
                ready = relay_cursor >= max_id
            ctl.commit()
        except BaseException:
            ctl.rollback()
            raise
        finally:
            ctl.close()
        return moved, ready

    @staticmethod
    def _sync_watermark(source, dst):
        # The changes table's AUTOINCREMENT high-water mark must survive even a
        # fully reclaimed log. sqlite_sequence is an internal table WITHOUT a
        # unique index, so INSERT OR REPLACE would append duplicate rows and
        # confuse AUTOINCREMENT; replace the single business row in place, and
        # never copy the source's internal _relay_log counter.
        with closing(sqlite3.connect(source)) as db:
            row = db.execute(
                "SELECT seq FROM sqlite_sequence WHERE name='changes'").fetchone()
        if row is None:
            return
        watermark = row[0]
        dst.execute("DELETE FROM sqlite_sequence WHERE name='changes'")
        dst.execute("INSERT INTO sqlite_sequence(name,seq) VALUES('changes',?)",
                    (watermark,))

    def _apply_relay_entry(self, source, dst, entry):
        entry_id, table, op, *keys = entry
        registry = {name: (pk, columns) for name, pk, columns in _RELOC_TABLES}
        pk, columns = registry[table]
        key_values = keys[:len(pk)]
        if op == "delete":
            dst.execute(
                "DELETE FROM %s WHERE %s"
                % (table, " AND ".join(col + "=?" for col in pk)), key_values)
            return
        with closing(self._source_db(source)) as db:
            row = db.execute(
                "SELECT %s FROM %s WHERE %s"
                % (",".join(columns), table,
                   " AND ".join(col + "=?" for col in pk)), key_values).fetchone()
        if row is None:
            dst.execute(
                "DELETE FROM %s WHERE %s"
                % (table, " AND ".join(col + "=?" for col in pk)), key_values)
        else:
            dst.execute(
                "INSERT OR REPLACE INTO %s(%s) VALUES(%s)"
                % (table, ",".join(columns), ",".join("?" * len(columns))), row)

    def activate_relocation(self, ticket):
        if not isinstance(ticket, str) or not ticket:
            raise KeyError(ticket)
        # The control lock is taken first and the source write lock second; this
        # ordering is fixed everywhere so two cutovers can never deadlock.
        with closing(self._control_db()) as ctl, ctl:
            ctl.execute("BEGIN IMMEDIATE")
            row = ctl.execute(
                "SELECT destination,status,snapshot_table,relay_cursor FROM relocations"
                " WHERE ticket=?", (ticket,)).fetchone()
            if row is None:
                raise KeyError(ticket)
            destination, status, snap_table, relay_cursor = row
            if status == "activated":
                return destination
            source = ctl.execute(
                "SELECT value FROM managed_meta WHERE name='active_path'").fetchone()[0]

            source_conn = self._source_db(source)
            try:
                source_conn.execute("BEGIN IMMEDIATE")
                max_id = source_conn.execute(
                    "SELECT COALESCE(MAX(id),0) FROM _relay_log").fetchone()[0]
                # Re-judge catch-up at the switch point while holding the source
                # write lock: anything committed before the decision is included.
                if snap_table is not None or relay_cursor < max_id:
                    source_conn.rollback()
                    source_conn.close()
                    return None
                # The destination must also own the current historical watermark.
                self._destination_txn(
                    destination, lambda dst: self._sync_watermark(source, dst))
                # Demote first, then publish while still holding the source
                # lock: no write can commit to the retired file afterwards, so
                # nothing can be stranded by the cutover. A crash before the
                # control commit leaves the mark uncommitted/rolled back; the
                # later reopen then keeps serving the source.
                source_conn.execute(
                    "INSERT OR REPLACE INTO _relocation_marks VALUES('demoted',?)",
                    (destination,))
                _relocation_crash_point("pre_publish")
                source_conn.commit()
            except BaseException:
                source_conn.rollback()
                source_conn.close()
                raise
            else:
                source_conn.close()
            ctl.execute(
                "UPDATE managed_meta SET value=? WHERE name='active_path'",
                (destination,))
            ctl.execute(
                "UPDATE relocations SET status='activated' WHERE ticket=?", (ticket,))
        _relocation_crash_point("post_publish")
        self._switch_to(destination)
        return destination

