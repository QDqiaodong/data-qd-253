"""SQLite key/value commits with durable ordered change delivery and acknowledgements."""
import heapq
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

    def __init__(self, path, clock=None):
        # ``clock`` is a zero-argument callable returning non-regressing
        # seconds. It is stored in the database file as absolute deadlines, so
        # every connection (including processes that reopen the database) must
        # share the same time base; the default is the system wall clock.
        self._clock = time.time if clock is None else clock
        self.path = str(path)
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
            """)

    def _db(self): return sqlite3.connect(self.path)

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
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            return self._apply_put(db, key, value)

    def delete(self, key):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            return self._apply_delete(db, key)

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
            db.execute("INSERT OR IGNORE INTO meta VALUES('claim_token',0)")
            results = []
            for seq, key in candidates:
                db.execute("UPDATE meta SET value=value+1 WHERE name='claim_token'")
                number = db.execute("SELECT value FROM meta WHERE name='claim_token'").fetchone()[0]
                token = "claim-" + format(number, "x") + "-" + secrets.token_hex(8)
                db.execute("INSERT INTO parallel_claims VALUES(?,?,?,?,?)",
                           (token, consumer, seq, key, now + lease_seconds))
                event = db.execute(
                    "SELECT seq,key,operation,old_value,new_value FROM changes WHERE seq=?",
                    (seq,)).fetchone()
                results.append((token, {"seq": event[0], "key": event[1], "operation": event[2],
                                        "old": event[3], "new": event[4]}))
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
                    "SELECT c.seq,c.key,c.operation,c.old_value,c.new_value"
                    " FROM consumer_scopes cs CROSS JOIN changes c ON c.ns=cs.namespace"
                    " WHERE cs.consumer=? AND c.seq>? ORDER BY c.seq LIMIT ?", (consumer, ack, limit))
                return tuple({"seq":r[0],"key":r[1],"operation":r[2],"old":r[3],"new":r[4]} for r in rows)
            bootstrap = db.execute("SELECT cut FROM bootstraps WHERE consumer=?", (consumer,)).fetchone()
            oldest = db.execute("SELECT MIN(seq) FROM changes").fetchone()[0]
            if oldest is not None and ack < oldest - 1:
                raise RuntimeError("change log retention invariant violated")
            columns = "SELECT seq,key,operation,old_value,new_value FROM changes WHERE seq>?"
            if bootstrap is None:
                rows = db.execute(columns + " ORDER BY seq LIMIT ?", (ack, limit))
            else:
                rows = db.execute(columns + " AND seq<=? ORDER BY seq LIMIT ?", (ack, bootstrap[0], limit))
            return tuple({"seq":r[0],"key":r[1],"operation":r[2],"old":r[3],"new":r[4]} for r in rows)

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
                return db.execute("DELETE FROM changes WHERE seq<=? AND " + guard + " AND " + pguard,
                                  (min(horizons),)).rowcount
            return db.execute("DELETE FROM changes WHERE " + guard + " AND " + pguard).rowcount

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
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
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
            for kind, key, value in parsed:
                if kind == "put":
                    seq = self._apply_put(db, key, value, exclude_ticket=ticket)
                else:
                    seq = self._apply_delete(db, key, exclude_ticket=ticket)
                if seq is not None:
                    produced.append(seq)
            if produced:
                # All rows of this transaction share the group's final seq so
                # batch consumers always receive the migration as one group.
                tail = produced[-1]
                db.execute("UPDATE changes SET commit_tail=? WHERE seq>=?", (tail, produced[0]))
            # A SQL error above rolls the whole transaction back, so the ticket
            # stays open and no KV/event/watermark/conflict effect survives.
            db.execute("DELETE FROM observation_ranges WHERE ticket=?", (ticket,))
            db.execute("DELETE FROM observations WHERE ticket=?", (ticket,))
            return tuple(produced)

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
                                "old": r[3], "new": r[4]} for r in event_rows)
                if not groups:
                    groups.append((tail, events))  # first group always ships whole
                    used = len(events)
                elif used + len(events) <= event_limit:
                    groups.append((tail, events))
                    used += len(events)
                else:
                    break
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

