"""Hot/cold tiered change feed tests.

Covers the acceptance scenarios: the 16-byte budget end-to-end lifecycle with a
cold-disk outage, real subprocess crash boundaries around a spilling commit,
deterministic reader/collector interleaving, a single over-budget commit, and
the Linux /proc/self/io 8 MiB budget on an 8192 x 4 KiB backlog. Plain
(non-tiered) feed behaviour is re-checked alongside the tiered one.
"""
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import threading
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from changefeed import (
    ChangeFeed,
    ColdStorageUnavailable,
    LogCommitTooLarge,
    ObservationConflict,
    set_tier_hook,
)

PROJECT_DIR = Path(__file__).resolve().parent.parent
LIMIT_8MIB = 8 * 1024 * 1024
LARGE_KEYS = 8192
GROUPS_OF = 64
HOT_BUDGET_16MIB = 16 * 1024 * 1024


def value_for(key, size=4096):
    raw = ("v:" + key + ":").encode("utf-8")
    return raw + b"x" * (size - len(raw))


def inline_payload_bytes(db_path):
    with closing(sqlite3.connect(str(db_path))) as db:
        return db.execute(
            "SELECT COALESCE(SUM(length(old_value)),0)"
            " + COALESCE(SUM(length(new_value)),0) FROM changes").fetchone()[0]


class TieredLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db = self.root / "hot" / "state.db"
        self.db.parent.mkdir()
        self.cold = self.root / "cold"

    def _open(self, **kwargs):
        return ChangeFeed.tiered(self.db, cold_dir=self.cold, **kwargs)

    def test_enablement_rules_and_persisted_config(self):
        # A fresh primary can be created directly in tiered mode.
        feed = self._open(hot_bytes=16)
        self.assertEqual(feed.log_storage(), (0, 0))
        with self.assertRaises(ValueError):
            ChangeFeed(self.db)  # tiered databases reject plain opening
        # Reopen with only path (and clock) works; mismatched args are rejected.
        reopened = ChangeFeed.tiered(self.db)
        self.assertIs(reopened._tiered, True)
        with self.assertRaises(ValueError):
            ChangeFeed.tiered(self.db, cold_dir=self.root / "elsewhere")
        with self.assertRaises(ValueError):
            ChangeFeed.tiered(self.db, hot_bytes=32)
        with self.assertRaises(ValueError):
            ChangeFeed.tiered(self.db, hot_bytes=True)
        for bad in (0, -1, 64 * 1024 * 1024 + 1, True, False, 1.5, "16", None):
            with self.assertRaises(ValueError):
                ChangeFeed.tiered(self.root / "x.db", cold_dir=self.cold, hot_bytes=bad)
        # PathLike inputs are accepted and the cold dir is pinned absolutely.
        with closing(sqlite3.connect(str(self.db))) as db:
            stored = db.execute("SELECT cold_dir, hot_bytes FROM tier_config").fetchone()
        self.assertEqual(stored, (str(self.cold.resolve()), 16))
        self.assertTrue(Path(stored[0]).is_absolute())
        feed.put("a", b"A")

    def test_enable_on_existing_primary_and_over_budget_rejection(self):
        plain = ChangeFeed(self.db)
        plain.put("k", b"123456789")
        with self.assertRaises(ValueError):  # 9 retained bytes exceed an 8 budget
            ChangeFeed.tiered(self.db, cold_dir=self.cold, hot_bytes=8)
        # The failed enablement leaves a fully usable plain database behind.
        still_plain = ChangeFeed(self.db)
        self.assertEqual(still_plain.get("k"), b"123456789")
        self.assertEqual(
            inline_payload_bytes(self.db), 9)  # no values were moved
        feed = ChangeFeed.tiered(self.db, cold_dir=self.cold, hot_bytes=9)
        self.assertEqual(feed.log_storage(), (9, 0))  # existing rows bill hot first

    def test_cold_offline_reopen_never_rebuilds_archive(self):
        feed = self._open(hot_bytes=16)
        feed.register_commits("index")
        feed.put("a", b"AAAA")
        moved = self.root / "cold-away"
        shutil.move(str(self.cold), str(moved))
        reopened = ChangeFeed.tiered(self.db)  # reopen succeeds offline
        self.assertTrue(reopened.log_storage()[1] >= 0)
        self.assertFalse((moved / "cold-archive.db").exists() is False
                         and (self.cold / "cold-archive.db").exists())
        self.assertFalse(self.cold.exists())  # no empty archive was recreated
        shutil.move(str(moved), str(self.cold))

    def test_managed_rejects_tiered_source_and_tiered_rejects_managed(self):
        feed = self._open(hot_bytes=16)
        feed.put("a", b"A")
        control = self.root / "control.db"
        with self.assertRaises(ValueError):
            ChangeFeed.managed(control, source=self.db)
        # A managed database cannot be promoted to a tiered store either. The
        # relocation capture tables appear when a relocation starts.
        managed_db = self.root / "managed.db"
        plain = ChangeFeed(managed_db)
        plain.put("b", b"B")
        managed = ChangeFeed.managed(control, source=managed_db)
        # Before relocation starts there is nothing tiering-specific to reject;
        # once the managed capture is installed, tiered enablement must fail.
        destination = self.root / "destination.db"
        managed.start_relocation(destination)
        with self.assertRaises(ValueError):
            ChangeFeed.tiered(managed_db, cold_dir=self.cold, hot_bytes=16)
        # The managed deployment keeps serving normally after the rejection.
        self.assertEqual(managed.put("c", b"C"), 2)


class TieredAcceptanceTest(unittest.TestCase):
    """Acceptance scenario 1: the full 16-byte-budget narrative."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db = self.root / "hot" / "state.db"
        self.db.parent.mkdir()
        self.cold = self.root / "cold"

    def _open(self):
        return ChangeFeed.tiered(self.db, cold_dir=self.cold, hot_bytes=16)

    def _take_cold_offline(self):
        moved = self.root / "cold-away"
        shutil.move(str(self.cold), str(moved))
        return moved

    def _restore_cold(self, moved):
        shutil.move(str(moved), str(self.cold))

    def test_end_to_end_budget_outage_reclaim_and_recovery(self):
        feed = self._open()
        feed.register("audit")
        feed.register_commits("index")
        feed.register_scoped("fast", ["hot"])
        feed.register_parallel("workers", ["cold", "hot"])

        ticket, _, _ = feed.observe_ranges([("cold/", "cold0")])
        self.assertEqual(
            feed.commit_batch(ticket, [("put", "cold/a", b"AAAA"),
                                       ("put", "cold/b", b"BBBB")]),
            (1, 2))
        self.assertEqual(feed.put("hot/x", b"XXXX"), 3)

        seed_ticket, cut = feed.start_bootstrap("seed")
        self.assertEqual(cut, 3)
        self.assertEqual(feed.put("hot/x", b"YYYY"), 4)

        # seq 4 holds 4 old + 4 new bytes; the oldest whole group (1,2 = 8
        # bytes) moves cold so the new commit can stay hot.
        self.assertEqual(feed.log_storage(), (12, 8))
        self.assertEqual(inline_payload_bytes(self.db), 12)
        with closing(sqlite3.connect(str(self.cold / "cold-archive.db"))) as cdb:
            cold_rows = cdb.execute(
                "SELECT seq, length(new_value) FROM cold_payloads ORDER BY seq"
            ).fetchall()
        self.assertEqual(cold_rows, [(1, 4), (2, 4)])

        moved = self._take_cold_offline()
        offline = ChangeFeed.tiered(self.db)

        # Hot-only writes keep working; this 4-byte commit fits exactly.
        self.assertEqual(offline.put("hot/y", b"WWWW"), 5)
        self.assertEqual(offline.log_storage(), (16, 8))
        # Hot-only reads, gets and snapshot loads are unaffected.
        self.assertEqual([e["seq"] for e in offline.read("fast")], [3, 4, 5])
        self.assertEqual(offline.get("hot/x"), b"YYYY")
        self.assertEqual(
            dict(offline.bootstrap_page(seed_ticket)),
            {"cold/a": b"AAAA", "cold/b": b"BBBB", "hot/x": b"XXXX"})

        # Any read whose selection includes a cold group fails wholesale:
        # never a half page, and a failed claim creates no lease.
        with self.assertRaises(ColdStorageUnavailable):
            offline.read_commits("index", event_limit=1)
        with self.assertRaises(ColdStorageUnavailable):
            offline.claim_parallel("workers")
        with closing(sqlite3.connect(str(self.db))) as sdb:
            self.assertEqual(
                sdb.execute("SELECT COUNT(*) FROM parallel_claims").fetchone()[0], 0)

        # A write that would have to spill is rejected atomically.
        before = offline.log_storage()
        with self.assertRaises(ColdStorageUnavailable):
            offline.put("hot/z", b"ZZZZ")
        self.assertIsNone(offline.get("hot/z"))
        self.assertEqual(offline.log_storage(), before)
        # No observation conflict was manufactured by the rejected write.
        obs_ticket, _, _ = offline.observe_ranges([("hot/", "hot0")])
        self._restore_cold(moved)
        restored = ChangeFeed.tiered(self.db)
        # The ticket survived the outage and is still live and unconflicted.
        with closing(sqlite3.connect(str(self.db))) as sdb:
            self.assertEqual(
                sdb.execute("SELECT conflicted FROM observations WHERE ticket=?",
                            (obs_ticket,)).fetchone()[0], 0)
        restored.discard_observation(obs_ticket)

        # event_limit=1 still returns the whole first group with exact bytes.
        groups = restored.read_commits("index", event_limit=1)
        self.assertEqual([tail for tail, _ in groups], [2])
        self.assertEqual([e["seq"] for e in groups[0][1]], [1, 2])
        self.assertEqual([e["new"] for e in groups[0][1]], [b"AAAA", b"BBBB"])

        # First claim covers every currently free key's earliest event; seq 4
        # is blocked behind the unclaimed seq 3 on the same key.
        claim = restored.claim_parallel("workers")
        self.assertEqual([e["seq"] for _, e in claim], [1, 2, 3, 5])
        for _, event in claim:
            self.assertEqual(
                set(event), {"seq", "key", "operation", "old", "new"})
            self.assertIsInstance(event["old"], (bytes, type(None)))
            self.assertIsInstance(event["new"], bytes)

        restored.acknowledge_commit("index", 2)
        restored.acknowledge("audit", 1)
        restored.complete_parallel("workers", claim[0][0])  # complete seq 1
        self.assertEqual(restored.prune(), 1)               # only row 1 is free
        # The archive unit still holds row 2; referenced cold bytes drop to 4.
        self.assertEqual(restored.log_storage(), (16, 4))
        self.assertEqual(restored.collect_cold(), 0)        # unit still referenced
        audit = restored.read("audit")
        self.assertIn((2, b"BBBB"), [(e["seq"], e["new"]) for e in audit])

        # Offline again: consumption obligations alone drive prune, no cold disk.
        moved = self._take_cold_offline()
        off2 = ChangeFeed.tiered(self.db)
        off2.complete_parallel("workers", claim[1][0])     # complete seq 2
        off2.acknowledge("audit", 2)
        self.assertEqual(off2.prune(), 1)
        self.assertEqual(off2.log_storage()[1], 0)          # cold billing zeroed
        with self.assertRaises(ColdStorageUnavailable):
            off2.collect_cold()
        self._restore_cold(moved)

        back = ChangeFeed.tiered(self.db)
        freed = back.collect_cold()
        self.assertEqual(freed, 8)          # whole 8-byte archive unit released
        self.assertEqual(back.collect_cold(), 0)  # repeat collection is a no-op
        self.assertEqual(back.put("next", b"N"), 6)  # watermark never regressed

    def test_noop_writes_never_need_the_cold_disk(self):
        feed = self._open()
        feed.put("hot/k", b"KKKK")
        moved = self._take_cold_offline()
        offline = ChangeFeed.tiered(self.db)
        self.assertIsNone(offline.put("hot/k", b"KKKK"))  # identical value
        self.assertIsNone(offline.delete("missing/key"))
        ticket, _, _ = offline.observe_ranges([("hot/", "hot0")])
        self.assertEqual(
            offline.commit_batch(ticket, [("delete", "hot/k")]), (2,))
        self._restore_cold(moved)


class TieredBudgetSemanticsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db = self.root / "state.db"
        self.cold = self.root / "cold"
        self.feed = ChangeFeed.tiered(self.db, cold_dir=self.cold, hot_bytes=16)

    def test_single_commit_over_budget_raises_dedicated_error_and_is_retryable(self):
        self.feed.register("audit")
        ticket, _, _ = self.feed.observe_ranges([("big/", "big0")])
        with self.assertRaises(LogCommitTooLarge):
            self.feed.commit_batch(
                ticket, [("put", "big/a", b"x" * 9), ("put", "big/b", b"y" * 8)])
        # No half batch, no watermark advance, no KV writes.
        self.assertIsNone(self.feed.get("big/a"))
        self.assertIsNone(self.feed.get("big/b"))
        with closing(sqlite3.connect(str(self.db))) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM changes").fetchone()[0], 0)
        # The ticket was not consumed: a smaller batch under the same ticket works.
        self.assertEqual(
            self.feed.commit_batch(ticket, [("put", "big/a", b"x" * 8)]), (1,))
        # A single 4097-byte value is impossible anyway (value cap 4096), but a
        # single put carrying >budget old+new bytes is still rejected outright.
        self.feed.put("big/c", b"0123456789abcdef")  # exactly 16 hot
        with self.assertRaises(LogCommitTooLarge):
            self.feed.put("big/c", b"fedcba9876543210")  # 16 old + 16 new = 32
        self.assertEqual(self.feed.get("big/c"), b"0123456789abcdef")

    def test_exact_budget_fit_does_not_spill(self):
        self.feed.put("a", b"01234567")
        self.feed.put("b", b"89abcdef")
        self.assertEqual(self.feed.log_storage(), (16, 0))
        with closing(sqlite3.connect(str(self.cold / "cold-archive.db"))) as cdb:
            self.assertEqual(
                cdb.execute("SELECT COUNT(*) FROM cold_archives").fetchone()[0], 0)

    def test_spill_moves_whole_groups_and_keeps_new_commit_hot(self):
        self.feed.register_commits("index")
        ticket, _, _ = self.feed.observe_ranges([("g/", "g0")])
        self.feed.commit_batch(
            ticket, [("put", "g/a", b"AAAA"), ("put", "g/b", b"BBBB")])  # group 2
        self.feed.put("h", b"CCCC")                                      # seq 3
        self.assertEqual(self.feed.log_storage(), (12, 0))
        self.feed.put("h", b"DDDD")                                      # seq 4
        self.assertEqual(self.feed.log_storage(), (12, 8))
        # The two oldest rows share one cold archive unit; new rows stay hot.
        with closing(sqlite3.connect(str(self.cold / "cold-archive.db"))) as cdb:
            units = cdb.execute(
                "SELECT group_tail, payload_bytes FROM cold_archives").fetchall()
        self.assertEqual(units, [(2, 8)])
        # A second spill frees whole groups: the seq-3 singleton (4 bytes) and
        # the seq-4 update (8 bytes) both move so the new commit fits. The
        # seq-5 write and the 8 bytes of seq-6 stay hot (12); the cold tier
        # now references the batch group (8) + seq 3 (4) + seq 4 (8) = 20.
        self.feed.put("i", b"EEEE")                                      # seq 5
        self.assertEqual(self.feed.log_storage(), (16, 8))
        self.feed.put("i", b"FFFF")                                      # seq 6
        self.assertEqual(self.feed.log_storage(), (12, 20))
        groups = [t for t, _ in self.feed.read_commits("index")]
        self.assertEqual(groups, [2, 3, 4, 5, 6])

    def test_failed_spill_leaves_everything_unchanged_and_ticket_retryable(self):
        self.feed.register_commits("index")
        ticket, _, _ = self.feed.observe_ranges([("k/", "l/")])
        self.feed.commit_batch(ticket, [("put", "k/a", b"AAAA"),
                                        ("put", "k/b", b"BBBB")])
        self.feed.put("k/c", b"CCCC")  # 12 hot bytes; the next write must spill
        before = self.feed.log_storage()
        away = self.root / "cold-away"
        shutil.move(str(self.cold), str(away))  # take the cold disk offline
        try:
            # An update carries old+new (8 bytes): 12 + 8 > 16, so it must spill
            # and is rejected while the cold disk is gone.
            with self.assertRaises(ColdStorageUnavailable):
                self.feed.put("k/c", b"DDDD")
            self.assertEqual(self.feed.log_storage(), before)
            self.assertEqual(self.feed.get("k/c"), b"CCCC")  # value unchanged
            # A conditional batch that needs spilling fails the same way, yet
            # its observation ticket stays open and unconflicted.
            ticket2, _, _ = self.feed.observe_ranges([("k/", "l/")])
            with self.assertRaises(ColdStorageUnavailable):
                self.feed.commit_batch(
                    ticket2, [("put", "k/c", b"EEEE"), ("put", "k/f", b"FFFF")])
        finally:
            shutil.move(str(away), str(self.cold))
        # The ticket survived; once the cold disk is back the batch commits
        # (spilling an older group), and the no-half-batch guarantee holds.
        self.assertEqual(
            self.feed.commit_batch(ticket2, [("put", "k/c", b"EEEE"),
                                            ("put", "k/f", b"FFFF")]),
            (4, 5))
        self.assertEqual(self.feed.get("k/c"), b"EEEE")
        self.assertEqual(self.feed.get("k/f"), b"FFFF")


class TieredCrashBoundaryTest(unittest.TestCase):
    """Acceptance scenario 2: real subprocess aborts at commit boundaries."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db = self.root / "hot" / "state.db"
        self.db.parent.mkdir()
        self.cold = self.root / "cold"

    def _child(self, body, env_extra=None):
        code = (
            "import sys\n"
            "sys.path.insert(0, %r)\n"
            "from changefeed import ChangeFeed\n"
            "db, cold = sys.argv[1], sys.argv[2]\n"
            "feed = ChangeFeed.tiered(db, cold_dir=cold, hot_bytes=16)\n"
            "%s\n"
        ) % (str(PROJECT_DIR), body)
        env = dict(os.environ)
        if env_extra:
            env.update(env_extra)
        return subprocess.run(
            [sys.executable, "-I", "-c", code, str(self.db), str(self.cold)],
            capture_output=True, text=True, env=env, timeout=120)

    def _seed(self):
        feed = ChangeFeed.tiered(self.db, cold_dir=self.cold, hot_bytes=16)
        feed.register("audit")
        feed.register_commits("index")
        feed.put("old/a", b"AAAA")
        feed.put("old/b", b"BBBB")
        feed.put("old/c", b"CCCC")
        feed.put("old/d", b"DDDD")  # hot budget full: the next write must spill
        return feed

    def test_abort_before_primary_commit_leaves_old_state_and_collectible_orphan(self):
        self._seed()  # hot is full; the child's write has to move a group cold
        proc = self._child(
            "feed.put('new/x', b'XXXX')",
            env_extra={"CHANGEFEED_TIER_CRASH": "pre_commit"})
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("injected tier failure at pre_commit", proc.stderr)

        feed = ChangeFeed.tiered(self.db, cold_dir=self.cold, hot_bytes=16)
        # The new write never appeared; all old events remain complete and hot.
        self.assertIsNone(feed.get("new/x"))
        self.assertEqual(feed.log_storage(), (16, 0))
        audit = feed.read("audit")
        self.assertEqual([(e["seq"], e["new"]) for e in audit],
                         [(1, b"AAAA"), (2, b"BBBB"), (3, b"CCCC"), (4, b"DDDD")])
        # The durable-but-orphaned cold archive is reclaimed on recovery.
        self.assertGreaterEqual(feed.collect_cold(), 4)
        self.assertEqual(feed.collect_cold(), 0)
        # The same logical write now succeeds and continues the sequence.
        self.assertEqual(feed.put("new/x", b"XXXX"), 5)

    def test_abort_after_commit_before_response_keeps_new_and_old_cold_events(self):
        self._seed()
        proc = self._child(
            "feed.put('new/x', b'XXXX')",
            env_extra={"CHANGEFEED_TIER_CRASH": "post_commit"})
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("injected tier failure at post_commit", proc.stderr)

        feed = ChangeFeed.tiered(self.db, cold_dir=self.cold, hot_bytes=16)
        self.assertEqual(feed.get("new/x"), b"XXXX")
        # Group seq 1 moved cold (4 bytes); new commit stays hot.
        self.assertEqual(feed.log_storage(), (16, 4))
        # The old group is cold and fully readable after the restart.
        groups = feed.read_commits("index", event_limit=1)
        self.assertEqual([e["seq"] for e in groups[0][1]], [1])
        self.assertEqual(groups[0][1][0]["new"], b"AAAA")
        audit = feed.read("audit")
        self.assertEqual([e["seq"] for e in audit], [1, 2, 3, 4, 5])
        # A failed conditional batch stays retryable after a restart: first an
        # over-budget batch is rejected with the dedicated error, then a fitting
        # retry under the same observation ticket commits.
        ticket, _, _ = feed.observe_ranges([("retry/", "retry0")])
        with self.assertRaises(LogCommitTooLarge):
            feed.commit_batch(ticket, [("put", "retry/k", b"x" * 17)])
        reopened = ChangeFeed.tiered(self.db)
        self.assertEqual(
            reopened.commit_batch(ticket, [("put", "retry/k", b"RRRR")]),
            (6,))
        self.assertEqual(reopened.get("retry/k"), b"RRRR")


class TieredReaderCollectorTest(unittest.TestCase):
    """Deterministic interleaving of cold readers, writers and collection."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db = self.root / "hot" / "state.db"
        self.db.parent.mkdir()
        self.cold = self.root / "cold"
        feed = ChangeFeed.tiered(self.db, cold_dir=self.cold, hot_bytes=16)
        feed.register("audit")
        feed.register_commits("index")
        feed.put("old/a", b"AAAA")
        feed.put("old/b", b"BBBB")
        feed.put("old/c", b"CCCC")
        feed.put("old/d", b"DDDD")
        feed.put("old/e", b"EEEE")  # forces the seq-1 group into the cold tier
        self.feed = feed

    def _drain_group_one(self):
        self.feed.acknowledge("audit", 1)
        self.feed.acknowledge_commit("index", 1)
        self.assertEqual(self.feed.prune(), 1)

    def test_collector_waits_for_in_flight_reader_and_never_deletes_live_archive(self):
        # In-process variant: a hook holds the reader inside both read
        # transactions while prune + collect run on another thread.
        entered = threading.Event()
        release = threading.Event()

        def gate():
            entered.set()
            release.wait(5)

        set_tier_hook("cold_read", gate)
        errors = []

        def reader():
            try:
                groups = self.feed.read_commits("index", event_limit=1)
                self._read_result = groups
            except BaseException as exc:  # pragma: no cover - diagnostic
                errors.append(exc)

        thread = threading.Thread(target=reader)
        thread.start()
        self.assertTrue(entered.wait(5))
        # While the read is in flight, prune releases the row and collection
        # attempts to remove its archive unit; commit blocks on the read lock.
        def maintenance():
            self._drain_group_one()
            self._collected = self.feed.collect_cold()

        worker = threading.Thread(target=maintenance)
        worker.start()
        worker.join(timeout=2)
        self.assertTrue(worker.is_alive())  # collector is waiting on the reader
        release.set()
        thread.join(5)
        worker.join(5)
        self.assertEqual(errors, [])
        self.assertEqual(
            [e["seq"] for e in self._read_result[0][1]], [1])
        self.assertEqual(self._read_result[0][1][0]["new"], b"AAAA")
        self.assertEqual(self._collected, 4)
        set_tier_hook("cold_read", None)

    def test_cross_process_reader_blocks_collection_then_succeeds(self):
        gate = self.root / "gate"
        ready = Path(str(gate) + ".ready")
        gate.touch()
        code = (
            "import sys, json\n"
            "sys.path.insert(0, %r)\n"
            "from changefeed import ChangeFeed\n"
            "feed = ChangeFeed.tiered(sys.argv[1])\n"
            "groups = feed.read_commits('index', event_limit=1)\n"
            "print(json.dumps([(t, [e['seq'] for e in ev]) for t, ev in groups]))\n"
        ) % str(PROJECT_DIR)
        env = dict(os.environ, CHANGEFEED_TIER_READ_GATE=str(gate))
        proc = subprocess.Popen(
            [sys.executable, "-I", "-c", code, str(self.db)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
        for _ in range(250):
            if ready.exists():
                break
            threading.Event().wait(0.02)
        self.assertTrue(ready.exists())

        def maintenance():
            self._drain_group_one()
            self._collected = self.feed.collect_cold()

        worker = threading.Thread(target=maintenance)
        worker.start()
        worker.join(timeout=2)
        self.assertTrue(worker.is_alive())  # collection waits deterministically
        gate.unlink()                        # release the reader's lock
        out, err = proc.communicate(timeout=30)
        self.assertEqual(proc.returncode, 0, err)
        worker.join(5)
        self.assertEqual(json.loads(out), [[1, [1]]])
        self.assertEqual(self._collected, 4)

    def test_concurrent_spill_is_never_collected_as_an_orphan(self):
        # The collector cannot delete an archive a concurrent spill is about to
        # reference: both take locks in the same primary-then-cold order.
        feed2 = ChangeFeed.tiered(self.db)
        # First make the seq-1 group collectible and free its archive unit.
        self.feed.acknowledge("audit", 1)
        self.feed.acknowledge_commit("index", 1)
        self.feed.prune()
        self.assertEqual(self.feed.collect_cold(), 4)

        # Fill the hot tier so the next write spills an older group; run a
        # collector concurrently with the spilling write.
        def slow_collect():
            for _ in range(20):
                feed2.collect_cold()

        thread = threading.Thread(target=slow_collect)
        thread.start()
        self.assertEqual(feed2.put("new/z", b"ZZZZ"), 6)
        thread.join(10)
        self.assertFalse(thread.is_alive())
        # The archive written by the spilling commit (the seq-2 group) is
        # intact and readable rather than removed as a false orphan.
        reopened = ChangeFeed.tiered(self.db)
        groups = reopened.read_commits("index")
        tails = [t for t, _ in groups]
        self.assertIn(2, tails)
        cold_events = [e for _, ev in groups for e in ev if e["seq"] == 2]
        self.assertEqual(cold_events[0]["new"], b"BBBB")
        self.assertEqual(reopened.log_storage()[1], 4)


class PlainFeedRegressionTest(unittest.TestCase):
    """The tiered feature must not change ordinary database behaviour."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def test_plain_database_is_unaffected_and_log_storage_is_inline(self):
        path = self.root / "plain.db"
        feed = ChangeFeed(path)
        feed.register("audit")
        feed.register_commits("index")
        ticket, _, _ = feed.observe_ranges([("k/", "k0")])
        feed.commit_batch(ticket, [("put", "k/a", b"AA"), ("put", "k/b", b"BB")])
        feed.put("k/c", b"C")
        # 2 + 2 + 1 = 5 retained inline payload bytes.
        self.assertEqual(feed.log_storage(), (5, 0))
        self.assertEqual(
            [t for t, _ in feed.read_commits("index")], [2, 3])
        # No tier tables are ever populated for a plain database.
        with closing(sqlite3.connect(str(path))) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM cold_groups").fetchone()[0], 0)
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM cold_row_bytes").fetchone()[0], 0)
        feed.acknowledge("audit", 3)
        feed.acknowledge_commit("index", 3)
        self.assertEqual(feed.prune(), 3)
        self.assertEqual(feed.log_storage(), (0, 0))
        with self.assertRaises(RuntimeError):
            feed.collect_cold()


class LargeBacklogIoTest(unittest.TestCase):
    """Acceptance scenario 3: bounded I/O over 8192 x 4 KiB retained events."""

    @unittest.skipUnless(sys.platform.startswith("linux"),
                         "/proc/self/io is Linux-specific")
    def test_reopen_write_and_first_group_each_stay_under_eight_mib(self):
        with TemporaryDirectory() as root_name:
            root = Path(root_name)
            db = root / "hot" / "state.db"
            db.parent.mkdir()
            cold = root / "cold"
            # Build the backlog in the setup phase: not part of the budget.
            builder = ChangeFeed.tiered(db, cold_dir=cold, hot_bytes=HOT_BUDGET_16MIB)
            builder.register_commits("index")
            # Each batch gets a ticket over only its own 64 keys, so no
            # observation ever snapshots more than the 256-row limit.
            for first in range(0, LARGE_KEYS, GROUPS_OF):
                keys = ["k/%05d" % (first + offset) for offset in range(GROUPS_OF)]
                ticket, _, _ = builder.observe_ranges(
                    [(keys[0], "k/%05d" % (first + GROUPS_OF))])
                ops = [("put", key, value_for(key)) for key in keys]
                builder.commit_batch(ticket, ops)
            hot, cold_bytes = builder.log_storage()
            self.assertEqual(hot, HOT_BUDGET_16MIB)
            # Total retained is 8192 x 4 KiB; the hot tier keeps a full
            # 16 MiB window (4096 events), the other 4096 are cold.
            self.assertEqual(cold_bytes, HOT_BUDGET_16MIB)
            del builder

            def measure(body):
                code = (
                    "import sys, json\n"
                    "sys.path.insert(0, %r)\n"
                    "from changefeed import ChangeFeed\n"
                    "def read_io():\n"
                    "    data = {}\n"
                    "    with open('/proc/self/io') as handle:\n"
                    "        for line in handle:\n"
                    "            name, amount = line.split()\n"
                    "            data[name.rstrip(':')] = int(amount)\n"
                    "    return data\n"
                    "db, cold = sys.argv[1], sys.argv[2]\n"
                    "before = read_io()\n"
                    "%s\n"
                    "after = read_io()\n"
                    "print(json.dumps({'rchar': after['rchar'] - before['rchar'],"
                    " 'wchar': after['wchar'] - before['wchar'],"
                    " 'result': result}))\n"
                ) % (str(PROJECT_DIR), body)
                proc = subprocess.run(
                    [sys.executable, "-I", "-c", code, str(db), str(cold)],
                    capture_output=True, text=True, timeout=600)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                data = json.loads(proc.stdout)
                self.assertLessEqual(data["rchar"], LIMIT_8MIB, data)
                self.assertLessEqual(data["wchar"], LIMIT_8MIB, data)
                return data

            reopen = measure(
                "result = ChangeFeed.tiered(db).log_storage()")
            self.assertEqual(tuple(reopen["result"]),
                             (HOT_BUDGET_16MIB, HOT_BUDGET_16MIB))

            write = measure(
                "feed = ChangeFeed.tiered(db)\n"
                "result = feed.put('k/new', %r)" % value_for("k/new"))
            self.assertEqual(write["result"], LARGE_KEYS + 1)
            # The single new commit spills exactly one more whole old group of
            # 64 events (256 KiB): those bytes join the cold total, while the
            # new 4 KiB commit stays hot in the freed window.
            hot, cold_bytes = ChangeFeed.tiered(db).log_storage()
            group_bytes = GROUPS_OF * 4096
            self.assertEqual(hot, HOT_BUDGET_16MIB - group_bytes + 4096)
            self.assertEqual(cold_bytes, HOT_BUDGET_16MIB + group_bytes)

            read = measure(
                "feed = ChangeFeed.tiered(db)\n"
                "result = [(tail, len(events)) for tail, events in"
                " feed.read_commits('index', event_limit=1)]")
            self.assertEqual(read["result"][0][1], GROUPS_OF)
            # First and last payloads of the first cold group are exact bytes.
            feed = ChangeFeed.tiered(db)
            first_group = feed.read_commits("index", event_limit=1)[0][1]
            self.assertEqual(first_group[0]["new"], value_for("k/00000"))
            self.assertEqual(first_group[-1]["new"], value_for("k/00063"))


if __name__ == "__main__":
    unittest.main()
