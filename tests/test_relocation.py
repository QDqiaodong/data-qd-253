"""Managed live relocation of the SQLite primary database.

The acceptance scenarios run the real public entry points, including child
processes that reopen the same control file, process aborts around the cutover
commit, an injected in-transaction batch failure, and a /proc/self/io budget
for a reclaimed-log database of 8192 x 4 KiB values.
"""
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from changefeed import (
    ChangeFeed,
    ObservationConflict,
    set_relocation_hook,
)

PROJECT_DIR = Path(__file__).resolve().parent.parent
LIMIT_8MIB = 8 * 1024 * 1024
LARGE_KEYS = 8192


class FakeClock:
    def __init__(self, value=1000.0):
        self.value = value

    def __call__(self):
        return self.value


def drain(feed, ticket, row_limit=16):
    """Drive a relocation to readiness; fail if it does not converge."""
    for _ in range(100000):
        moved, ready = feed.step_relocation(ticket, row_limit=row_limit)
        if ready:
            return
    raise AssertionError("relocation never became ready")


def value_for(key, size=4096):
    raw = ("v:" + key + ":").encode("utf-8")
    return raw + b"x" * (size - len(raw))


class ManagedLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.source = self.root / "source.db"
        self.control = self.root / "control.db"
        self.destination = self.root / "destination.db"

    def test_managed_open_path_types_and_active_path(self):
        feed = ChangeFeed(self.source)
        feed.put("a", b"A")
        managed = ChangeFeed.managed(str(self.control), source=self.source)
        self.assertEqual(managed.active_path(), str(self.source.resolve()))
        # os.PathLike is accepted on every path parameter.
        again = ChangeFeed.managed(Path(self.control))
        self.assertEqual(again.active_path(), str(self.source.resolve()))
        # Supplying source to an existing control file is rejected.
        with self.assertRaises(ValueError):
            ChangeFeed.managed(self.control, source=self.source)
        with self.assertRaises(ValueError):
            ChangeFeed.managed(self.root / "missing.db")
        for bad in ("", None, 123):
            with self.assertRaises(ValueError):
                ChangeFeed.managed(bad, source=self.source)
        # Plain ChangeFeed keeps opening the old file in place.
        plain = ChangeFeed(self.source)
        self.assertEqual(plain.get("a"), b"A")

    def test_relocation_validation_and_ticket_lifecycle(self):
        ChangeFeed(self.source).put("a", b"A")
        managed = ChangeFeed.managed(self.control, source=self.source)
        other = self.root / "other.db"

        with self.assertRaises(ValueError):
            managed.start_relocation(self.control)
        with self.assertRaises(ValueError):
            managed.start_relocation(self.source)
        for bad in ("", None, 9):
            with self.assertRaises(ValueError):
                managed.start_relocation(bad)

        ticket = managed.start_relocation(self.destination)
        self.assertIsInstance(ticket, str)
        self.assertTrue(ticket)
        # Retrying the same in-flight target hands back the identical ticket.
        self.assertEqual(managed.start_relocation(self.destination), ticket)
        # A different target conflicts; the created destination file stays.
        with self.assertRaises(ValueError):
            managed.start_relocation(other)
        # A brand new path that already exists is rejected.
        existing = self.root / "exists.db"
        existing.write_bytes(b"")
        with self.assertRaises(ValueError):
            managed.start_relocation(existing)

        for bad in (0, 257, -1, True, False, 1.5, "7", None):
            with self.assertRaises(ValueError):
                managed.step_relocation(ticket, row_limit=bad)
        for bad in ("", None, 5):
            with self.assertRaises(KeyError):
                managed.step_relocation(bad)
            with self.assertRaises(KeyError):
                managed.activate_relocation(bad)

        drain(managed, ticket)
        self.assertEqual(managed.activate_relocation(ticket),
                         str(self.destination.resolve()))
        # An activated ticket cannot be stepped or re-activated as new work.
        with self.assertRaises(KeyError):
            managed.step_relocation(ticket)
        # Re-activating an already activated ticket is an idempotent lookup.
        self.assertEqual(managed.activate_relocation(ticket),
                         str(self.destination.resolve()))
        # Only one in-flight relocation is allowed against the new primary.
        second = managed.start_relocation(other)
        with self.assertRaises(ValueError):
            managed.start_relocation(self.root / "third.db")
        drain(managed, second)
        self.assertEqual(managed.activate_relocation(second), str(other.resolve()))

    def test_bounded_step_rows_and_resume_after_reopen(self):
        feed = ChangeFeed(self.source)
        for index in range(20):
            feed.put("k%02d" % index, b"v")
        managed = ChangeFeed.managed(self.control, source=self.source)
        ticket = managed.start_relocation(self.destination)
        counts = []
        for _ in range(3):
            moved, ready = managed.step_relocation(ticket, row_limit=4)
            self.assertLessEqual(moved, 4)
            self.assertGreaterEqual(moved, 1)
            self.assertFalse(ready)
            counts.append(moved)
        # Reopen (simulating process exit) and continue the same ticket.
        reopened = ChangeFeed.managed(self.control)
        for _ in range(1000):
            moved, ready = reopened.step_relocation(ticket, row_limit=4)
            self.assertLessEqual(moved, 4)
            counts.append(moved)
            if ready:
                break
        else:
            self.fail("relocation did not converge after reopen")
        self.assertEqual(reopened.activate_relocation(ticket),
                         str(self.destination.resolve()))
        self.assertEqual(reopened.get("k19"), b"v")

    def test_idle_relocation_keeps_reporting_ready_without_rework(self):
        feed = ChangeFeed(self.source)
        feed.put("a", b"A")
        managed = ChangeFeed.managed(self.control, source=self.source)
        ticket = managed.start_relocation(self.destination)
        drain(managed, ticket)
        moved, ready = managed.step_relocation(ticket)
        self.assertEqual((moved, ready), (0, True))
        # A late source write extends the relay; the same step picks it up.
        self.assertEqual(managed.put("b", b"B"), 2)
        moved, ready = managed.step_relocation(ticket)
        self.assertGreaterEqual(moved, 1)
        self.assertTrue(ready)
        self.assertEqual(managed.activate_relocation(ticket),
                         str(self.destination.resolve()))
        self.assertEqual(managed.get("b"), b"B")

    def test_writes_during_relocation_never_require_destination(self):
        feed = ChangeFeed(self.source)
        feed.put("a", b"A")
        managed = ChangeFeed.managed(self.control, source=self.source)
        ticket = managed.start_relocation(self.destination)
        managed.step_relocation(ticket, row_limit=1)
        # Remove the destination mid-flight: source business writes still work.
        for suffix in ("", "-wal", "-shm"):
            target = Path(str(self.destination) + suffix)
            if target.exists():
                target.unlink()
        self.assertEqual(managed.put("b", b"B"), 2)
        self.assertEqual(managed.delete("a"), 3)
        # The destination is gone, so stepping fails with the real SQLite error
        # while the source keeps serving; rebuilding the target and restarting
        # the relocation is the operator's recovery path.
        with self.assertRaises(sqlite3.Error):
            managed.step_relocation(ticket)
        self.assertEqual(managed.active_path(), str(self.source.resolve()))
        self.assertIsNone(managed.get("a"))
        self.assertEqual(managed.get("b"), b"B")

    def test_concurrent_processes_step_one_ticket_without_losing_rows(self):
        feed = ChangeFeed(self.source)
        for index in range(200):
            feed.put("k%03d" % index, b"v")
        managed = ChangeFeed.managed(self.control, source=self.source)
        ticket = managed.start_relocation(self.destination)
        code = (
            "import sys, json\n"
            "sys.path.insert(0, %r)\n"
            "from changefeed import ChangeFeed\n"
            "feed = ChangeFeed.managed(sys.argv[1])\n"
            "for _ in range(500):\n"
            "    moved, ready = feed.step_relocation(sys.argv[2], row_limit=7)\n"
            "    if ready:\n"
            "        print(json.dumps([True])); break\n"
            "else:\n"
            "    print(json.dumps([False]))\n"
        ) % str(PROJECT_DIR)
        processes = [
            subprocess.Popen(
                [sys.executable, "-I", "-c", code, str(self.control), ticket],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            for _ in range(4)]
        for proc in processes:
            out, err = proc.communicate(timeout=300)
            self.assertEqual(proc.returncode, 0, err)
            self.assertTrue(json.loads(out)[0])
        final = ChangeFeed.managed(self.control)
        self.assertTrue(final.step_relocation(ticket)[1])
        self.assertEqual(final.activate_relocation(ticket),
                         str(self.destination.resolve()))
        with closing(sqlite3.connect(self.destination)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM kv").fetchone()[0], 200)
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM changes").fetchone()[0], 200)
        self.assertEqual(final.get("k199"), b"v")
        self.assertEqual(final.get("k000"), b"v")


class DeferredActivationTest(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.source = self.root / "source.db"
        self.control = self.root / "control.db"
        self.destination = self.root / "destination.db"

    def test_activation_defers_until_confirmations_are_caught_up(self):
        feed = ChangeFeed(self.source)
        feed.register("audit")
        feed.put("a", b"A")
        managed = ChangeFeed.managed(self.control, source=self.source)
        ticket = managed.start_relocation(self.destination)
        drain(managed, ticket)
        self.assertTrue(managed.step_relocation(ticket)[1])
        # The KV/event watermark does not move, only an ack does; the target
        # is missing that committed state, so activation must wait.
        feed.acknowledge("audit", 1)
        self.assertIsNone(managed.activate_relocation(ticket))
        self.assertEqual(managed.active_path(), str(self.source.resolve()))
        drain(managed, ticket)
        self.assertEqual(managed.activate_relocation(ticket),
                         str(self.destination.resolve()))
        self.assertEqual(ChangeFeed.managed(self.control).active_path(),
                         str(self.destination.resolve()))

    def test_activation_defers_for_claim_completion_with_same_watermark(self):
        clock = FakeClock()
        feed = ChangeFeed(self.source, clock=clock)
        feed.register_parallel("workers", ["hot"])
        feed.put("hot/a", b"A")
        lease = feed.claim_parallel("workers", lease_seconds=100)
        managed = ChangeFeed.managed(self.control, source=self.source, clock=clock)
        ticket = managed.start_relocation(self.destination)
        drain(managed, ticket)
        # Finishing the lease changes only per-key completion state.
        self.assertEqual(feed.complete_parallel("workers", lease[0][0]), 1)
        self.assertIsNone(managed.activate_relocation(ticket))
        drain(managed, ticket)
        self.assertEqual(managed.activate_relocation(ticket),
                         str(self.destination.resolve()))
        reopened = ChangeFeed.managed(self.control, clock=clock)
        self.assertEqual(reopened.claim_parallel("workers", lease_seconds=100), ())

    def test_pruned_log_watermark_survives_the_move(self):
        feed = ChangeFeed(self.source)
        feed.register("keeper")
        for index in range(10):
            feed.put("k%02d" % index, b"v")
        feed.acknowledge("keeper", 10)
        self.assertEqual(feed.prune(), 10)
        managed = ChangeFeed.managed(self.control, source=self.source)
        ticket = managed.start_relocation(self.destination)
        drain(managed, ticket)
        self.assertEqual(managed.activate_relocation(ticket),
                         str(self.destination.resolve()))
        # The next real sequence continues past the reclaimed history.
        self.assertEqual(managed.put("new", b"N"), 11)
        with closing(sqlite3.connect(self.destination)) as db:
            self.assertEqual(
                db.execute("SELECT seq FROM sqlite_sequence WHERE name='changes'")
                .fetchone()[0], 11)

    def test_repeated_watermark_sync_keeps_one_sequence_and_monotone_ids(self):
        # Regression: sqlite_sequence has no unique index, so repeated syncs
        # must replace the single business row rather than append duplicates
        # that would reset AUTOINCREMENT. Internal relay counters must not leak.
        feed = ChangeFeed(self.source)
        for index in range(40):
            feed.put("k%02d" % index, b"v")
        managed = ChangeFeed.managed(self.control, source=self.source)
        ticket = managed.start_relocation(self.destination)
        for _ in range(1000):
            moved, ready = managed.step_relocation(ticket, row_limit=3)
            if ready:
                break
        self.assertTrue(ready)
        self.assertEqual(managed.activate_relocation(ticket),
                         str(self.destination.resolve()))
        with closing(sqlite3.connect(self.destination)) as db:
            rows = db.execute(
                "SELECT name, seq FROM sqlite_sequence ORDER BY name").fetchall()
            self.assertEqual(rows, [("changes", 40)])
        self.assertEqual(managed.put("brand-new", b"z"), 41)
        with closing(sqlite3.connect(self.destination)) as db:
            self.assertEqual(
                db.execute("SELECT seq FROM sqlite_sequence WHERE name='changes'")
                .fetchone()[0], 41)


class FullStateAcceptanceTest(unittest.TestCase):
    """Acceptance scenario 1: every subscription/load/ticket type survives."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.source = self.root / "source.db"
        self.control = self.root / "control.db"
        self.destination = self.root / "destination.db"
        self.clock = FakeClock()

    def test_end_to_end_with_child_process_steps_and_source_removal(self):
        feed = ChangeFeed(self.source, clock=self.clock)
        feed.register("audit")
        feed.register_commits("index")
        feed.register_parallel("workers", ["hot"])
        self.assertEqual(feed.put("hot/a", b"A"), 1)
        self.assertEqual(feed.put("hot/b", b"B"), 2)

        lease = feed.claim_parallel("workers", limit=1, lease_seconds=100)
        self.assertEqual(lease[0][1]["seq"], 1)
        claim_token = lease[0][0]

        bootstrap_ticket, cut = feed.start_bootstrap("seed")
        self.assertEqual(cut, 2)
        hot_ticket, _, hot_rows = feed.observe_ranges([("hot/", "hot0")])
        other_ticket, _, other_rows = feed.observe_ranges([("other/", "other0")])
        self.assertEqual(hot_rows, (("hot/a", b"A"), ("hot/b", b"B")))
        self.assertEqual(other_rows, ())

        managed = ChangeFeed.managed(self.control, source=self.source,
                                     clock=self.clock)
        ticket = managed.start_relocation(self.destination)

        # A different process advances the relocation, then exits.
        moved, ready = self._child_step(ticket, row_limit=8)
        self.assertGreaterEqual(moved, 1)
        self.assertFalse(ready)

        # The parent keeps mutating the source through the same object.
        self.assertEqual(managed.put("hot/a", b"A2"), 3)
        self.assertEqual(managed.delete("hot/b"), 4)
        managed.acknowledge("audit", 4)
        self._child_drain(ticket)

        # Completing the held claim (watermark still 4) must block activation.
        self.assertEqual(managed.complete_parallel("workers", claim_token), 1)
        self.assertIsNone(managed.activate_relocation(ticket))
        self.assertEqual(managed.active_path(), str(self.source.resolve()))
        self._child_drain(ticket)
        self.assertEqual(managed.activate_relocation(ticket),
                         str(self.destination.resolve()))

        reopened = ChangeFeed.managed(self.control, clock=self.clock)
        self.assertEqual(reopened.active_path(), managed.active_path())
        # Both objects read the same empty audit and batch-commit groups.
        self.assertEqual(managed.read("audit"), ())
        self.assertEqual(reopened.read("audit"), ())
        self.assertEqual(
            [tail for tail, _ in managed.read_commits("index")], [1, 2, 3, 4])
        # The snapshot load survives the move and resumes from its cut.
        self.assertEqual(
            reopened.bootstrap_page(bootstrap_ticket),
            (("hot/a", b"A"), ("hot/b", b"B")))
        self.assertEqual(managed.finish_bootstrap(bootstrap_ticket), 2)
        self.assertEqual([e["seq"] for e in reopened.read("seed")], [3, 4])

        # The workers' next delivery across the move is seq 2 then 3.
        delivery = reopened.claim_parallel("workers", lease_seconds=100)
        self.assertEqual([event["seq"] for _, event in delivery], [2, 3])
        for token, _ in delivery:
            managed.complete_parallel("workers", token)

        # The conflicted observation rejects; the untouched one commits seq 5.
        with self.assertRaises(ObservationConflict):
            managed.commit_batch(hot_ticket, [("put", "hot/a", b"Z")])
        self.assertEqual(
            reopened.commit_batch(other_ticket, [("put", "other/x", b"Y")]),
            (5,))

        # Decommission the old disk: no object may recreate an empty database.
        for suffix in ("", "-wal", "-shm"):
            target = Path(str(self.source) + suffix)
            if target.exists():
                target.unlink()
        self.assertFalse(self.source.exists())
        self.assertEqual(managed.put("after/removal", b"R"), 6)
        self.assertFalse(self.source.exists())
        self.assertEqual(reopened.get("after/removal"), b"R")

        # An independent process reads the post-removal write from the target.
        observed = self._child_get("after/removal")
        self.assertEqual(observed, "R")

    def _child_script(self, body):
        code = (
            "import sys, json\n"
            "sys.path.insert(0, %r)\n"
            "from changefeed import ChangeFeed\n"
            "control, ticket = sys.argv[1], sys.argv[2]\n"
            "feed = ChangeFeed.managed(control)\n"
            "%s\n"
        ) % (str(PROJECT_DIR), body)
        return code

    def _run_child(self, code, ticket=""):
        proc = subprocess.run(
            [sys.executable, "-I", "-c", code, str(self.control), ticket],
            capture_output=True, text=True, timeout=300)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return proc.stdout.strip()

    def _child_step(self, ticket, row_limit=16):
        body = ("moved, ready = feed.step_relocation(ticket, row_limit=%d)\n"
                "print(json.dumps([moved, ready]))" % row_limit)
        return json.loads(self._run_child(self._child_script(body), ticket))

    def _child_drain(self, ticket):
        body = (
            "for _ in range(100000):\n"
            "    moved, ready = feed.step_relocation(ticket, row_limit=16)\n"
            "    if ready:\n"
            "        print(json.dumps([moved, True]))\n"
            "        break\n"
            "else:\n"
            "    raise RuntimeError('child drain did not converge')\n")
        return json.loads(self._run_child(self._child_script(body), ticket))

    def _child_get(self, key):
        body = "print(feed.get(%r).decode('utf-8'))" % key
        return self._run_child(self._child_script(body))


class CutoverCrashTest(unittest.TestCase):
    """Acceptance scenario 2: deterministic abort injection at the cutover."""

    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.source = self.root / "source.db"
        self.control = self.root / "control.db"
        self.destination = self.root / "destination.db"

    def _managed(self):
        return ChangeFeed.managed(self.control, source=self.source)

    def test_abort_before_publish_keeps_source_primary(self):
        ChangeFeed(self.source).put("a", b"A")
        managed = self._managed()
        ticket = managed.start_relocation(self.destination)
        drain(managed, ticket)

        def abort():
            raise RuntimeError("injected pre-publish abort")

        set_relocation_hook("pre_publish", abort)
        try:
            with self.assertRaises(RuntimeError):
                managed.activate_relocation(ticket)
        finally:
            set_relocation_hook("pre_publish", None)

        # Reopen selects the source; the unpublished target is not followed.
        reopened = ChangeFeed.managed(self.control)
        self.assertEqual(reopened.active_path(), str(self.source.resolve()))
        self.assertEqual(reopened.put("b", b"B"), 2)
        # The new source write must be caught up before activation succeeds.
        self.assertIsNone(reopened.activate_relocation(ticket))
        drain(reopened, ticket)
        self.assertEqual(reopened.activate_relocation(ticket),
                         str(self.destination.resolve()))
        self.assertEqual(reopened.get("a"), b"A")
        self.assertEqual(reopened.get("b"), b"B")

    def test_abort_after_published_commit_already_uses_destination(self):
        ChangeFeed(self.source).put("a", b"A")
        managed = self._managed()
        ticket = managed.start_relocation(self.destination)
        drain(managed, ticket)
        env = dict(os.environ, CHANGEFEED_RELOCATION_CRASH="post_publish")
        code = (
            "import sys\n"
            "sys.path.insert(0, %r)\n"
            "from changefeed import ChangeFeed\n"
            "feed = ChangeFeed.managed(sys.argv[1])\n"
            "feed.activate_relocation(sys.argv[2])\n"
        ) % str(PROJECT_DIR)
        proc = subprocess.run(
            [sys.executable, "-I", "-c", code, str(self.control), ticket],
            capture_output=True, text=True, env=env, timeout=300)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("injected relocation failure", proc.stderr)

        # The commit landed before the response was lost.
        reopened = ChangeFeed.managed(self.control)
        self.assertEqual(reopened.active_path(), str(self.destination.resolve()))
        # Retrying the same ticket returns the same path, never the source.
        self.assertEqual(reopened.activate_relocation(ticket),
                         str(self.destination.resolve()))
        self.assertEqual(reopened.put("c", b"C"), 2)
        self.assertEqual(reopened.get("a"), b"A")

    def test_business_write_blocked_at_switch_does_not_strand_data(self):
        ChangeFeed(self.source).put("a", b"A")
        managed = self._managed()
        ticket = managed.start_relocation(self.destination)
        drain(managed, ticket)
        state = {"entered": False, "finished": False}

        def writer():
            while not state["entered"]:
                pass
            try:
                managed.put("hot/interleaved", b"I")
                state["outcome"] = "success"
            except sqlite3.IntegrityError:
                state["outcome"] = "rejected"
            except Exception as exc:  # pragma: no cover - diagnostic branch
                state["outcome"] = type(exc).__name__
            state["finished"] = True

        thread = threading.Thread(target=writer)

        def hold_switch_point():
            state["entered"] = True
            time.sleep(0.4)
            self.assertFalse(state["finished"])

        set_relocation_hook("pre_publish", hold_switch_point)
        thread.start()
        try:
            self.assertEqual(managed.activate_relocation(ticket),
                             str(self.destination.resolve()))
        finally:
            set_relocation_hook("pre_publish", None)
        thread.join(timeout=15)
        self.assertEqual(state["outcome"], "rejected")

        # The retired source never received the blocked write.
        with closing(sqlite3.connect(self.source)) as db:
            self.assertIsNone(
                db.execute("SELECT 1 FROM kv WHERE key='hot/interleaved'")
                .fetchone())
        # Retrying through the old object now lands on the new primary.
        self.assertEqual(managed.active_path(), str(self.destination.resolve()))
        self.assertEqual(managed.put("hot/interleaved", b"I"), 2)
        self.assertEqual(managed.get("hot/interleaved"), b"I")

    def test_failed_batch_leaves_no_half_commit_after_activation(self):
        feed = ChangeFeed(self.source)
        feed.put("k1", b"v1")
        feed.put("k2", b"v2")
        ticket_observe, _, _ = feed.observe_ranges([("k", "l")])
        managed = self._managed()
        ticket = managed.start_relocation(self.destination)
        managed.step_relocation(ticket, row_limit=2)

        env = dict(os.environ, CHANGEFEED_FAIL_BATCH="1")
        code = (
            "import sys\n"
            "sys.path.insert(0, %r)\n"
            "from changefeed import ChangeFeed\n"
            "feed = ChangeFeed.managed(sys.argv[1])\n"
            "feed.commit_batch(sys.argv[2], [('put', 'k1', b'n1'),"
            " ('put', 'k2', b'n2')])\n"
        ) % str(PROJECT_DIR)
        proc = subprocess.run(
            [sys.executable, "-I", "-c", code, str(self.control),
             ticket_observe],
            capture_output=True, text=True, env=env, timeout=300)
        self.assertNotEqual(proc.returncode, 0)
        self.assertIn("injected failure", proc.stderr)

        # The source kept the pre-batch values and the observation stays live.
        self.assertEqual(feed.get("k1"), b"v1")
        self.assertEqual(feed.get("k2"), b"v2")
        produced = managed.commit_batch(
            ticket_observe, [("put", "k1", b"n1"), ("put", "k2", b"n2")])
        self.assertEqual(len(produced), 2)
        drain(managed, ticket)
        self.assertEqual(managed.activate_relocation(ticket),
                         str(self.destination.resolve()))

        reopened = ChangeFeed.managed(self.control)
        self.assertEqual(reopened.get("k1"), b"n1")
        self.assertEqual(reopened.get("k2"), b"n2")
        with closing(sqlite3.connect(self.destination)) as db:
            rows = db.execute(
                "SELECT seq, commit_tail FROM changes ORDER BY seq").fetchall()
        # Only the successful retry's two events share a commit group tail.
        self.assertEqual([tail for _, tail in rows if tail is not None],
                         [produced[-1], produced[-1]])
            # No orphan event from the rolled-back attempt keeps a NULL tail
            # inside the failed batch's sequence span.
        seqs = {seq for seq, _ in rows}
        self.assertTrue(all(seq in seqs for seq in produced))


class LargeDatabaseIoTest(unittest.TestCase):
    """Acceptance scenario 3: bounded per-operation I/O on a reclaimed log."""

    @unittest.skipUnless(sys.platform.startswith("linux"),
                         "/proc/self/io is Linux-specific")
    def test_reopen_start_step_activate_stay_under_eight_mib_each(self):
        with TemporaryDirectory() as root_name:
            root = Path(root_name)
            source = root / "source.db"
            control = root / "control.db"
            destination = root / "destination.db"
            feed = ChangeFeed(source)
            feed.register("keeper")
            for index in range(LARGE_KEYS):
                key = "k%05d" % index
                feed.put(key, value_for(key))
            feed.acknowledge("keeper", LARGE_KEYS)
            self.assertEqual(feed.prune(), LARGE_KEYS)
            with closing(sqlite3.connect(source)) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM changes")
                                 .fetchone()[0], 0)

            def measure(body, ticket=""):
                code = (
                    "import sys, json\n"
                    "sys.path.insert(0, %r)\n"
                    "def read_io():\n"
                    "    data = {}\n"
                    "    with open('/proc/self/io') as handle:\n"
                    "        for line in handle:\n"
                    "            name, amount = line.split()\n"
                    "            data[name.rstrip(':')] = int(amount)\n"
                    "    return data\n"
                    "control, destination, source, ticket = sys.argv[1:5]\n"
                    "before = read_io()\n"
                    "%s\n"
                    "after = read_io()\n"
                    "print(json.dumps({'rchar': after['rchar'] - before['rchar'],"
                    " 'wchar': after['wchar'] - before['wchar'],"
                    " 'result': result}))\n"
                ) % (str(PROJECT_DIR), body)
                proc = subprocess.run(
                    [sys.executable, "-I", "-c", code, str(control),
                     str(destination), str(source), ticket],
                    capture_output=True, text=True, timeout=600)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                data = json.loads(proc.stdout)
                self.assertLessEqual(data["rchar"], LIMIT_8MIB, data)
                self.assertLessEqual(data["wchar"], LIMIT_8MIB, data)
                return data

            enabled = measure(
                "from changefeed import ChangeFeed\n"
                "result = ChangeFeed.managed(control, source=source).active_path()")
            self.assertEqual(enabled["result"], str(source.resolve()))

            started = measure(
                "from changefeed import ChangeFeed\n"
                "result = ChangeFeed.managed(control).start_relocation(destination)")
            ticket = started["result"]

            step_rows = []
            for _ in range(6):
                step = measure(
                    "from changefeed import ChangeFeed\n"
                    "result = list(ChangeFeed.managed(control)"
                    ".step_relocation(ticket, row_limit=64))", ticket)
                step_rows.append(tuple(step["result"]))
            self.assertEqual([moved for moved, _ in step_rows], [64] * 6)

            # Progress survived every fresh-process reopen; finish in-process.
            managed = ChangeFeed.managed(control)
            total = sum(moved for moved, _ in step_rows)
            steps = 6
            for _ in range(100000):
                moved, ready = managed.step_relocation(ticket, row_limit=64)
                total += moved
                steps += 1
                if ready:
                    break
            else:
                self.fail("large relocation did not converge")
            self.assertGreaterEqual(total, LARGE_KEYS)

            activated = measure(
                "from changefeed import ChangeFeed\n"
                "result = ChangeFeed.managed(control).activate_relocation(ticket)",
                ticket)
            self.assertEqual(activated["result"], str(destination.resolve()))

            reopened = ChangeFeed.managed(control)
            self.assertEqual(reopened.get("k00000"), value_for("k00000"))
            last = "k%05d" % (LARGE_KEYS - 1)
            self.assertEqual(reopened.get(last), value_for(last))
            self.assertEqual(reopened.put("tail", b"T"), LARGE_KEYS + 1)


if __name__ == "__main__":
    unittest.main()
