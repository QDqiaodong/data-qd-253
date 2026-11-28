"""Parallel key-relay subscription tests: claims, leases, completion, pruning."""
import json
import sqlite3
import subprocess
import sys
import threading
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from changefeed import ChangeFeed

PROJECT_DIR = Path(__file__).resolve().parent.parent


class FakeClock:
    def __init__(self, value=0):
        self.value = value

    def __call__(self):
        return self.value


class ParallelAcceptanceTest(unittest.TestCase):
    """The end-to-end scenario from the specification."""

    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"
        self.clock = FakeClock(0)
        self.feed = ChangeFeed(self.path, clock=self.clock)

    def _seqs(self):
        with closing(sqlite3.connect(self.path)) as db:
            return [r[0] for r in db.execute("SELECT seq FROM changes ORDER BY seq")]

    def test_full_relay_lease_prune_and_reopen_scenario(self):
        f = self.feed
        f.register("audit")
        self.assertEqual(f.register_parallel("p1", ["red"]), 0)
        self.assertEqual(f.register_parallel("p2", ["red"]), 0)
        self.assertEqual(f.put("red/hot", b"A"), 1)
        self.assertEqual(f.delete("red/hot"), 2)
        self.assertEqual(f.put("red/free", b"B"), 3)
        self.assertEqual(f.put("blue/other", b"C"), 4)
        ticket, cut = f.start_bootstrap("replica")
        self.assertEqual(cut, 4)
        self.assertEqual(f.put("red/hot", b"A2"), 5)
        self.assertEqual(f.put("red/fast", b"D"), 6)
        self.assertEqual(f.put("green/other", b"E"), 7)

        self.clock.value = 10
        c1 = f.claim_parallel("p1", limit=2, lease_seconds=5)
        c2 = f.claim_parallel("p2", limit=2, lease_seconds=5)
        self.assertEqual([e["seq"] for _, e in c1], [1, 3])
        self.assertEqual([e["seq"] for _, e in c2], [1, 3])
        for batch in (c1, c2):
            self.assertEqual([e["key"] for _, e in batch], ["red/hot", "red/free"])
            self.assertTrue(all(isinstance(token, str) and token for token, _ in batch))
        # Each claim gets its own opaque tokens.
        self.assertNotEqual(c1[0][0], c2[0][0])
        self.assertEqual(len({t for batch in (c1, c2) for t, _ in batch}), 4)

        # Audit still reads the whole log; before it acknowledges nothing is
        # reclaimable at all.
        self.assertEqual([e["seq"] for e in f.read("audit")], [1, 2, 3, 4, 5, 6, 7])
        self.assertEqual(f.prune(), 0)
        self.assertEqual(self._seqs(), [1, 2, 3, 4, 5, 6, 7])
        f.acknowledge("audit", 7)

        # Seq 3 needs BOTH subscriptions done before it can go; the unmatched
        # blue row 4 sits at the load cut horizon and may go first.
        self.assertEqual(f.complete_parallel("p1", c1[1][0]), 3)
        self.assertEqual(f.prune(), 1)  # row 4 only: p2 still owes 3
        self.assertEqual(self._seqs(), [1, 2, 3, 5, 6, 7])
        self.assertEqual(f.complete_parallel("p2", c2[1][0]), 3)
        self.assertEqual(f.prune(), 1)  # now both subscriptions are done with 3
        self.assertEqual(self._seqs(), [1, 2, 5, 6, 7])

        # The red/hot leases are still live, so only red/fast (seq 6) is free.
        n1 = f.claim_parallel("p1", lease_seconds=3600)
        n2 = f.claim_parallel("p2", lease_seconds=3600)
        self.assertEqual([e["seq"] for _, e in n1], [6])
        self.assertEqual([e["seq"] for _, e in n2], [6])
        self.assertEqual(f.complete_parallel("p1", n1[0][0]), 6)
        self.assertEqual(f.complete_parallel("p2", n2[0][0]), 6)
        self.assertEqual(f.prune(), 0)  # the active load cut still protects 6, 7

        f.abort_bootstrap(ticket)
        self.assertEqual(f.prune(), 2)  # 6 and the unmatched green row 7
        self.assertEqual(self._seqs(), [1, 2, 5])

        # Reopen at time 15: every lease taken at 10 with ttl 5 has expired.
        self.clock.value = 15
        reopened = ChangeFeed(self.path, clock=self.clock)
        old_token = c1[0][0]
        with self.assertRaises(ValueError): reopened.complete_parallel("p1", old_token)
        again = reopened.claim_parallel("p1", limit=1)
        self.assertEqual(len(again), 1)
        new_token, event = again[0]
        self.assertEqual(event["seq"], 1)
        self.assertNotEqual(new_token, old_token)
        # The stale token cannot disturb the fresh lease or any progress.
        with self.assertRaises(ValueError): reopened.complete_parallel("p1", old_token)
        self.assertEqual(reopened.complete_parallel("p1", new_token), 1)

        # The delete (seq 2) only becomes claimable after the put (seq 1).
        nxt = reopened.claim_parallel("p1", limit=10)
        self.assertEqual([e["seq"] for _, e in nxt], [2])
        self.assertEqual((nxt[0][1]["operation"], nxt[0][1]["old"], nxt[0][1]["new"]),
                         ("delete", b"A", None))
        self.assertEqual(reopened.complete_parallel("p1", nxt[0][0]), 2)
        # Only after the delete is finished may the recreate (seq 5) be relayed.
        nxt2 = reopened.claim_parallel("p1", limit=10)
        self.assertEqual([e["seq"] for _, e in nxt2], [5])
        self.assertEqual((nxt2[0][1]["key"], nxt2[0][1]["new"]), ("red/hot", b"A2"))
        self.assertEqual(self._seqs(), [1, 2, 5])

    def test_two_connections_claim_different_keys_at_once(self):
        f = self.feed
        f.register_parallel("p", ["red"])
        f.put("red/a", b"1"); f.put("red/b", b"2")
        other = ChangeFeed(self.path, clock=self.clock)
        results = []
        errors = []

        def grab(handle):
            try:
                results.append(handle.claim_parallel("p", limit=1, lease_seconds=60))
            except BaseException as exc:  # pragma: no cover - failure reporting
                errors.append(exc)

        t1 = threading.Thread(target=grab, args=(f,))
        t2 = threading.Thread(target=grab, args=(other,))
        t1.start(); t2.start(); t1.join(); t2.join()
        self.assertEqual(errors, [])
        self.assertEqual([len(batch) for batch in results], [1, 1])
        keys = {batch[0][1]["key"] for batch in results}
        self.assertEqual(keys, {"red/a", "red/b"})
        seqs = {batch[0][1]["seq"] for batch in results}
        self.assertEqual(seqs, {1, 2})

    def test_same_key_never_gets_two_live_leases(self):
        f = self.feed
        f.register_parallel("p", ["red"])
        f.put("red/a", b"1")
        other = ChangeFeed(self.path, clock=self.clock)
        results = []

        def grab(handle):
            results.append(handle.claim_parallel("p", limit=1, lease_seconds=60))

        t1 = threading.Thread(target=grab, args=(f,))
        t2 = threading.Thread(target=grab, args=(other,))
        t1.start(); t2.start(); t1.join(); t2.join()
        sizes = sorted(len(batch) for batch in results)
        self.assertEqual(sizes, [0, 1])  # exactly one holder, never two

    def test_separate_subscriptions_hold_independent_leases_on_one_key(self):
        f = self.feed
        f.register_parallel("p1", ["red"]); f.register_parallel("p2", ["red"])
        f.put("red/a", b"1")
        t1 = f.claim_parallel("p1")[0][0]
        t2 = f.claim_parallel("p2")[0][0]
        self.assertNotEqual(t1, t2)
        self.assertEqual(f.complete_parallel("p1", t1), 1)
        self.assertEqual(f.complete_parallel("p2", t2), 1)

    def test_unmatched_event_prunes_with_only_parallel_subscriptions(self):
        f = self.feed
        f.register_parallel("p", ["red"])
        self.assertEqual(f.put("green/x", b"g"), 1)
        self.assertEqual(f.prune(), 1)
        self.assertEqual(self._seqs(), [])
        self.assertEqual(f.put("red/a", b"1"), 2)
        self.assertEqual(f.prune(), 0)  # the matching event stays until completed
        token, event = f.claim_parallel("p")[0]
        self.assertEqual(event["seq"], 2)
        f.complete_parallel("p", token)
        self.assertEqual(f.prune(), 1)
        self.assertEqual(self._seqs(), [])

    def test_trigger_abort_leaves_no_kv_and_no_deliverable_event(self):
        f = self.feed
        f.register_parallel("p", ["red"])
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""
                CREATE TRIGGER reject_red BEFORE INSERT ON changes
                WHEN NEW.key GLOB 'red/*'
                BEGIN SELECT RAISE(ABORT, 'red change rejected'); END
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            f.put("red/x", b"X")
        self.assertIsNone(f.get("red/x"))
        self.assertEqual(f.claim_parallel("p"), ())
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DROP TRIGGER reject_red")
        reopened = ChangeFeed(self.path, clock=self.clock)
        self.assertEqual(reopened.claim_parallel("p"), ())
        self.assertEqual(reopened.put("red/y", b"Y"), 1)
        self.assertEqual(reopened.claim_parallel("p")[0][1]["key"], "red/y")


class ParallelClaimLeaseTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"
        self.clock = FakeClock(0)
        self.feed = ChangeFeed(self.path, clock=self.clock)

    def test_per_key_ordering_and_lease_skipping(self):
        f = self.feed
        f.register_parallel("p", ["red"])
        f.put("red/k", b"1"); f.put("red/k", b"2"); f.put("red/other", b"x"); f.put("red/k", b"3")
        batch = f.claim_parallel("p", limit=100)
        # Only the earliest event of each key is handed out, in seq order.
        self.assertEqual([(e["seq"], e["key"]) for _, e in batch], [(1, "red/k"), (3, "red/other")])
        # No further claim while both leases are live.
        self.assertEqual(f.claim_parallel("p"), ())
        f.complete_parallel("p", batch[0][0])
        nxt = f.claim_parallel("p")
        self.assertEqual([e["seq"] for _, e in nxt], [2])
        with self.assertRaises(ValueError): f.complete_parallel("p", batch[0][0])  # token consumed
        # Expiry at the exact boundary instant re-delivers seq 2 with a new
        # token; the already-free other key is relayed in the same round.
        self.clock.value = 30
        redeliver = f.claim_parallel("p")
        by_seq = {e["seq"]: token for token, e in redeliver}
        self.assertEqual(sorted(by_seq), [2, 3])
        self.assertNotEqual(by_seq[2], nxt[0][0])
        with self.assertRaises(ValueError): f.complete_parallel("p", nxt[0][0])  # old token dead
        f.complete_parallel("p", by_seq[2])
        f.complete_parallel("p", by_seq[3])
        last = f.claim_parallel("p")
        self.assertEqual([e["seq"] for _, e in last], [4])

    def test_expiry_instant_counts_as_expired_and_token_changes(self):
        f = self.feed
        f.register_parallel("p", ["red"])
        f.put("red/k", b"1")
        first = f.claim_parallel("p", lease_seconds=5)[0]
        self.clock.value = 4
        self.assertEqual(f.claim_parallel("p"), ())  # still live at t=4
        self.clock.value = 5                          # expiry instant counts as expired
        second = f.claim_parallel("p", lease_seconds=5)[0]
        self.assertEqual(second[1]["seq"], first[1]["seq"])
        self.assertNotEqual(second[0], first[0])
        with self.assertRaises(ValueError): f.complete_parallel("p", first[0])
        self.assertEqual(f.complete_parallel("p", second[0]), 1)

    def test_argument_validation_and_unknown_names(self):
        f = self.feed
        f.register("old"); f.register_parallel("p", ["red"])
        f.put("red/k", b"1")
        with self.assertRaises(KeyError): f.claim_parallel("missing")
        with self.assertRaises(KeyError): f.complete_parallel("missing", "anything")
        with self.assertRaises(KeyError): f.claim_parallel("old")
        for bad in (0, 101, -1, True, False, 1.0, "3", None):
            with self.assertRaises(ValueError): f.claim_parallel("p", limit=bad)
        for bad in (0, 3601, -1, True, False, 1.0, "30", None):
            with self.assertRaises(ValueError): f.claim_parallel("p", lease_seconds=bad)
        for bad in ("", None, 123):
            with self.assertRaises(ValueError): f.complete_parallel("p", bad)
        with self.assertRaises(ValueError): f.complete_parallel("p", "claim-unknown")
        # Failed calls changed nothing: the single event is still unclaimed.
        self.assertEqual([e["seq"] for _, e in f.claim_parallel("p")], [1])

    def test_old_entries_reject_parallel_names_and_vice_versa(self):
        f = self.feed
        f.register_parallel("p", ["red"])
        with self.assertRaises(ValueError): f.register("p")
        with self.assertRaises(ValueError): f.register_scoped("p", ["red"])
        with self.assertRaises(ValueError): f.start_bootstrap("p")
        with self.assertRaises(KeyError): f.read("p")
        with self.assertRaises(ValueError): f.acknowledge("p", 1)
        f.register_scoped("s", ["red"])
        with self.assertRaises(ValueError): f.register_parallel("s", ["red"])
        f.register("full")
        with self.assertRaises(ValueError): f.register_parallel("full", ["red"])
        ticket, _ = f.start_bootstrap("loading")
        with self.assertRaises(ValueError): f.register_parallel("loading", ["red"])
        f.abort_bootstrap(ticket)

    def test_reregister_keeps_watermark_scopes_and_progress(self):
        f = self.feed
        self.assertEqual(f.put("red/a", b"old"), 1)
        self.assertEqual(f.register_parallel("p", ["red", "blue"]), 1)
        f.put("red/a", b"new")  # seq 2
        token, event = f.claim_parallel("p")[0]
        self.assertEqual(event["seq"], 2)
        f.complete_parallel("p", token)
        self.assertEqual(f.register_parallel("p", ("blue", "red")), 1)  # same scopes, any order
        self.assertEqual(f.claim_parallel("p"), ())  # completion survived
        with self.assertRaises(ValueError): f.register_parallel("p", ["red"])
        with self.assertRaises(ValueError): f.register_parallel("p", ["red", "green"])

    def test_registration_validation_matches_scoped_rules(self):
        f = self.feed
        for name in ("", None, 5, "\ud800"):
            with self.assertRaises(ValueError): f.register_parallel(name, ["red"])
        bad_scopes = (
            None, "red", 5, {"red"}, [], (), ["red"] * 9,
            ["red", "red"], [""], ["a/b"], ["/"], [None], [5], ["\ud800"],
        )
        for scopes in bad_scopes:
            with self.assertRaises(ValueError): f.register_parallel("c", scopes)
        with self.assertRaises(KeyError): f.claim_parallel("c")

    def test_parallel_subscription_cap(self):
        f = self.feed
        for i in range(32):
            f.register_parallel("p%02d" % i, ["ns%02d" % i])
        with self.assertRaises(ValueError): f.register_parallel("overflow", ["red"])

    def test_completed_progress_survives_reopen_and_prune_gap(self):
        f = self.feed
        f.register_parallel("p", ["red"])
        for i in range(1, 5):
            f.put("red/k%d" % i, b"v")
        batch = f.claim_parallel("p", limit=2)
        for token, _ in batch:
            f.complete_parallel("p", token)
        self.assertEqual(f.prune(), 2)
        reopened = ChangeFeed(self.path, clock=self.clock)
        remaining = reopened.claim_parallel("p", limit=10)
        self.assertEqual([e["seq"] for _, e in remaining], [3, 4])

    def test_foreign_token_rejected_without_state_change(self):
        f = self.feed
        f.register_parallel("p1", ["red"]); f.register_parallel("p2", ["red"])
        f.put("red/k", b"1")
        t1 = f.claim_parallel("p1")[0][0]
        t2 = f.claim_parallel("p2")[0][0]
        with self.assertRaises(ValueError): f.complete_parallel("p1", t2)
        with self.assertRaises(ValueError): f.complete_parallel("p2", t1)
        # Both leases remain live and completable by their real owners.
        self.assertEqual(f.complete_parallel("p1", t1), 1)
        self.assertEqual(f.complete_parallel("p2", t2), 1)

    def test_prune_keeps_unclaimed_timed_out_and_inflight_events(self):
        f = self.feed
        f.register_parallel("p", ["red"])
        f.put("red/a", b"1"); f.put("red/b", b"2"); f.put("red/c", b"3")
        batch = f.claim_parallel("p", limit=1, lease_seconds=5)
        self.assertEqual(batch[0][1]["key"], "red/a")
        self.clock.value = 10  # lease expired
        self.assertEqual(f.prune(), 0)  # expired delivery is still owed
        self.assertEqual(
            [r[0] for r in sqlite3.connect(self.path).execute("SELECT seq FROM changes ORDER BY seq")],
            [1, 2, 3])
        redelivered = f.claim_parallel("p", limit=10)
        self.assertEqual([e["seq"] for _, e in redelivered], [1, 2, 3])
        for token, _ in redelivered:
            f.complete_parallel("p", token)
        self.assertEqual(f.prune(), 3)

    def test_watermark_skips_pre_registration_events(self):
        f = self.feed
        f.put("red/a", b"old")  # seq 1
        self.assertEqual(f.register_parallel("p", ["red"]), 1)
        f.put("red/a", b"new")  # seq 2
        batch = f.claim_parallel("p")
        self.assertEqual([e["seq"] for _, e in batch], [2])


class DefaultClockLeaseTest(unittest.TestCase):
    def test_default_wall_clock_expires_leases_after_reopen(self):
        import time
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "state.db"
        feed = ChangeFeed(path)  # no injected clock: system time base
        feed.register_parallel("p", ["red"])
        feed.put("red/a", b"1")
        old_token = feed.claim_parallel("p", lease_seconds=1)[0][0]
        reopened = ChangeFeed(path)
        time.sleep(1.05)  # the deadline instant itself already counts as expired
        with self.assertRaises(ValueError): reopened.complete_parallel("p", old_token)
        redelivered = reopened.claim_parallel("p")
        self.assertEqual([e["seq"] for _, e in redelivered], [1])
        self.assertNotEqual(redelivered[0][0], old_token)


_CHILD = r"""
import json, sqlite3, sys
sys.path.insert(0, sys.argv[2])

# Count SQLite VM steps across every connection this process opens.
steps = []
real_connect = sqlite3.connect
def counting_connect(*args, **kwargs):
    db = real_connect(*args, **kwargs)
    slot = [0]; steps.append(slot)
    def progress():
        slot[0] += 1
        return 0
    db.set_progress_handler(progress, 1)
    return db
sqlite3.connect = counting_connect

from changefeed import ChangeFeed
feed = ChangeFeed(sys.argv[1])                       # opening the library counts
claims = feed.claim_parallel("worker", limit=2)      # ...and so does this claim round
print(json.dumps({
    "steps": sum(slot[0] for slot in steps),
    "claims": [[e["seq"], e["key"], e["operation"]] for token, e in claims],
}))
"""


class ParallelStepBudgetTest(unittest.TestCase):
    HOT_UPDATES = 4096

    def test_hot_key_lease_does_not_scan_its_history(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "state.db"
        feed = ChangeFeed(path)
        feed.register("keeper")  # full consumer retaining every hot event
        self.assertEqual(feed.register_parallel("worker", ["red"]), 0)
        self.assertEqual(feed.put("red/hot", b"v0"), 1)
        lease = feed.claim_parallel("worker", limit=1, lease_seconds=3600)
        self.assertEqual(lease[0][1]["seq"], 1)  # held live for the whole test
        for i in range(1, self.HOT_UPDATES + 1):
            feed.put("red/hot", b"v%d" % i)
        free_seq = feed.put("red/free", b"free")
        self.assertEqual(free_seq, self.HOT_UPDATES + 2)

        proc = subprocess.run(
            [sys.executable, "-I", "-c", _CHILD, str(path), str(PROJECT_DIR)],
            capture_output=True, text=True, timeout=300,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout)
        self.assertLessEqual(out["steps"], 3000)
        # Only the other key may be relayed; the hot key's first event is leased.
        self.assertEqual(out["claims"], [[free_seq, "red/free", "put"]])
        # The retained hot-key history stays readable by the full consumer.
        seqs = [e["seq"] for e in feed.read("keeper", limit=self.HOT_UPDATES + 10)]
        self.assertEqual(len(seqs), self.HOT_UPDATES + 2)
        self.assertEqual(seqs[0], 1)
        self.assertEqual(seqs[-1], free_seq)


if __name__ == "__main__":
    unittest.main()
