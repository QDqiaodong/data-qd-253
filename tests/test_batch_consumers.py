"""Whole-commit batch consumer tests: grouping, budgets, acks, retention."""
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from changefeed import ChangeFeed


def _seqs(path):
    with closing(sqlite3.connect(str(path))) as db:
        return [r[0] for r in db.execute("SELECT seq FROM changes ORDER BY seq")]


class BatchConsumerAcceptanceTest(unittest.TestCase):
    """The migration scenario run against two databases, one batched one not."""

    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.tmp = tmp

    def _feed(self, name):
        return ChangeFeed(Path(self.tmp.name) / name)

    def test_grouped_migration_versus_single_key_migration(self):
        batched = self._feed("a.db"); single = self._feed("b.db")
        for feed in (batched, single):
            self.assertEqual(feed.put("left/route", b"A"), 1)
            self.assertEqual(feed.register("audit"), 1)
            self.assertEqual(feed.register_commits("index"), 1)
            self.assertEqual(feed.register_scoped("right-eye", ["right"]), 1)
            self.assertEqual(feed.register_parallel("left-eye", ["left"]), 1)

        # First database: the whole migration is one batch commit.
        ticket, _, _ = batched.observe_ranges([("left/", "left0"), ("right/", "right0")])
        self.assertEqual(
            batched.commit_batch(ticket, [("delete", "left/route"), ("put", "right/route", b"A")]),
            (2, 3))
        self.assertEqual(batched.put("extra/k", b"E"), 4)

        # Second database: the same event sequence as two old single-key commits.
        self.assertEqual(single.delete("left/route"), 2)
        self.assertEqual(single.put("right/route", b"A"), 3)
        self.assertEqual(single.put("extra/k", b"E"), 4)
        self.assertEqual(_seqs(self._db_path("a.db")), [1, 2, 3, 4])
        self.assertEqual(_seqs(self._db_path("b.db")), [1, 2, 3, 4])

        # event_limit=1: the batch index receives the whole migration group at
        # once, while the split database only hands over the first (delete)
        # single-key group.
        groups_a = batched.read_commits("index", event_limit=1)
        self.assertEqual([tail for tail, _ in groups_a], [3])
        self.assertEqual([e["seq"] for e in groups_a[0][1]], [2, 3])
        self.assertEqual([e["operation"] for e in groups_a[0][1]], ["delete", "put"])
        with self.assertRaises(ValueError):
            batched.acknowledge_commit("index", 2)  # middle of the group

        groups_b = single.read_commits("index", event_limit=1)
        self.assertEqual([tail for tail, _ in groups_b], [2])
        self.assertIsNone(single.acknowledge_commit("index", 2))
        self.assertEqual([tail for tail, _ in single.read_commits("index")], [3, 4])

        # Old-style audit still streams every event individually on both sides.
        self.assertEqual([e["seq"] for e in batched.read("audit")], [2, 3, 4])
        self.assertEqual([e["seq"] for e in single.read("audit")], [2, 3, 4])
        batched.acknowledge("audit", 4); single.acknowledge("audit", 4)

        # The scoped/parallel subscribers see exactly their side.
        self.assertEqual([e["seq"] for e in batched.read("right-eye")], [3])
        claim = batched.claim_parallel("left-eye")
        self.assertEqual([event["seq"] for _, event in claim], [2])
        for token, _ in claim:
            batched.complete_parallel("left-eye", token)

        # The pre-registration event seq 1 is already past every ack/cut, so
        # it is reclaimed immediately; the whole unacknowledged migration group
        # (2,3) is kept together by the batch horizon and seq 4 stays beyond it.
        self.assertEqual(batched.prune(), 1)
        self.assertEqual(_seqs(self._db_path("a.db")), [2, 3, 4])

        # Once the whole group is acknowledged, its delete is reclaimed while
        # the scoped subscriber still holds the write row; seq 4 stays too.
        self.assertIsNone(batched.acknowledge_commit("index", 3))
        self.assertEqual(batched.prune(), 1)
        self.assertEqual(_seqs(self._db_path("a.db")), [3, 4])
        self.assertEqual([e["seq"] for e in batched.read("right-eye")], [3])
        batched.acknowledge("right-eye", 3)

        # Reopen: only the unacknowledged suffix group is readable and the old
        # position can be acknowledged again.
        reopened = ChangeFeed(self._db_path("a.db"))
        self.assertEqual([tail for tail, _ in reopened.read_commits("index")], [4])
        self.assertIsNone(reopened.acknowledge_commit("index", 3))
        reopened.acknowledge_commit("index", 4)
        self.assertEqual(reopened.read_commits("index"), ())

    def _db_path(self, name):
        return Path(self.tmp.name) / name


class BatchConsumerGroupingTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"
        self.feed = ChangeFeed(self.path)

    def test_groups_are_stable_and_budgeted(self):
        f = self.feed
        self.assertEqual(f.register_commits("idx"), 0)
        self.assertEqual(f.put("a", b"1"), 1)
        ticket, _, _ = f.observe_ranges([("k/", "k0")])
        self.assertEqual(f.commit_batch(ticket, [("put", "k/1", b"x"), ("put", "k/2", b"y")]), (2, 3))
        self.assertEqual(f.put("b", b"2"), 4)
        ticket2, _, _ = f.observe_ranges([("k/", "k0")])
        self.assertEqual(f.commit_batch(ticket2, [("put", "k/3", b"z")]), (5,))

        # Repeated reads with the same ack are byte-for-byte identical.
        first = f.read_commits("idx", event_limit=256)
        again = f.read_commits("idx", event_limit=256)
        self.assertEqual(first, again)
        self.assertEqual([tail for tail, _ in first], [1, 3, 4, 5])
        self.assertEqual([e["seq"] for e in first[1][1]], [2, 3])
        self.assertEqual(set(first[0][1][0]), {"seq", "key", "operation", "old", "new"})

        # Budget 2 holds the one-event first group; adding the two-event group
        # would exceed it, so only the complete prefix that fits is returned.
        self.assertEqual(
            [tail for tail, _ in f.read_commits("idx", event_limit=2)], [1])
        # Budget 3 fits both groups exactly.
        self.assertEqual(
            [tail for tail, _ in f.read_commits("idx", event_limit=3)], [1, 3])
        # Budget 1 still returns the first whole group, never a split group.
        head = f.read_commits("idx", event_limit=1)
        self.assertEqual([tail for tail, _ in head], [1])
        self.assertEqual(len(head[0][1]), 1)

        # A group larger than the budget ships alone as the first group.
        big_ticket, _, _ = f.observe_ranges([("big/", "big0")])
        ops = [("put", "big/%d" % i, b"v") for i in range(5)]
        f.commit_batch(big_ticket, ops)  # seqs 6..10, one group ending at 10
        oversize = f.read_commits("idx", event_limit=1)
        self.assertEqual([tail for tail, _ in oversize], [1])
        f.acknowledge_commit("idx", 5)
        oversize = f.read_commits("idx", event_limit=1)
        self.assertEqual([tail for tail, _ in oversize], [10])
        self.assertEqual(len(oversize[0][1]), 5)
        self.assertEqual(f.read_commits("idx", event_limit=256)[0][0], 10)

    def test_noop_batches_never_form_groups(self):
        f = self.feed
        self.assertEqual(f.register_commits("idx"), 0)
        ticket, _, _ = f.observe_ranges([("k/", "k0")])
        self.assertEqual(f.commit_batch(ticket, [("delete", "k/gone")]), ())
        self.assertEqual(f.read_commits("idx"), ())
        self.assertEqual(f.put("k/real", b"v"), 1)
        groups = f.read_commits("idx")
        self.assertEqual([tail for tail, _ in groups], [1])

    def test_acknowledgement_rules(self):
        f = self.feed
        f.put("a", b"1")
        self.assertEqual(f.register_commits("idx"), 1)
        ticket, _, _ = f.observe_ranges([("k/", "k0")])
        f.commit_batch(ticket, [("put", "k/1", b"x"), ("put", "k/2", b"y")])  # seqs 2,3
        f.put("b", b"2")  # seq 4

        for bad in (True, False, 1.5, "3", None):
            with self.assertRaises(ValueError):
                f.acknowledge_commit("idx", bad)
        with self.assertRaises(ValueError):
            f.acknowledge_commit("idx", 2)   # middle event of a group
        with self.assertRaises(ValueError):
            f.acknowledge_commit("idx", 9)   # ahead of any commit
        with self.assertRaises(ValueError):
            f.acknowledge_commit("idx", 0)   # backwards from the start position 1
        # Re-acknowledging the current position always succeeds.
        self.assertIsNone(f.acknowledge_commit("idx", 1))
        # Forward jumps may skip several whole groups without reading first.
        self.assertIsNone(f.acknowledge_commit("idx", 4))
        with self.assertRaises(ValueError):
            f.acknowledge_commit("idx", 3)   # now backwards
        self.assertIsNone(f.acknowledge_commit("idx", 4))
        self.assertEqual(f.read_commits("idx"), ())

    def test_reack_succeeds_after_position_is_pruned(self):
        f = self.feed
        self.assertEqual(f.register_commits("idx"), 0)
        self.assertEqual(f.put("a", b"1"), 1)
        f.acknowledge_commit("idx", 1)
        self.assertEqual(f.prune(), 1)
        self.assertIsNone(f.acknowledge_commit("idx", 1))  # row gone, still ok

    def test_prune_group_atomicity_and_late_consumer(self):
        f = self.feed
        self.assertEqual(f.register_commits("early"), 0)
        ticket, _, _ = f.observe_ranges([("k/", "k0")])
        f.commit_batch(ticket, [("put", "k/1", b"x"), ("put", "k/2", b"y")])  # 1,2
        f.put("z", b"z")  # 3
        # A later batch consumer starts at the watermark: residual rows of old
        # groups must never be presented as new commits.
        self.assertEqual(f.register_commits("late"), 3)
        self.assertEqual(f.read_commits("late"), ())
        f.acknowledge_commit("early", 3)
        self.assertEqual(f.prune(), 3)
        self.assertEqual(_seqs(self.path), [])
        ticket2, _, _ = f.observe_ranges([("k/", "k0")])
        f.commit_batch(ticket2, [("put", "k/3", b"w")])  # seq 4
        self.assertEqual([tail for tail, _ in f.read_commits("late")], [4])
        self.assertEqual([tail for tail, _ in f.read_commits("early")], [4])

    def test_interleaved_connections_share_group_state(self):
        a = self.feed
        b = ChangeFeed(self.path)
        self.assertEqual(a.register_commits("idx"), 0)
        ticket, _, _ = a.observe_ranges([("k/", "k0")])
        b.commit_batch(ticket, [("put", "k/1", b"x"), ("put", "k/2", b"y")])
        self.assertEqual([tail for tail, _ in a.read_commits("idx")], [2])
        b.acknowledge_commit("idx", 2)
        self.assertEqual(a.read_commits("idx"), ())

    def test_group_cannot_be_partially_pruned(self):
        f = self.feed
        f.register("audit")
        self.assertEqual(f.register_commits("idx"), 0)
        ticket, _, _ = f.observe_ranges([("k/", "l/")])
        f.commit_batch(ticket, [("put", "k/1", b"x"), ("put", "k/2", b"y")])  # group 1,2
        f.acknowledge("audit", 2)
        # Even with every old-style obligation released, the batch horizon keeps
        # both rows of the unacknowledged group together.
        self.assertEqual(f.prune(), 0)
        self.assertEqual(_seqs(self.path), [1, 2])
        f.acknowledge_commit("idx", 2)
        self.assertEqual(f.prune(), 2)
        self.assertEqual(_seqs(self.path), [])

    def test_first_oversize_group_ships_alone_then_paging_resumes(self):
        f = self.feed
        self.assertEqual(f.register_commits("idx"), 0)
        f.put("warmup", b"w")  # seq 1, one-event group
        ticket, _, _ = f.observe_ranges([("big/", "c/")])
        ops = [("put", "big/%d" % i, b"v") for i in range(4)]
        f.commit_batch(ticket, ops)  # seqs 2..5, one four-event group
        f.put("tail", b"t")         # seq 6
        first = f.read_commits("idx", event_limit=2)
        self.assertEqual([tail for tail, _ in first], [1])  # fits prefix only
        f.acknowledge_commit("idx", 1)
        oversize = f.read_commits("idx", event_limit=2)
        self.assertEqual([tail for tail, _ in oversize], [5])  # whole big group
        self.assertEqual(len(oversize[0][1]), 4)
        f.acknowledge_commit("idx", 5)
        self.assertEqual([tail for tail, _ in f.read_commits("idx", event_limit=2)], [6])


class BatchConsumerRegistrationTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"
        self.feed = ChangeFeed(self.path)

    def test_name_collisions_and_cap(self):
        f = self.feed
        f.register("full")
        f.register_scoped("scoped", ["red"])
        f.register_parallel("parallel", ["red"])
        loading, _ = f.start_bootstrap("loading")
        for name in ("full", "scoped", "parallel", "loading"):
            with self.assertRaises(ValueError):
                f.register_commits(name)
        # The old entries cannot take over a batch name either.
        self.assertEqual(f.register_commits("batch"), 0)
        with self.assertRaises(ValueError): f.register("batch")
        with self.assertRaises(ValueError): f.register_scoped("batch", ["red"])
        with self.assertRaises(ValueError): f.register_parallel("batch", ["red"])
        with self.assertRaises(ValueError): f.start_bootstrap("batch")
        # Old entry points keep their unknown-name behaviour for batch names.
        with self.assertRaises(KeyError): f.read("batch")
        with self.assertRaises(ValueError): f.acknowledge("batch", 1)
        # Batch entry points reject unknown or other-type names with KeyError.
        with self.assertRaises(KeyError): f.read_commits("missing")
        with self.assertRaises(KeyError): f.acknowledge_commit("missing", 1)
        with self.assertRaises(KeyError): f.read_commits("full")
        with self.assertRaises(KeyError): f.acknowledge_commit("full", 1)
        f.abort_bootstrap(loading)

        f.put("k", b"v")
        self.assertEqual(f.register_commits("batch"), 0)  # repeated: existing position
        for i in range(31):
            self.assertEqual(f.register_commits("b%02d" % i), 1)
        with self.assertRaises(ValueError):
            f.register_commits("overflow")
        # Old-style consumers are not capped by the batch limit.
        for i in range(40):
            f.register("old%02d" % i)

    def test_invalid_names_and_limits(self):
        f = self.feed
        for name in ("", None, 5, "\ud800"):
            with self.assertRaises(ValueError):
                f.register_commits(name)
        f.register_commits("idx")
        for bad in (0, 257, -1, True, False, 1.0, "3", None):
            with self.assertRaises(ValueError):
                f.read_commits("idx", event_limit=bad)


if __name__ == "__main__":
    unittest.main()
