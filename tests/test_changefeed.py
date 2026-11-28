import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from changefeed import ChangeFeed


class ChangeFeedTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"; self.feed = ChangeFeed(self.path)

    def test_consumer_replay_ack_and_prune_across_reopen(self):
        feed = self.feed; self.assertEqual(feed.register("search"), 0)
        self.assertEqual(feed.put("a", b"one"), 1)
        self.assertEqual(feed.put("a", b"one"), None)
        self.assertEqual(feed.put("a", b"two"), 2)
        feed.put("b", b"x"); feed.delete("a")
        events = feed.read("search", limit=2)
        self.assertEqual([e["seq"] for e in events], [1, 2])
        self.assertEqual(events[1]["old"], b"one")
        feed.acknowledge("search", 2)
        self.assertEqual(feed.prune(), 2)
        reopened = ChangeFeed(self.path)
        self.assertEqual([e["seq"] for e in reopened.read("search")], [3, 4])
        self.assertIsNone(reopened.get("a"))
        self.assertEqual(reopened.get("b"), b"x")

    def test_all_consumers_hold_retention_and_late_consumer_starts_at_tip(self):
        f = self.feed; f.register("slow"); f.put("k", b"1"); f.register("fast")
        f.put("k", b"2"); f.acknowledge("fast", 2)
        self.assertEqual(f.prune(), 0)
        f.acknowledge("slow", 1); self.assertEqual(f.prune(), 1)
        self.assertEqual(f.register("new"), 2)
        self.assertEqual(f.read("new"), ())

    def test_ack_cannot_skip_uncommitted_future_sequence(self):
        f = self.feed; f.register("c"); f.put("k", b"1")
        with self.assertRaises(ValueError): f.acknowledge("c", 9)


class BootstrapTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"; self.feed = ChangeFeed(self.path)

    def _seed_snapshot(self):
        f = self.feed
        self.assertEqual(f.put("a", b"A1"), 1)
        self.assertEqual(f.put("b", b"B1"), 2)
        f.register("old")                      # ack 2
        self.assertEqual(f.put("c", b"C1"), 3)
        f.register("other")                    # ack 3
        f.acknowledge("other", 3)
        self.assertEqual(f.prune(), 2)
        ticket, cut = f.start_bootstrap("old")
        self.assertEqual(cut, 3)
        self.assertEqual(f.bootstrap_page(ticket, limit=1), (("a", b"A1"),))
        return ticket

    def _mutate_past_cut(self):
        f = self.feed
        self.assertEqual(f.delete("b"), 4)
        self.assertEqual(f.put("c", b"C2"), 5)
        self.assertEqual(f.put("aa", b"AA"), 6)
        self.assertEqual(f.put("a", b"A2"), 7)
        f.acknowledge("other", 7)

    def test_snapshot_isolated_from_later_writes_and_prunes(self):
        f = self.feed
        ticket = self._seed_snapshot()
        self._mutate_past_cut()
        # Old index may only reach the cut, even though 4..7 are committed.
        self.assertEqual([e["seq"] for e in f.read("old")], [3])
        with self.assertRaises(ValueError): f.acknowledge("old", 7)
        f.acknowledge("old", 3)
        # Only the safe prefix before the cut is reclaimable.
        self.assertEqual(f.prune(), 1)
        # A fresh process resumes the same ticket/after from the same database.
        reopened = ChangeFeed(self.path)
        self.assertEqual(reopened.bootstrap_page(ticket, after="a"), (("b", b"B1"), ("c", b"C1")))
        self.assertEqual(reopened.bootstrap_page(ticket, after="c"), ())
        self.assertEqual(reopened.bootstrap_page(ticket, after="b"), (("c", b"C1"),))
        self.assertEqual(reopened.finish_bootstrap(ticket), 3)
        # Handoff continues the old index name past the cut, without a gap.
        self.assertEqual([e["seq"] for e in reopened.read("old")], [4, 5, 6, 7])
        reopened.acknowledge("old", 7)
        self.assertEqual(reopened.prune(), 4)

    def test_abort_leaves_old_progress_untouched(self):
        f = self.feed
        ticket = self._seed_snapshot()
        self._mutate_past_cut()
        self.assertEqual([e["seq"] for e in f.read("old")], [3])
        with self.assertRaises(ValueError): f.acknowledge("old", 7)
        # Abort while "old" still sits at 2: it must neither jump to 3 (cut)
        # nor be stranded at the cut.
        self.assertEqual(f.abort_bootstrap(ticket), None)
        self.assertEqual([e["seq"] for e in f.read("old")], [3, 4, 5, 6, 7])
        with self.assertRaises(KeyError): f.abort_bootstrap(ticket)
        with self.assertRaises(KeyError): f.finish_bootstrap(ticket)
        with self.assertRaises(KeyError): f.bootstrap_page(ticket)

    def test_new_name_cut_survives_pruned_log_and_blocks_register(self):
        f = self.feed
        self.assertEqual(f.put("k", b"v"), 1)
        f.register("solo"); f.acknowledge("solo", 1); self.assertEqual(f.prune(), 1)
        # KV still has content but the log is empty; the cut is the historical
        # high-water mark, never 0.
        ticket, cut = f.start_bootstrap("fresh")
        self.assertEqual(cut, 1)
        with self.assertRaises(ValueError): f.register("fresh")
        with self.assertRaises(KeyError): f.read("fresh")
        with self.assertRaises(ValueError): f.acknowledge("fresh", 1)
        self.assertEqual(f.put("k", b"v2"), 2)
        f.acknowledge("solo", 2)
        # Already acknowledged, but the active cut still protects seq 2.
        self.assertEqual(f.prune(), 0)
        self.assertEqual(f.bootstrap_page(ticket), (("k", b"v"),))
        self.assertEqual(f.finish_bootstrap(ticket), 1)
        self.assertEqual([e["seq"] for e in f.read("fresh")], [2])
        self.assertEqual(f.register("fresh"), 1)  # now a normal consumer, ack kept

    def test_two_names_aborting_earlier_cut_keeps_later_protection(self):
        f = self.feed
        self.assertEqual(f.put("x", b"1"), 1)
        early, cut_early = f.start_bootstrap("one")
        self.assertEqual(f.put("y", b"2"), 2)
        late, cut_late = f.start_bootstrap("two")
        self.assertEqual((cut_early, cut_late), (1, 2))
        self.assertEqual(f.put("z", b"3"), 3)
        # Abort the load protecting the earlier cut; the later cut remains.
        f.abort_bootstrap(early)
        self.assertEqual(f.prune(), 2)  # reclaims seq 1..2, keeps seq 3
        with self.assertRaises(KeyError): f.finish_bootstrap(early)
        self.assertEqual(f.bootstrap_page(late), (("x", b"1"), ("y", b"2")))
        self.assertEqual(f.finish_bootstrap(late), 2)
        self.assertEqual([e["seq"] for e in f.read("two")], [3])

    def test_start_limits_validation_and_opaque_tickets(self):
        f = self.feed
        with self.assertRaises(ValueError): f.start_bootstrap("")
        with self.assertRaises(ValueError): f.start_bootstrap(None)
        with self.assertRaises(ValueError): f.start_bootstrap(5)
        ticket, _ = f.start_bootstrap("n1")
        with self.assertRaises(ValueError): f.start_bootstrap("n1")
        tickets = [ticket]
        for name in ("n2", "n3", "n4"):
            tickets.append(f.start_bootstrap(name)[0])
        self.assertEqual(len(set(tickets)), 4)
        with self.assertRaises(ValueError): f.start_bootstrap("n5")  # no free slot
        # A rejected duplicate/overflow start did not consume progress.
        self.assertEqual(f.bootstrap_page(ticket), ())
        # Ended tickets are not reusable.
        f.abort_bootstrap(ticket)
        replacement, _ = f.start_bootstrap("n5")
        self.assertNotIn(replacement, tickets)
        with self.assertRaises(KeyError): f.bootstrap_page(ticket)
        with self.assertRaises(KeyError): f.bootstrap_page("no-such-ticket")
        for bad in (0, 257, -1, True, False, 1.0, "3", None):
            with self.assertRaises(ValueError): f.bootstrap_page(replacement, limit=bad)
        with self.assertRaises(ValueError): f.bootstrap_page(replacement, after=123)
        with self.assertRaises(ValueError): f.bootstrap_page(replacement, after="\ud800")
        self.assertEqual(f.bootstrap_page(replacement, after="", limit=256), ())

    def test_register_during_bootstrap_does_not_reset_or_cancel(self):
        f = self.feed
        f.put("k", b"1"); f.register("existing"); f.put("k", b"2")
        f.acknowledge("existing", 2)
        ticket, cut = f.start_bootstrap("existing")
        self.assertEqual(cut, 2)
        self.assertEqual(f.register("existing"), 2)  # unchanged, load still active
        self.assertEqual(f.read("existing"), ())
        with self.assertRaises(ValueError): f.acknowledge("existing", 3)
        self.assertEqual(f.finish_bootstrap(ticket), 2)
        self.assertEqual(f.read("existing"), ())

        pending, _ = f.start_bootstrap("brandnew")
        with self.assertRaises(ValueError): f.register("brandnew")
        with self.assertRaises(KeyError): f.read("brandnew")
        with self.assertRaises(ValueError): f.acknowledge("brandnew", 2)
        f.abort_bootstrap(pending)
        with self.assertRaises(KeyError): f.read("brandnew")
        self.assertEqual(f.register("brandnew"), 2)

    def test_existing_database_upgrades_in_place(self):
        # Simulate a database created before bootstrapping existed.
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "legacy.db"
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("""
                CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB NOT NULL);
                CREATE TABLE changes (seq INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL, operation TEXT NOT NULL CHECK(operation IN ('put','delete')), old_value BLOB, new_value BLOB);
                CREATE TABLE consumers (name TEXT PRIMARY KEY, ack INTEGER NOT NULL);
                INSERT INTO kv VALUES('legacy', x'0102');
                INSERT INTO changes(key,operation,old_value,new_value) VALUES('legacy','put',NULL,x'0102');
            """)
        feed = ChangeFeed(path)  # opens the existing file, adds bootstrap tables
        ticket, cut = feed.start_bootstrap("rebuilt")
        self.assertEqual(cut, 1)
        self.assertEqual(feed.bootstrap_page(ticket), (("legacy", b"\x01\x02"),))
        self.assertEqual(feed.finish_bootstrap(ticket), 1)
        self.assertEqual(feed.put("legacy", b"\x03"), 2)
        self.assertEqual([e["seq"] for e in feed.read("rebuilt")], [2])
