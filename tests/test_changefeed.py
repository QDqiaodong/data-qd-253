import unittest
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
