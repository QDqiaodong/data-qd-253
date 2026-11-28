"""Scoped subscription tests: namespaced delivery, per-event pruning, step budget."""
import json
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from changefeed import ChangeFeed

PROJECT_DIR = Path(__file__).resolve().parent.parent


class ScopedAcceptanceTest(unittest.TestCase):
    """The end-to-end scenario: mixed full/scoped consumers, bootstrap cut,
    per-event reclamation, reopen, and a trigger-rejected write."""

    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"; self.feed = ChangeFeed(self.path)

    def _seqs(self):
        with closing(sqlite3.connect(self.path)) as db:
            return [r[0] for r in db.execute("SELECT seq FROM changes ORDER BY seq")]

    def test_scoped_delivery_prune_reopen_and_trigger(self):
        f = self.feed
        self.assertEqual(f.register("audit"), 0)
        self.assertEqual(f.register_scoped("routes", ["red", "blue"]), 0)
        self.assertEqual(f.put("red/a", b"A"), 1)
        self.assertEqual(f.put("green/b", b"G"), 2)
        self.assertEqual(f.put("blue/c", b"C"), 3)
        ticket, cut = f.start_bootstrap("loader")
        self.assertEqual(cut, 3)
        self.assertEqual(f.put("green/b", b"H"), 4)
        # The second red-only replica joins after commit 4, before commit 5.
        self.assertEqual(f.register_scoped("red-copy", ["red"]), 4)
        self.assertEqual(f.delete("red/a"), 5)
        self.assertEqual(f.put("purple/d", b"P"), 6)

        # Full audit sees everything and acknowledges through 6.
        self.assertEqual([e["seq"] for e in f.read("audit")], [1, 2, 3, 4, 5, 6])
        f.acknowledge("audit", 6)

        # The first scoped subscription gets only its namespaces, in seq order.
        got = f.read("routes", limit=2)
        self.assertEqual([e["seq"] for e in got], [1, 3])
        self.assertEqual((got[0]["key"], got[0]["operation"], got[0]["new"]), ("red/a", "put", b"A"))
        self.assertEqual((got[1]["key"], got[1]["operation"]), ("blue/c", "put"))
        self.assertEqual(set(got[0]), {"seq", "key", "operation", "old", "new"})
        # Seq 2 still exists but belongs to another namespace: acknowledging it
        # is rejected and progress is unchanged.
        with self.assertRaises(ValueError): f.acknowledge("routes", 2)
        self.assertEqual([e["seq"] for e in f.read("routes", limit=2)], [1, 3])

        # First prune: the bootstrap cut holds 4..6, scopes hold 1 and 3.
        self.assertEqual(f.prune(), 1)
        self.assertEqual(self._seqs(), [1, 3, 4, 5, 6])

        # Once the load is cancelled, 4 and 6 lose their last obligation.
        f.abort_bootstrap(ticket)
        self.assertEqual(f.prune(), 2)
        self.assertEqual(self._seqs(), [1, 3, 5])

        # A subscription registered now starts at the watermark, not at the
        # oldest surviving row, and has nothing to read.
        self.assertEqual(f.register_scoped("late", ["red"]), 6)
        self.assertEqual(f.read("late"), ())

        # Reopen: scopes, cursors and the pruned gaps all persist.
        f = ChangeFeed(self.path)
        f.acknowledge("routes", 3)
        got = f.read("routes")
        self.assertEqual([e["seq"] for e in got], [5])
        self.assertEqual((got[0]["operation"], got[0]["old"]), ("delete", b"A"))
        f.acknowledge("routes", 5)
        # 1 and 3 are reclaimable; 5 is still owed to the second red replica.
        self.assertEqual(f.prune(), 2)
        self.assertEqual(self._seqs(), [5])
        with self.assertRaises(ValueError): f.acknowledge("red-copy", 6)  # pruned and unmatched
        f.acknowledge("red-copy", 5)
        self.assertEqual(f.prune(), 1)
        self.assertEqual(self._seqs(), [])

        # A trigger rejecting a matching log insert reports the write error;
        # neither the KV row nor any delivery state may take effect partially.
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""
                CREATE TRIGGER reject_red BEFORE INSERT ON changes
                WHEN NEW.key GLOB 'red/*'
                BEGIN SELECT RAISE(ABORT, 'red change rejected'); END
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            f.put("red/x", b"X")
        self.assertIsNone(f.get("red/x"))
        self.assertEqual(f.read("audit"), ())
        self.assertEqual(f.read("routes"), ())
        self.assertEqual(f.read("red-copy"), ())

        # After the trigger is gone a non-matching commit flows to the full
        # audit only; scoped subscriptions stay empty.
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DROP TRIGGER reject_red")
        self.assertEqual(f.put("other/z", b"Z"), 7)
        self.assertEqual([e["seq"] for e in f.read("audit")], [7])
        self.assertEqual(f.read("routes"), ())
        self.assertEqual(f.read("red-copy"), ())
        self.assertEqual(self._seqs(), [7])


class ScopedRegistrationTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"; self.feed = ChangeFeed(self.path)

    def test_invalid_arguments_rejected_without_progress(self):
        f = self.feed
        for name in ("", None, 5, "\ud800"):
            with self.assertRaises(ValueError): f.register_scoped(name, ["red"])
        bad_scopes = (
            None, "red", 5, {"red"}, [], (), ["red"] * 9,
            ["red", "red"], ("red", "red"), [""], ["a/b"], ["/"],
            [None], [5], ["\ud800"], ["red", 5],
        )
        for scopes in bad_scopes:
            with self.assertRaises(ValueError): f.register_scoped("c", scopes)
        with self.assertRaises(KeyError): f.read("c")
        self.assertEqual(f.prune(), 0)  # no consumer was ever registered

    def test_reregister_same_scopes_returns_existing_position(self):
        f = self.feed
        f.put("red/a", b"1")
        self.assertEqual(f.register_scoped("s", ["red", "blue"]), 1)
        # Order and sequence type are insignificant; the ack is kept.
        self.assertEqual(f.register_scoped("s", ("blue", "red")), 1)
        f.put("red/b", b"2"); f.acknowledge("s", 2)
        self.assertEqual(f.register_scoped("s", ["red", "blue"]), 2)
        with self.assertRaises(ValueError): f.register_scoped("s", ["red"])
        with self.assertRaises(ValueError): f.register_scoped("s", ["red", "green"])
        self.assertEqual(f.read("s"), ())

    def test_full_scoped_and_bootstrap_names_collide(self):
        f = self.feed
        f.register("full")
        with self.assertRaises(ValueError): f.register_scoped("full", ["red"])
        f.register_scoped("scoped", ["red"])
        with self.assertRaises(ValueError): f.register("scoped")
        with self.assertRaises(ValueError): f.start_bootstrap("scoped")
        ticket, _ = f.start_bootstrap("loading")
        with self.assertRaises(ValueError): f.register_scoped("loading", ["red"])
        f.abort_bootstrap(ticket)
        self.assertEqual(f.register_scoped("loading", ["red"]), 0)

    def test_registration_starts_at_watermark_despite_pruning(self):
        f = self.feed
        f.register("full")
        f.put("red/a", b"1"); f.put("green/b", b"2")
        f.acknowledge("full", 2)
        self.assertEqual(f.prune(), 2)  # whole log reclaimed
        self.assertEqual(f.register_scoped("s", ["red"]), 2)
        self.assertEqual(f.read("s"), ())
        f.put("red/c", b"3")
        self.assertEqual([e["seq"] for e in f.read("s")], [3])


class ScopedDeliveryTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"; self.feed = ChangeFeed(self.path)

    def test_namespace_assignment_rules(self):
        f = self.feed
        f.register("full"); f.register_scoped("s", ["red"])
        f.put("red", b"0")       # no slash: full only
        f.put("/a", b"0")        # empty left side: full only
        f.put("red/", b"0")      # empty right side: full only
        f.put("red/a/b", b"1")   # namespace "red"
        f.put("redx/a", b"0")    # namespace "redx" is not "red"
        f.put("red/b", b"2")
        self.assertEqual([(e["seq"], e["key"]) for e in f.read("s")], [(4, "red/a/b"), (6, "red/b")])
        self.assertEqual([e["seq"] for e in f.read("full")], [1, 2, 3, 4, 5, 6])

    def test_unicode_namespace_matches_exactly(self):
        f = self.feed
        f.register_scoped("s", ["blü"])
        f.put("blü/x", b"1")
        f.put("blu/x", b"2")
        self.assertEqual([e["key"] for e in f.read("s")], ["blü/x"])

    def test_updates_and_deletes_follow_same_key_rule(self):
        f = self.feed
        f.register_scoped("s", ["red"])
        f.put("red/a", b"1"); f.put("red/a", b"2"); f.delete("red/a")
        f.put("green/a", b"1"); f.delete("green/a")
        got = f.read("s")
        self.assertEqual([e["seq"] for e in got], [1, 2, 3])
        self.assertEqual((got[1]["old"], got[1]["new"]), (b"1", b"2"))
        self.assertEqual((got[2]["operation"], got[2]["old"], got[2]["new"]), ("delete", b"2", None))

    def test_limit_counts_matching_events_only(self):
        f = self.feed
        f.register_scoped("s", ["red"])
        for i in range(5): f.put("green/g%d" % i, b"g")
        f.put("red/a", b"1")
        for i in range(5): f.put("green/h%d" % i, b"g")
        f.put("red/b", b"2"); f.put("red/c", b"3")
        self.assertEqual([e["seq"] for e in f.read("s", limit=2)], [6, 12])
        self.assertEqual([e["seq"] for e in f.read("s", limit=100)], [6, 12, 13])

    def test_scoped_ack_rules(self):
        f = self.feed
        f.put("green/x", b"g")                      # seq 1, before registration
        self.assertEqual(f.register_scoped("s", ["red"]), 1)
        f.acknowledge("s", 1)                       # re-ack current: ok, no match needed
        f.put("red/a", b"1")                        # 2
        f.put("green/b", b"g")                      # 3
        f.put("red/c", b"2")                        # 4
        for bad in (True, False, 1.5, "4", None):
            with self.assertRaises(ValueError): f.acknowledge("s", bad)
        with self.assertRaises(ValueError): f.acknowledge("s", 3)    # other namespace
        with self.assertRaises(ValueError): f.acknowledge("s", 99)   # future
        with self.assertRaises(ValueError): f.acknowledge("s", 0)    # backwards
        # Failed acknowledgements never move the read position.
        self.assertEqual([e["seq"] for e in f.read("s")], [2, 4])
        f.acknowledge("s", 4)                       # lands on a match, skips 3
        self.assertEqual(f.read("s"), ())
        with self.assertRaises(ValueError): f.acknowledge("s", 2)    # backwards
        f.acknowledge("s", 4)                       # re-ack current still ok
        with self.assertRaises(KeyError): f.read("nope")
        with self.assertRaises(ValueError): f.acknowledge("nope", 1)

    def test_reack_current_position_after_it_was_pruned(self):
        f = self.feed
        f.register("full"); f.register_scoped("s", ["red"])
        f.put("red/a", b"1")
        f.acknowledge("s", 1); f.acknowledge("full", 1)
        self.assertEqual(f.prune(), 1)              # the matching row is gone
        f.acknowledge("s", 1)                       # re-ack still succeeds
        self.assertEqual(f.read("s"), ())

    def test_prune_with_only_scoped_consumers(self):
        f = self.feed
        f.register_scoped("s", ["red"])
        f.put("red/a", b"1"); f.put("green/b", b"g"); f.put("red/c", b"3")
        f.acknowledge("s", 3)
        self.assertEqual(f.prune(), 3)              # nothing is owed to anyone
        f.put("red/d", b"4"); f.put("green/e", b"g")
        self.assertEqual(f.prune(), 1)              # only the unmatched row goes
        self.assertEqual([e["seq"] for e in f.read("s")], [4])

    def test_prune_without_any_consumers_returns_zero(self):
        self.feed.put("a", b"1")
        self.assertEqual(self.feed.prune(), 0)

    def test_interleaved_connections_share_progress_and_retention(self):
        a = self.feed; b = ChangeFeed(self.path)
        a.register_scoped("s1", ["red"])
        b.put("red/x", b"1")                        # seq 1
        a.put("green/y", b"2")                      # seq 2
        b.put("red/z", b"3")                        # seq 3
        self.assertEqual([e["seq"] for e in b.read("s1")], [1, 3])
        a.acknowledge("s1", 3)
        self.assertEqual(b.prune(), 3)              # seen through the other handle
        self.assertEqual(b.read("s1"), ())

    def test_legacy_database_opens_in_place(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "legacy.db"
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("""
                CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB NOT NULL);
                CREATE TABLE changes (seq INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL, operation TEXT NOT NULL CHECK(operation IN ('put','delete')), old_value BLOB, new_value BLOB);
                CREATE TABLE consumers (name TEXT PRIMARY KEY, ack INTEGER NOT NULL);
                INSERT INTO kv VALUES('red/old', x'AA');
                INSERT INTO changes(key,operation,old_value,new_value) VALUES('red/old','put',NULL,x'AA');
                INSERT INTO consumers VALUES('full', 1);
            """)
        feed = ChangeFeed(path)  # upgrades the schema in place
        self.assertEqual(feed.register_scoped("scoped", ["red"]), 1)
        self.assertEqual(feed.read("scoped"), ())   # pre-upgrade rows are not owed
        feed.put("red/new", b"N")
        self.assertEqual([e["key"] for e in feed.read("scoped")], ["red/new"])
        self.assertEqual(feed.get("red/old"), b"\xaa")
        self.assertEqual([e["seq"] for e in feed.read("full")], [2])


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
feed = ChangeFeed(sys.argv[1])          # opening the library counts
events = feed.read("watcher", limit=2)  # ...and so does this one read
print(json.dumps({
    "steps": sum(slot[0] for slot in steps),
    "events": [[e["seq"], e["key"], e["operation"],
                None if e["new"] is None else e["new"].decode("utf-8")] for e in events],
}))
"""


class ScopedReadStepBudgetTest(unittest.TestCase):
    BULK = 8192

    def test_indexed_scoped_read_stays_within_step_budget(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "state.db"
        # Fixture generation is not part of the step budget.
        feed = ChangeFeed(path)
        feed.register("keeper")  # full consumer that never acknowledges
        self.assertEqual(feed.register_scoped("watcher", ["red", "blue"]), 0)
        self.assertEqual(feed.put("red/one", b"R1"), 1)
        with closing(sqlite3.connect(str(path))) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.executemany(
                "INSERT INTO changes(key,operation,old_value,new_value,ns) VALUES(?,'put',NULL,?,'bulk')",
                [("bulk/k%05d" % i, b"x") for i in range(self.BULK)],
            )
        self.assertEqual(feed.put("blue/two", b"B2"), self.BULK + 2)
        self.assertEqual(feed.prune(), 0)  # the unacknowledged keeper holds all rows

        proc = subprocess.run(
            [sys.executable, "-I", "-c", _CHILD, str(path), str(PROJECT_DIR)],
            capture_output=True, text=True, timeout=300,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout)
        self.assertLessEqual(out["steps"], 4096)
        self.assertEqual(
            out["events"],
            [[1, "red/one", "put", "R1"], [self.BULK + 2, "blue/two", "put", "B2"]],
        )

        # The retained unrelated events are still readable by the full consumer.
        seqs = [e["seq"] for e in feed.read("keeper", limit=self.BULK + 10)]
        self.assertEqual(len(seqs), self.BULK + 2)
        self.assertEqual(seqs[:3], [1, 2, 3])
        self.assertEqual(seqs[-1], self.BULK + 2)


if __name__ == "__main__":
    unittest.main()
