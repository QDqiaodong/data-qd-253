"""Observation ticket and conditional batch commit tests."""
import sqlite3
import threading
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from changefeed import ChangeFeed, ObservationConflict


def _seqs(path):
    with closing(sqlite3.connect(str(path))) as db:
        return [r[0] for r in db.execute("SELECT seq FROM changes ORDER BY seq")]


class ObservationAcceptanceTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"
        self.feed = ChangeFeed(self.path)

    def test_conflict_survives_value_restore_prune_and_reopen(self):
        f = self.feed
        f.register("audit")
        self.assertEqual(f.put("route/a", b"A"), 1)
        t_route, cut, rows = f.observe_ranges([("route/", "route0")])
        self.assertEqual(cut, 1)
        self.assertEqual(rows, (("route/a", b"A"),))
        t_other, cut_other, other_rows = f.observe_ranges([("other/", "other0")])
        self.assertEqual((cut_other, other_rows), (1, ()))

        # Another connection deletes the key and recreates it with the same value.
        other = ChangeFeed(self.path)
        self.assertEqual(other.delete("route/a"), 2)
        self.assertEqual(other.put("route/a", b"A"), 3)

        self.assertEqual([e["seq"] for e in f.read("audit")], [1, 2, 3])
        f.acknowledge("audit", 3)
        self.assertEqual(f.prune(), 3)
        self.assertEqual(_seqs(self.path), [])  # log fully reclaimed

        reopened = ChangeFeed(self.path)
        # Even a no-op request must be refused: the conflict outlives the log.
        with self.assertRaises(ObservationConflict):
            reopened.commit_batch(t_route, [("put", "route/a", b"A")])
        # The conflicted ticket is not ended by the failed commit.
        with self.assertRaises(ObservationConflict):
            reopened.commit_batch(t_route, [("delete", "route/missing")])
        # The untouched range's ticket still works and mints seqs past the mark.
        self.assertEqual(reopened.commit_batch(t_other, [("put", "other/x", b"X")]), (4,))
        with self.assertRaises(KeyError):
            reopened.discard_observation(t_other)  # success ended it
        # Re-observing after a conflict is the documented recovery path.
        fresh, fresh_cut, fresh_rows = reopened.observe_ranges([("route/", "route0")])
        self.assertEqual(fresh_cut, 4)
        self.assertEqual(fresh_rows, (("route/a", b"A"),))
        self.assertEqual(reopened.commit_batch(fresh, [("put", "route/b", b"B")]), (5,))
        self.assertEqual(reopened.get("route/b"), b"B")

    def test_window_is_512_commits_and_pruning_does_not_extend_it(self):
        f = self.feed
        audit = f.register("audit")
        ticket, cut, _ = f.observe_ranges([("z/", "z0")])
        self.assertEqual(cut, 0)
        for i in range(512):
            f.put("noise/%03d" % i, b"n")
        # Difference exactly 512: the ticket is still alive.
        self.assertEqual(f.commit_batch(ticket, [("delete", "z/none")]), ())
        with self.assertRaises(KeyError):
            f.discard_observation(ticket)  # the no-op batch ended it

        # Prune in the middle of the window changes row counts, not the mark.
        ticket2, cut2, _ = f.observe_ranges([("z/", "z0")])
        self.assertEqual(cut2, 512)
        for i in range(256):
            f.put("noise2/%03d" % i, b"n")
        f.acknowledge("audit", f.read("audit")[-1]["seq"])
        self.assertGreater(f.prune(), 0)
        self.assertGreater(_seqs(self.path)[0], 1)  # a prefix of rows is gone
        for i in range(256, 513):
            f.put("noise3/%03d" % i, b"n")
        # Difference is now 513 even though most rows were reclaimed.
        with self.assertRaises(KeyError):
            f.commit_batch(ticket2, [("delete", "z/none")])
        with self.assertRaises(KeyError):
            f.discard_observation(ticket2)

    def test_two_overlapping_tickets_only_one_batch_wins(self):
        f1 = self.feed
        f2 = ChangeFeed(self.path)
        t1, cut1, _ = f1.observe_ranges([("r/", "r0")])
        t2, cut2, _ = f2.observe_ranges([("r/", "r0")])  # same cut, overlapping
        self.assertEqual(cut1, cut2)
        outcomes = []

        def run(feed, ticket, key):
            try:
                outcomes.append(("ok", feed.commit_batch(ticket, [("put", key, b"v")])))
            except ObservationConflict as exc:
                outcomes.append(("conflict", exc))

        th1 = threading.Thread(target=run, args=(f1, t1, "r/a"))
        th2 = threading.Thread(target=run, args=(f2, t2, "r/b"))
        th1.start(); th2.start(); th1.join(); th2.join()
        self.assertEqual(sorted(tag for tag, _ in outcomes), ["conflict", "ok"])
        # The winning ticket ended; the loser stays open and can re-observe.
        tickets = {t1, t2}
        ended = {t for t in tickets if self._is_gone(t)}
        self.assertEqual(len(ended), 1)
        loser = (tickets - ended).pop()
        with self.assertRaises(ObservationConflict):
            f1.commit_batch(loser, [("put", "r/c", b"v")])
        self.assertIsNone(f1.discard_observation(loser))
        # Exactly one of the concurrently attempted writes landed.
        present = [key for key in ("r/a", "r/b") if f1.get(key) is not None]
        self.assertEqual(present, [present[0]])
        self.assertEqual(len(present), 1)

    def _is_gone(self, ticket):
        with closing(sqlite3.connect(str(self.path))) as db:
            return db.execute("SELECT 1 FROM observations WHERE ticket=?", (ticket,)).fetchone() is None


class ObservationValidationTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"
        self.feed = ChangeFeed(self.path)

    def test_range_validation_and_snapshot_semantics(self):
        f = self.feed
        for bad in (None, "x", 5, [], (), [("a",)] * 9, [("a", "a")],
                    [("b", "a")], [("", "a")], [("a", "")],
                    [("a", None)], [(5, "b")], [("a\ud800", "b")],
                    [("a", "c"), ("b", "d")],  # overlap
                    [("b", "d"), ("a", "c")],
                    [("a", "c"), ("a", "c")]):
            with self.assertRaises(ValueError):
                f.observe_ranges(bad)
        for i in range(200):
            f.put("k/%03d" % i, b"x")
        # Adjacent ranges are legal and input order is irrelevant.
        ticket, cut, rows = f.observe_ranges((("k/2", "k/3"), ("k/", "k/2")))
        self.assertEqual(cut, 200)
        self.assertEqual(len(rows), 200)
        self.assertEqual([k for k, _ in rows], sorted(k for k, _ in rows))
        f.discard_observation(ticket)

    def test_snapshot_cap_is_total_across_ranges_and_failures_leave_no_ticket(self):
        f = self.feed
        for i in range(300):
            f.put("k/%03d" % i, b"x")
        with self.assertRaises(ValueError):
            f.observe_ranges([("k/", "l")])
        # The rejected observation consumed no ticket slot.
        for i in range(16):
            ticket, _, _ = f.observe_ranges([("u%02d/" % i, "u%02d0" % i)])
            f.discard_observation(ticket)
        # A cap-sized snapshot is accepted.
        ticket, _, rows = f.observe_ranges([("k/", "k/099"), ("k/099", "k/256")])
        self.assertEqual(len(rows), 256)
        f.discard_observation(ticket)

    def test_endpoint_byte_limit(self):
        f = self.feed
        long_endpoint = "a" * 257
        with self.assertRaises(ValueError):
            f.observe_ranges([("a", long_endpoint)])
        ok = "a" * 256
        ticket, _, _ = f.observe_ranges([("a", ok)])
        f.discard_observation(ticket)

    def test_rows_use_unicode_codepoint_order_and_half_open_bounds(self):
        f = self.feed
        f.put("a", b"1"); f.put("ä", b"2"); f.put("b", b"3")
        ticket, _, rows = f.observe_ranges([("a", "￿")])
        keys = [key for key, _ in rows]
        self.assertEqual(keys, sorted(keys))
        self.assertEqual(keys, ["a", "b", "ä"])  # code points, not UTF-8 bytes
        f.discard_observation(ticket)
        # Half-open bounds: lower included, upper excluded.
        ticket, _, rows = f.observe_ranges([("a", "b")])
        self.assertEqual([key for key, _ in rows], ["a"])
        f.discard_observation(ticket)

    def test_ticket_cap_includes_conflicted_and_frees_on_end(self):
        f = self.feed
        tickets = [f.observe_ranges([("n%02d/" % i, "n%02d0" % i)])[0] for i in range(16)]
        with self.assertRaises(ValueError):
            f.observe_ranges([("overflow/", "overflow0")])
        # A conflicted ticket still occupies its slot.
        f.put("n00/x", b"1")
        with self.assertRaises(ObservationConflict):
            f.commit_batch(tickets[0], [("put", "n00/y", b"2")])
        with self.assertRaises(ValueError):
            f.observe_ranges([("overflow/", "overflow0")])
        f.discard_observation(tickets[0])
        new_ticket, _, _ = f.observe_ranges([("overflow/", "overflow0")])
        f.discard_observation(new_ticket)
        for ticket in tickets[1:]:
            f.discard_observation(ticket)

    def test_commit_batch_format_validation_comes_first(self):
        f = self.feed
        ticket, _, _ = f.observe_ranges([("r/", "r0")])
        long_key = "r/" + "a" * 255  # 257 UTF-8 bytes
        bad_batches = (
            None, [], (), [("put", "r/a")], [("delete", "r/a", b"x")],
            [("frobnicate", "r/a")], [("put", "r/a", "x")],
            [("put", "r/a", b"x" * 4097)], [("put", "", b"x")],
            [("put", long_key, b"x")], [("put", "r/a", b"1"), ("put", "r/a", b"2")],
            [("put", "r/a", b"1")] * 65,
        )
        for bad in bad_batches:
            with self.assertRaises(ValueError):
                f.commit_batch(ticket, bad)
        # Format errors are checked before even looking up the ticket: an
        # unknown ticket still surfaces ValueError for a malformed batch, and
        # KeyError once the format is valid.
        with self.assertRaises(ValueError):
            f.commit_batch("no-such-ticket", [("frobnicate", "r/a")])
        with self.assertRaises(KeyError):
            f.commit_batch("no-such-ticket", [("put", "r/a", b"1")])
        # The rejected calls never ended the real ticket.
        self.assertEqual(f.commit_batch(ticket, [("delete", "r/ghost")]), ())

    def test_coverage_checked_before_conflict(self):
        f = self.feed
        ticket, _, _ = f.observe_ranges([("r/", "r0")])
        f.put("r/a", b"1")  # conflicts the ticket
        with self.assertRaises(ValueError):
            f.commit_batch(ticket, [("put", "elsewhere/x", b"1")])
        with self.assertRaises(ObservationConflict):
            f.commit_batch(ticket, [("put", "r/b", b"1")])
        f.discard_observation(ticket)

    def test_conflict_rules(self):
        f = self.feed
        ticket, _, _ = f.observe_ranges([("r/", "r0")])
        f.put("r/a", b"1"); f.put("r/a", b"1")  # second is a no-op
        f.delete("r/missing")                    # delete of absent key
        f.put("other/x", b"9")                  # outside the range
        # Restore the originally observed key to its original state: still dirty.
        f.delete("r/a")
        with self.assertRaises(ObservationConflict):
            f.commit_batch(ticket, [("put", "r/b", b"2")])
        f.discard_observation(ticket)

        # A fresh ticket: out-of-range writes, no-op puts and absent deletes
        # leave it clean. The in-range key is seeded before the observation.
        f.put("q/a", b"v")
        ticket2, _, _ = f.observe_ranges([("q/", "q0")])
        f.put("other/y", b"9"); f.put("q/a", b"v")
        f.delete("r/nope")
        self.assertEqual(f.commit_batch(ticket2, [("put", "q/b", b"3")]), (6,))

    def test_batch_applies_in_order_and_reports_only_real_seqs(self):
        f = self.feed
        f.put("r/a", b"old")  # seq 1
        f.put("r/b", b"keep")  # seq 2, used as the no-op target below
        ticket, _, _ = f.observe_ranges([("r/", "r0")])
        result = f.commit_batch(ticket, [
            ("put", "r/b", b"keep"),      # no-op
            ("delete", "r/absent"),       # no-op
            ("delete", "r/a"),            # seq 3
            ("put", "r/c", b"C"),         # seq 4
        ])
        self.assertEqual(result, (3, 4))
        self.assertIsNone(f.get("r/a"))
        self.assertEqual((f.get("r/b"), f.get("r/c")), (b"keep", b"C"))
        # No-op-only batches end the ticket without consuming a sequence: the
        # put repeats a value that already exists in the observed range.
        f.put("s/existing", b"v")  # seq 5
        ticket2, cut2, _ = f.observe_ranges([("s/", "t/")])
        self.assertEqual(cut2, 5)
        self.assertEqual(
            f.commit_batch(ticket2, [("put", "s/existing", b"v"), ("delete", "s/ghost")]),
            ())
        self.assertEqual(f.put("s/y", b"w"), 6)  # watermark did not advance

    def test_ticket_works_from_another_connection(self):
        f = self.feed
        ticket, cut, _ = f.observe_ranges([("r/", "r0")])
        reopened = ChangeFeed(self.path)
        self.assertEqual(reopened.commit_batch(ticket, [("put", "r/a", b"1")]), (1,))
        with self.assertRaises(KeyError):
            reopened.discard_observation(ticket)

    def test_tickets_are_unique_nonempty_strings(self):
        f = self.feed
        seen = set()
        for i in range(16):
            ticket, _, _ = f.observe_ranges([("u%02d/" % i, "u%02d0" % i)])
            self.assertIsInstance(ticket, str)
            self.assertTrue(ticket)
            self.assertNotIn(ticket, seen)
            seen.add(ticket)
        for ticket in seen:
            f.discard_observation(ticket)

    def test_expired_conflicted_ticket_raises_keyerror_and_releases_slot(self):
        f = self.feed
        ticket, _, _ = f.observe_ranges([("r/", "s/")])
        f.put("r/a", b"1")  # conflict the ticket first
        for i in range(513):
            f.put("noise/%03d" % i, b"n")
        # Expiry wins over the conflict: the ticket is simply unknown.
        with self.assertRaises(KeyError):
            f.commit_batch(ticket, [("delete", "r/gone")])
        with self.assertRaises(KeyError):
            f.discard_observation(ticket)
        # Its slot and range rows were reclaimed, so 16 fresh tickets fit.
        fresh = [f.observe_ranges([("v%02d/" % i, "v%02d0" % i)])[0] for i in range(16)]
        for t in fresh:
            f.discard_observation(t)
        with closing(sqlite3.connect(str(self.path))) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM observations").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM observation_ranges").fetchone()[0], 0)

    def test_rolled_back_write_creates_no_conflict(self):
        f = self.feed
        ticket, _, _ = f.observe_ranges([("r/", "s/")])
        with closing(sqlite3.connect(str(self.path))) as db, db:
            db.execute("""
                CREATE TRIGGER reject_r BEFORE INSERT ON changes
                WHEN NEW.key GLOB 'r/*'
                BEGIN SELECT RAISE(ABORT, 'rejected'); END
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            f.put("r/a", b"1")
        with closing(sqlite3.connect(str(self.path))) as db, db:
            db.execute("DROP TRIGGER reject_r")
        # The aborted write never marked the ticket; a no-op batch succeeds.
        self.assertEqual(f.commit_batch(ticket, [("delete", "r/gone")]), ())

    def test_legacy_database_upgrades_and_supports_observations(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "legacy.db"
        with closing(sqlite3.connect(str(path))) as db, db:
            db.executescript("""
                CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB NOT NULL);
                CREATE TABLE changes (seq INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL,
                    operation TEXT NOT NULL CHECK(operation IN ('put','delete')),
                    old_value BLOB, new_value BLOB);
                CREATE TABLE consumers (name TEXT PRIMARY KEY, ack INTEGER NOT NULL);
                INSERT INTO kv VALUES('a', x'01');
                INSERT INTO changes(key,operation,old_value,new_value) VALUES('a','put',NULL,x'01');
            """)
        feed = ChangeFeed(path)
        ticket, cut, rows = feed.observe_ranges([("a", "b")])
        self.assertEqual((cut, rows), (1, (("a", b"\x01"),)))
        self.assertEqual(feed.commit_batch(ticket, [("put", "a", b"\x02")]), (2,))
        self.assertEqual(feed.get("a"), b"\x02")
        # A consumer registered before any rows sees legacy NULL-tail rows as
        # single-event groups through the COALESCE grouping rule.
        tmp2 = TemporaryDirectory(); self.addCleanup(tmp2.cleanup)
        path2 = Path(tmp2.name) / "legacy2.db"
        with closing(sqlite3.connect(str(path2))) as db, db:
            db.executescript("""
                CREATE TABLE kv (key TEXT PRIMARY KEY, value BLOB NOT NULL);
                CREATE TABLE changes (seq INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL,
                    operation TEXT NOT NULL CHECK(operation IN ('put','delete')),
                    old_value BLOB, new_value BLOB);
            """)
        feed2 = ChangeFeed(path2)
        feed2.register_commits("idx")  # starts at 0, before the legacy row
        with closing(sqlite3.connect(str(path2))) as db, db:
            db.execute("INSERT INTO changes(key,operation,old_value,new_value) VALUES('a','put',NULL,x'01')")
            db.execute("INSERT INTO kv VALUES('a',x'01')")
        groups = feed2.read_commits("idx")
        self.assertEqual([(tail, [e["seq"] for e in events]) for tail, events in groups],
                         [(1, [1])])


class BatchRollbackTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"
        self.feed = ChangeFeed(self.path)

    def test_trigger_failure_rolls_back_everything_but_keeps_tickets(self):
        f = self.feed
        f.register("audit")
        self.assertEqual(f.register_commits("index"), 0)
        self.assertEqual(f.put("left/route", b"A"), 1)
        ticket, _, _ = f.observe_ranges([("left/", "left0"), ("right/", "right0")])
        witness, _, _ = f.observe_ranges([("left/", "left0")])

        with closing(sqlite3.connect(str(self.path))) as db, db:
            db.execute("""
                CREATE TRIGGER reject_right BEFORE INSERT ON changes
                WHEN NEW.key GLOB 'right/*'
                BEGIN SELECT RAISE(ABORT, 'right change rejected'); END
            """)
        with self.assertRaises(sqlite3.IntegrityError):
            f.commit_batch(ticket, [("delete", "left/route"), ("put", "right/route", b"A")])

        # No partial KV, event, watermark or conflict state survived: the only
        # readable events are the ones that existed before the failed batch.
        self.assertEqual(f.get("left/route"), b"A")
        self.assertIsNone(f.get("right/route"))
        self.assertEqual(_seqs(self.path), [1])
        self.assertEqual([e["seq"] for e in f.read("audit")], [1])
        self.assertEqual([tail for tail, _ in f.read_commits("index")], [1])
        # The other ticket's no-op commit still succeeds: the rolled-back batch
        # neither ended nor conflicted any observation.
        self.assertEqual(f.commit_batch(witness, [("put", "left/route", b"A")]), ())

        with closing(sqlite3.connect(str(self.path))) as db, db:
            db.execute("DROP TRIGGER reject_right")
        # The original ticket is still open and the retry lands as one group,
        # with sequences continuing right after the pre-failure watermark.
        self.assertEqual(
            f.commit_batch(ticket, [("delete", "left/route"), ("put", "right/route", b"A")]),
            (2, 3))
        self.assertIsNone(f.get("left/route"))
        self.assertEqual(f.get("right/route"), b"A")
        groups = f.read_commits("index")
        self.assertEqual([tail for tail, _ in groups], [1, 3])
        self.assertEqual([e["seq"] for e in groups[1][1]], [2, 3])
        self.assertEqual([e["seq"] for e in f.read("audit")], [1, 2, 3])


if __name__ == "__main__":
    unittest.main()
