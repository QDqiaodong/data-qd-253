"""Bootstrap memory test: load a padded snapshot in a 96 MiB address-space process."""
import json
import os
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from changefeed import ChangeFeed

KEYS = 30_000
VALUE_SIZE = 4096


def _value(key):
    # Distinct, fixed-size payload with the key embedded at both ends.
    raw = ("v:" + key + ":").encode("utf-8")
    filler = b"x" * (VALUE_SIZE - len(raw) - 1)
    return raw + filler + b"\n"


def _seed(path):
    # Fixture generation is deliberately outside the 96 MiB limit and may write
    # in bulk; the limit applies only to the bootstrap API process below.
    ChangeFeed(path)  # create schema
    rows = [("k%05d" % i, _value("k%05d" % i)) for i in range(KEYS)]
    with closing(sqlite3.connect(str(path))) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.executemany("INSERT INTO kv VALUES(?,?)", rows)
        db.executemany(
            "INSERT INTO changes(key,operation,old_value,new_value) VALUES(?,'put',NULL,?)",
            [(k, v) for k, v in rows],
        )


_CHILD = r"""
import json, sys
sys.path.insert(0, sys.argv[2])
from changefeed import ChangeFeed

db, project = sys.argv[1], sys.argv[2]
feed = ChangeFeed(db)
ticket, cut = feed.start_bootstrap("wide")
head = feed.bootstrap_page(ticket, limit=10)
tail = feed.bootstrap_page(ticket, after="k29998", limit=10)
print(json.dumps({
    "cut": cut,
    "head_len": len(head),
    "head_first": [head[0][0], head[0][1].decode("utf-8")],
    "tail": [[k, v.decode("utf-8")] for k, v in tail],
}))
"""


@unittest.skipUnless(sys.platform.startswith("linux"), "RLIMIT_AS is Linux-specific")
class BootstrapMemoryTest(unittest.TestCase):
    def test_bootstrap_pages_under_96mib(self):
        import resource

        tmp = TemporaryDirectory(); self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "wide.db"
        _seed(path)

        limiter = lambda: resource.setrlimit(resource.RLIMIT_AS, (96 * 1024 * 1024,) * 2)
        proc = subprocess.run(
            [sys.executable, "-I", "-c", _CHILD, str(path), str(Path(__file__).resolve().parent.parent)],
            capture_output=True, text=True, preexec_fn=limiter, timeout=300,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout)
        self.assertEqual(out["cut"], KEYS)
        self.assertEqual(out["head_len"], 10)
        self.assertEqual(out["head_first"][0], "k00000")
        self.assertEqual(out["head_first"][1], _value("k00000").decode("utf-8"))
        self.assertEqual(out["tail"], [["k29999", _value("k29999").decode("utf-8")]])


if __name__ == "__main__":
    unittest.main()
