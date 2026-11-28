"""SQLite key/value commits with durable ordered change delivery and acknowledgements."""
import sqlite3
from contextlib import closing


class ChangeFeed:
    def __init__(self, path):
        self.path = str(path)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS changes (seq INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL, operation TEXT NOT NULL CHECK(operation IN ('put','delete')), old_value BLOB, new_value BLOB);
                CREATE TABLE IF NOT EXISTS consumers (name TEXT PRIMARY KEY, ack INTEGER NOT NULL);
            """)

    def _db(self): return sqlite3.connect(self.path)

    def put(self, key, value):
        if not isinstance(key, str) or not key or not isinstance(value, bytes): raise ValueError("expected nonempty key and bytes")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone(); old = None if row is None else row[0]
            if old == value: return None
            db.execute("INSERT INTO kv VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key,value))
            return db.execute("INSERT INTO changes(key,operation,old_value,new_value) VALUES(?,'put',?,?)", (key,old,value)).lastrowid

    def delete(self, key):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE"); row = db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
            if row is None: return None
            db.execute("DELETE FROM kv WHERE key=?", (key,))
            return db.execute("INSERT INTO changes(key,operation,old_value,new_value) VALUES(?,'delete',?,NULL)", (key,row[0])).lastrowid

    def get(self, key):
        with closing(self._db()) as db:
            row = db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone(); return None if row is None else row[0]

    def register(self, consumer):
        if not consumer: raise ValueError("consumer name must be nonempty")
        with closing(self._db()) as db, db:
            tip = db.execute("SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='changes'),0)").fetchone()[0]
            db.execute("INSERT OR IGNORE INTO consumers VALUES(?,?)", (consumer,tip))
            return db.execute("SELECT ack FROM consumers WHERE name=?", (consumer,)).fetchone()[0]

    def read(self, consumer, *, limit=100):
        if type(limit) is not int or limit < 1: raise ValueError("limit must be positive")
        with closing(self._db()) as db:
            row = db.execute("SELECT ack FROM consumers WHERE name=?", (consumer,)).fetchone()
            if row is None: raise KeyError(consumer)
            ack = row[0]; oldest = db.execute("SELECT MIN(seq) FROM changes").fetchone()[0]
            if oldest is not None and ack < oldest - 1:
                raise RuntimeError("change log retention invariant violated")
            return tuple({"seq":r[0],"key":r[1],"operation":r[2],"old":r[3],"new":r[4]} for r in db.execute("SELECT seq,key,operation,old_value,new_value FROM changes WHERE seq>? ORDER BY seq LIMIT ?",(ack,limit)))

    def acknowledge(self, consumer, seq):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE"); row = db.execute("SELECT ack FROM consumers WHERE name=?",(consumer,)).fetchone()
            tip = db.execute("SELECT COALESCE(MAX(seq),0) FROM changes").fetchone()[0]
            if row is None or type(seq) is not int or not row[0] <= seq <= tip: raise ValueError("unknown consumer or invalid acknowledgement")
            db.execute("UPDATE consumers SET ack=? WHERE name=?",(seq,consumer))

    def prune(self):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE"); row = db.execute("SELECT MIN(ack) FROM consumers").fetchone()[0]
            if row is None: return 0
            return db.execute("DELETE FROM changes WHERE seq<=?",(row,)).rowcount
