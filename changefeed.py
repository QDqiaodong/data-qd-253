"""SQLite key/value commits with durable ordered change delivery and acknowledgements."""
import secrets
import sqlite3
from contextlib import closing


class ChangeFeed:
    _MAX_BOOTSTRAPS = 4

    def __init__(self, path):
        self.path = str(path)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS changes (seq INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL, operation TEXT NOT NULL CHECK(operation IN ('put','delete')), old_value BLOB, new_value BLOB);
                CREATE TABLE IF NOT EXISTS consumers (name TEXT PRIMARY KEY, ack INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS bootstraps (ticket TEXT PRIMARY KEY, consumer TEXT NOT NULL UNIQUE, cut INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS bootstrap_items (ticket TEXT NOT NULL, key TEXT NOT NULL, value BLOB NOT NULL, PRIMARY KEY (ticket, key)) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS meta (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
            """)

    def _db(self): return sqlite3.connect(self.path)

    @staticmethod
    def _watermark(db):
        # AUTOINCREMENT keeps sqlite_sequence after every row is pruned, so the
        # committed high-water mark never regresses even when ``changes`` is empty.
        return db.execute("SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='changes'),0)").fetchone()[0]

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
            db.execute("BEGIN IMMEDIATE")
            exists = db.execute("SELECT 1 FROM consumers WHERE name=?", (consumer,)).fetchone()
            loading = db.execute("SELECT 1 FROM bootstraps WHERE consumer=?", (consumer,)).fetchone()
            if loading is not None and exists is None:
                raise ValueError("consumer is being bootstrapped and cannot register yet")
            tip = self._watermark(db)
            db.execute("INSERT OR IGNORE INTO consumers VALUES(?,?)", (consumer,tip))
            return db.execute("SELECT ack FROM consumers WHERE name=?", (consumer,)).fetchone()[0]

    def read(self, consumer, *, limit=100):
        if type(limit) is not int or limit < 1: raise ValueError("limit must be positive")
        with closing(self._db()) as db:
            # One read transaction for the cursor and the bootstrap state so a
            # concurrent finish/abort cannot pair a stale ack with a new view.
            db.execute("BEGIN")
            row = db.execute("SELECT ack FROM consumers WHERE name=?", (consumer,)).fetchone()
            if row is None: raise KeyError(consumer)
            ack = row[0]
            bootstrap = db.execute("SELECT cut FROM bootstraps WHERE consumer=?", (consumer,)).fetchone()
            oldest = db.execute("SELECT MIN(seq) FROM changes").fetchone()[0]
            if oldest is not None and ack < oldest - 1:
                raise RuntimeError("change log retention invariant violated")
            columns = "SELECT seq,key,operation,old_value,new_value FROM changes WHERE seq>?"
            if bootstrap is None:
                rows = db.execute(columns + " ORDER BY seq LIMIT ?", (ack, limit))
            else:
                rows = db.execute(columns + " AND seq<=? ORDER BY seq LIMIT ?", (ack, bootstrap[0], limit))
            return tuple({"seq":r[0],"key":r[1],"operation":r[2],"old":r[3],"new":r[4]} for r in rows)

    def acknowledge(self, consumer, seq):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE"); row = db.execute("SELECT ack FROM consumers WHERE name=?",(consumer,)).fetchone()
            if row is None or type(seq) is not int: raise ValueError("unknown consumer or invalid acknowledgement")
            bootstrap = db.execute("SELECT cut FROM bootstraps WHERE consumer=?",(consumer,)).fetchone()
            if bootstrap is not None:
                # While a load is in flight the old cursor may only move within
                # the snapshot cut, even if later events already exist.
                upper = bootstrap[0]
            else:
                upper = db.execute("SELECT COALESCE(MAX(seq),0) FROM changes").fetchone()[0]
            if not row[0] <= seq <= upper: raise ValueError("unknown consumer or invalid acknowledgement")
            db.execute("UPDATE consumers SET ack=? WHERE name=?",(seq,consumer))

    def prune(self):
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            ack = db.execute("SELECT MIN(ack) FROM consumers").fetchone()[0]
            cut = db.execute("SELECT MIN(cut) FROM bootstraps").fetchone()[0]
            if ack is None and cut is None: return 0
            limit = cut if ack is None else ack if cut is None else min(ack, cut)
            return db.execute("DELETE FROM changes WHERE seq<=?",(limit,)).rowcount

    def start_bootstrap(self, consumer):
        """Begin a snapshot load for ``consumer``; return ``(ticket, cut)``."""
        if not isinstance(consumer, str) or not consumer: raise ValueError("consumer name must be nonempty")
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM bootstraps WHERE consumer=?", (consumer,)).fetchone() is not None:
                raise ValueError("a bootstrap is already active for this consumer")
            if db.execute("SELECT COUNT(*) FROM bootstraps").fetchone()[0] >= self._MAX_BOOTSTRAPS:
                raise ValueError("too many active bootstraps")
            cut = self._watermark(db)
            # Monotonic counter keeps tickets unique for the lifetime of the
            # database, so an ended ticket can never be handed out again.
            db.execute("INSERT OR IGNORE INTO meta VALUES('bootstrap_ticket',0)")
            db.execute("UPDATE meta SET value=value+1 WHERE name='bootstrap_ticket'")
            number = db.execute("SELECT value FROM meta WHERE name='bootstrap_ticket'").fetchone()[0]
            ticket = "bootstrap-" + format(number, "x") + "-" + secrets.token_hex(8)
            # Materialise the cut snapshot inside the database; neither this
            # process nor the loader ever holds the full key set in memory.
            db.execute("INSERT INTO bootstraps VALUES(?,?,?)", (ticket, consumer, cut))
            db.execute("INSERT INTO bootstrap_items(ticket,key,value) SELECT ?,key,value FROM kv", (ticket,))
            return ticket, cut

    def bootstrap_page(self, ticket, *, after=None, limit=100):
        """Return up to ``limit`` ``(key, value)`` pairs after ``after``."""
        if type(limit) is not int or not 1 <= limit <= 256: raise ValueError("limit must be an integer in 1..256")
        if after is not None:
            if not isinstance(after, str): raise ValueError("after must be a string or None")
            try:
                after.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError("after must be valid UTF-8 text") from None
        with closing(self._db()) as db:
            db.execute("BEGIN")
            if db.execute("SELECT 1 FROM bootstraps WHERE ticket=?", (ticket,)).fetchone() is None:
                raise KeyError(ticket)
            if after is None:
                rows = db.execute("SELECT key,value FROM bootstrap_items WHERE ticket=? ORDER BY key LIMIT ?", (ticket, limit))
            else:
                rows = db.execute("SELECT key,value FROM bootstrap_items WHERE ticket=? AND key>? ORDER BY key LIMIT ?", (ticket, after, limit))
            return tuple((key, value) for key, value in rows)

    def finish_bootstrap(self, ticket):
        """Commit the loaded copy and continue the consumer from the cut."""
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT consumer,cut FROM bootstraps WHERE ticket=?", (ticket,)).fetchone()
            if row is None: raise KeyError(ticket)
            consumer, cut = row
            existing = db.execute("SELECT 1 FROM consumers WHERE name=?", (consumer,)).fetchone()
            if existing is None:
                db.execute("INSERT INTO consumers VALUES(?,?)", (consumer, cut))
            else:
                # Existing consumers resume at the cut: everything up to it is
                # already represented by the loaded snapshot, regardless of how
                # far the old index had actually acknowledged.
                db.execute("UPDATE consumers SET ack=? WHERE name=?", (cut, consumer))
            db.execute("DELETE FROM bootstrap_items WHERE ticket=?", (ticket,))
            db.execute("DELETE FROM bootstraps WHERE ticket=?", (ticket,))
            return cut

    def abort_bootstrap(self, ticket):
        """Drop this load's protection but leave consumer cursors untouched."""
        with closing(self._db()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM bootstraps WHERE ticket=?", (ticket,)).fetchone() is None:
                raise KeyError(ticket)
            db.execute("DELETE FROM bootstrap_items WHERE ticket=?", (ticket,))
            db.execute("DELETE FROM bootstraps WHERE ticket=?", (ticket,))
        return None
