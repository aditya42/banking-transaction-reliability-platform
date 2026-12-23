"""Local simulation. All amounts are integer paise."""
import re
import sqlite3
from contextlib import contextmanager


class Rejected(Exception):
    def __init__(self, status, reason):
        self.status = status
        super().__init__(reason)


class Ledger:
    def __init__(self, path):
        self.path = path
        with self.transaction(write=True) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS accounts(
                name TEXT PRIMARY KEY, opening INTEGER NOT NULL,
                balance INTEGER NOT NULL CHECK(balance >= 0))""")
            db.execute("""CREATE TABLE IF NOT EXISTS transfers(
                id INTEGER PRIMARY KEY, request_key TEXT UNIQUE NOT NULL,
                sender TEXT NOT NULL REFERENCES accounts,
                recipient TEXT NOT NULL REFERENCES accounts,
                amount INTEGER NOT NULL CHECK(amount > 0),
                reversal_of INTEGER UNIQUE REFERENCES transfers,
                created TEXT DEFAULT CURRENT_TIMESTAMP,
                CHECK(sender <> recipient))""")
            db.execute("""CREATE TABLE IF NOT EXISTS entries(
                transfer_id INTEGER REFERENCES transfers,
                account TEXT REFERENCES accounts, delta INTEGER NOT NULL,
                PRIMARY KEY(transfer_id, account))""")
            if not db.execute("SELECT 1 FROM accounts").fetchone():
                db.executemany("INSERT INTO accounts VALUES (?, ?, ?)",
                               [(a, n, n) for a, n in
                                [('A101', 1000000), ('A102', 500000), ('A103', 250000)]])

    @contextmanager
    def transaction(self, write=False):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db
            db.commit()
        finally:
            db.close()  # SQLite rolls back any uncommitted work.

    def post(self, key, body):
        if not isinstance(key, str) or not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}', key):
            raise Rejected(400, 'Invalid Idempotency-Key')
        if not isinstance(body, dict):
            raise Rejected(400, 'Expected a JSON object')
        with self.transaction(write=True) as db:
            original = None
            if set(body) == {'reversal_of'}:
                original = body['reversal_of']
                if type(original) is not int or not 0 < original < 2**63:
                    raise Rejected(400, 'Invalid transfer ID')
                row = db.execute("SELECT * FROM transfers WHERE id=?", (original,)).fetchone()
                if not row or row['reversal_of']:
                    raise Rejected(404, 'Original transfer not found')
                sender, recipient, amount = row['recipient'], row['sender'], row['amount']
            elif set(body) == {'sender', 'recipient', 'amount'}:
                sender, recipient, amount = body['sender'], body['recipient'], body['amount']
                if (type(amount) is not int or not 0 < amount < 2**63
                        or not all(isinstance(a, str) and re.fullmatch('A[0-9]{3}', a)
                                   for a in (sender, recipient)) or sender == recipient):
                    raise Rejected(400, 'Use distinct accounts and positive integer paise')
            else:
                raise Rejected(400, 'Unexpected fields')

            previous = db.execute("SELECT * FROM transfers WHERE request_key=?", (key,)).fetchone()
            if previous:
                if any(previous[k] != v for k, v in body.items()) or previous['reversal_of'] != original:
                    raise Rejected(409, 'Key already used for a different request')
                return dict(previous), False
            if original and db.execute("SELECT 1 FROM transfers WHERE reversal_of=?", (original,)).fetchone():
                raise Rejected(409, 'Already reversed')
            if db.execute("SELECT count(*) FROM accounts WHERE name IN (?,?)",
                          (sender, recipient)).fetchone()[0] != 2:
                raise Rejected(404, 'Unknown account')
            if not db.execute("UPDATE accounts SET balance=balance-? WHERE name=? AND balance>=?",
                              (amount, sender, amount)).rowcount:
                raise Rejected(409, 'Insufficient funds')
            db.execute("UPDATE accounts SET balance=balance+? WHERE name=?", (amount, recipient))
            tid = db.execute("""INSERT INTO transfers(request_key,sender,recipient,amount,reversal_of)
                                VALUES(?,?,?,?,?)""", (key, sender, recipient, amount, original)).lastrowid
            db.executemany("INSERT INTO entries VALUES(?,?,?)",
                           [(tid, sender, -amount), (tid, recipient, amount)])
            return dict(db.execute("SELECT * FROM transfers WHERE id=?", (tid,)).fetchone()), True

    def snapshot(self):
        with self.transaction() as db:
            accounts = [dict(r) for r in db.execute("""
                SELECT name, balance, opening, balance-opening-coalesce(sum(delta),0) AS drift
                FROM accounts LEFT JOIN entries ON name=account GROUP BY name ORDER BY name""")]
            broken = [r[0] for r in db.execute("""
                SELECT id FROM transfers LEFT JOIN entries ON id=transfer_id GROUP BY id
                HAVING count(account)<>2 OR sum(delta)<>0
                OR sum(account=sender AND delta=-amount)<>1
                OR sum(account=recipient AND delta=amount)<>1""")]
            recent = [dict(r) for r in db.execute("""
                SELECT t.*, rev.id AS reversed_by FROM transfers t
                LEFT JOIN transfers rev ON rev.reversal_of=t.id ORDER BY t.id DESC LIMIT 25""")]
            return dict(accounts=accounts, recent=recent, broken=broken,
                        count=db.execute("SELECT count(*) FROM transfers").fetchone()[0],
                        reconciled=not broken and not any(a['drift'] for a in accounts))
