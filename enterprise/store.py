import os
import re
from pathlib import Path

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from ledger import Rejected

pool = ConnectionPool(os.environ["DATABASE_URL"], open=False, min_size=1,
                      max_size=12, timeout=5, kwargs={"row_factory": dict_row})


def start():
    pool.open(wait=True, timeout=60)
    with pool.connection() as db:
        db.execute(Path("schema.sql").read_text())


def lookup(tid):
    with pool.connection() as db:
        return db.execute("SELECT * FROM transfers WHERE id=%s", (tid,)).fetchone()


def post(key, body):
    if not key or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", key):
        raise Rejected(400, "Invalid Idempotency-Key")
    if not isinstance(body, dict):
        raise Rejected(400, "Expected a JSON object")
    with pool.connection() as db:
        # Serialize identical keys even when their account pairs differ.
        db.execute("SELECT pg_advisory_xact_lock(702, hashtext(%s))", (key,))
        old = db.execute("SELECT * FROM transfers WHERE request_key=%s", (key,)).fetchone()
        original = None
        if set(body) == {"reversal_of"}:
            original = body["reversal_of"]
            if type(original) is not int or not 0 < original < 2**63:
                raise Rejected(400, "Invalid transfer ID")
            source = db.execute(
                "SELECT * FROM transfers WHERE id=%s AND reversal_of IS NULL FOR UPDATE",
                (original,)).fetchone()
            if not source:
                raise Rejected(404, "Original transfer not found")
            sender, recipient, amount = source["recipient"], source["sender"], source["amount"]
        elif set(body) == {"sender", "recipient", "amount"}:
            sender, recipient, amount = body["sender"], body["recipient"], body["amount"]
            if (type(amount) is not int or not 0 < amount < 2**63 or sender == recipient
                    or not all(isinstance(a, str) and re.fullmatch("A[0-9]{3}", a)
                               for a in (sender, recipient))):
                raise Rejected(400, "Use distinct accounts and positive integer paise")
        else:
            raise Rejected(400, "Unexpected fields")
        if old:
            if any(old[k] != v for k, v in dict(sender=sender, recipient=recipient,
                                                  amount=amount, reversal_of=original).items()):
                raise Rejected(409, "Key reused with different request")
            return old, False
        if original and db.execute("SELECT 1 FROM transfers WHERE reversal_of=%s",
                                   (original,)).fetchone():
            raise Rejected(409, "Already reversed")
        # Take both locks in canonical order to avoid opposing-transfer deadlocks.
        locked = db.execute("SELECT name FROM accounts WHERE name IN (%s,%s) ORDER BY name FOR UPDATE",
                            (sender, recipient)).fetchall()
        if len(locked) != 2:
            raise Rejected(404, "Unknown account")
        if not db.execute("UPDATE accounts SET balance=balance-%s WHERE name=%s AND balance>=%s",
                          (amount, sender, amount)).rowcount:
            raise Rejected(409, "Insufficient funds")
        db.execute("UPDATE accounts SET balance=balance+%s WHERE name=%s", (amount, recipient))
        row = db.execute("""INSERT INTO transfers(request_key,sender,recipient,amount,reversal_of)
                            VALUES (%s,%s,%s,%s,%s) RETURNING *""",
                         (key, sender, recipient, amount, original)).fetchone()
        tid = row["id"]
        db.execute("INSERT INTO entries VALUES (%s,%s,%s),(%s,%s,%s)",
                   (tid, sender, -amount, tid, recipient, amount))
        db.execute("INSERT INTO outbox VALUES (%s,NULL)", (tid,))
        db.execute("""INSERT INTO posting_audit
                      VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                   (tid, "reversed" if original else "posted", original, amount,
                    "**" + sender[-2:], "**" + recipient[-2:], row["created"]))
        return row, True


def state():
    with pool.connection() as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        accounts = db.execute("""SELECT name,balance,opening,
            (balance-opening-coalesce(sum(delta),0))::bigint AS drift
            FROM accounts LEFT JOIN entries ON account=name GROUP BY name ORDER BY name""").fetchall()
        broken = [r["id"] for r in db.execute("""SELECT id FROM transfers
            LEFT JOIN entries ON transfer_id=id GROUP BY id
            HAVING count(account)<>2 OR sum(delta)<>0 OR
            count(*) FILTER (WHERE account=sender AND delta=-amount)<>1 OR
            count(*) FILTER (WHERE account=recipient AND delta=amount)<>1""")]
        recent = db.execute("""SELECT t.id,t.sender,t.recipient,t.amount,t.reversal_of,t.created,r.id AS reversed_by FROM transfers t
            LEFT JOIN transfers r ON r.reversal_of=t.id ORDER BY t.id DESC LIMIT 25""").fetchall()
        count = db.execute("SELECT count(*) AS n FROM transfers").fetchone()["n"]
        return dict(accounts=accounts, recent=recent, broken=broken, count=count,
                    reconciled=not broken and not any(a["drift"] for a in accounts))


def audit():
    with pool.connection() as db:
        return db.execute("""SELECT * FROM posting_audit
                             ORDER BY transfer_id DESC LIMIT 100""").fetchall()
