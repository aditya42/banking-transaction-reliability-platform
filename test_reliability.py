import json
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPConnection
from pathlib import Path

from ledger import Ledger
from server import create_server

PAY = dict(sender='A101', recipient='A102', amount=12500)


class Reliability(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'test.sqlite'
        self.server = create_server(self.path, 0)
        self.db = self.server.ledger
        worker = threading.Thread(target=self.server.serve_forever, args=(0.02,))
        worker.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(worker.join)
        self.addCleanup(self.server.shutdown)

    def request(self, key=None, payload=PAY):
        conn = HTTPConnection('127.0.0.1', self.server.server_port, timeout=15)
        try:
            if key is None:
                conn.request('GET', '/api/state')
            else:
                conn.request('POST', '/api/transfers', json.dumps(payload),
                             {'Content-Type': 'application/json', 'Idempotency-Key': key})
            res = conn.getresponse()
            return res.status, json.load(res)
        finally:
            conn.close()

    def check_state(self, count, spent):
        status, state = self.request()
        self.assertEqual(status, 200)
        self.assertEqual(state['count'], count)
        self.assertTrue(state['reconciled'])
        self.assertEqual([a['balance'] for a in state['accounts']],
                         [1000000-spent, 500000+spent, 250000])

    def test_double_entry_and_restart(self):
        status, row = self.request('once')
        self.assertEqual(status, 201)
        self.assertEqual(row['amount'], 12500)
        with self.db.transaction() as db:
            self.assertEqual(dict(db.execute('SELECT account,delta FROM entries')),
                             {'A101': -12500, 'A102': 12500})
        self.server.ledger = Ledger(self.path)
        self.assertEqual(self.request('once'), (200, row))
        self.check_state(1, 12500)

    def test_reused_key_changed_payload(self):
        self.request('a')
        self.assertEqual(self.request('a', dict(PAY, amount=1))[0], 409)
        self.check_state(1, 12500)

    def test_invalid_requests(self):
        for amount in (True, None, 0, -1, 0.5, '10', 2**63):
            with self.subTest(amount=amount):
                self.assertEqual(self.request('a', dict(PAY, amount=amount))[0], 400)
        self.assertEqual(self.request('')[0], 400)
        self.assertEqual(self.request('a', dict(PAY, recipient='A101'))[0], 400)
        self.assertEqual(self.request('a', dict(PAY, recipient='A999'))[0], 404)
        self.check_state(0, 0)

    def test_duplicate_storm(self):
        with ThreadPoolExecutor(8) as pool:
            results = list(pool.map(self.request, ['duplicate']*24))
        self.assertCountEqual([s for s, _ in results], [201]+[200]*23)
        self.assertEqual(len({r['id'] for _, r in results}), 1)
        self.check_state(1, 12500)

    def test_concurrent_spending(self):
        def spend(i):
            return self.request(str(i), dict(PAY, amount=100000))[0]
        with ThreadPoolExecutor(8) as pool:
            self.assertCountEqual(pool.map(spend, range(24)), [201]*10+[409]*14)
        self.check_state(10, 1000000)

    def test_credit_failure_rolls_back_debit(self):
        with self.db.transaction(True) as db:
            db.execute("""CREATE TRIGGER fail_credit BEFORE UPDATE ON accounts
                WHEN NEW.balance > OLD.balance BEGIN SELECT RAISE(ABORT,'fault'); END""")
        self.assertEqual(self.request('retry')[0], 503)
        self.check_state(0, 0)
        with self.db.transaction(True) as db:
            db.execute('DROP TRIGGER fail_credit')
        self.assertEqual(self.request('retry')[0], 201)
        self.check_state(1, 12500)

    def test_reversal_is_compensating_and_unique(self):
        self.request('first')
        reversal = {'reversal_of': 1}
        self.assertEqual(self.request('second', reversal)[0], 201)
        self.assertEqual(self.request('second', reversal)[0], 200)
        self.assertEqual(self.request('third', reversal)[0], 409)
        self.assertEqual(self.request('fourth', {'reversal_of': 2})[0], 404)
        self.check_state(2, 0)

    def test_detect_balance_drift(self):
        with self.db.transaction(True) as db:
            db.execute("UPDATE accounts SET balance=balance+1 WHERE name='A101'")
        state = self.request()[1]
        self.assertFalse(state['reconciled'])
        self.assertEqual(state['accounts'][0]['drift'], 1)

    def test_detect_incorrect_balanced_entries(self):
        self.request('a')
        with self.db.transaction(True) as db:
            db.execute('UPDATE entries SET delta=delta*2')
        self.assertEqual(self.request()[1]['broken'], [1])
