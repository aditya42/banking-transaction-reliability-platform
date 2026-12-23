import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  vus: 4, duration: '10s',
  thresholds: { checks: ['rate==1'], http_req_failed: ['rate==0'], http_req_duration: ['p(95)<1000'] }
};

export default function () {
  const result = http.post('http://127.0.0.1:8080/api/transfers',
    JSON.stringify({ sender: 'A101', recipient: 'A102', amount: 250 }),
    { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': 'java-replay' } });
  check(result, { 'only replay': r => r.status === 200 && r.json('amount') === 250 });
  sleep(0.1);
}
