"""Consumer constructs a Pact, then verifies the running FastAPI provider."""
import json
from pathlib import Path
from urllib.request import urlopen
from pact import Pact, Verifier


def ready(base):
    with urlopen(str(base).rstrip("/") + "/api/state", timeout=5) as response:
        data = json.load(response)
        return data["reconciled"] is True and data["count"] == 3


pact = Pact("OperationsConsole", "BankLedger").with_specification("V4")
(pact.upon_receiving("a reconciliation request after three postings")
 .with_request("GET", "/api/state")
 .will_respond_with(200)
 .with_body({"reconciled": True, "count": 3}, "application/json"))
with pact.serve() as mock:
    assert ready(mock.url)
out = Path("reports/pacts")
out.mkdir(parents=True, exist_ok=True)
pact.write_file(out)
(Verifier("BankLedger", host="127.0.0.1").add_transport(url="http://127.0.0.1:8080")
 .add_source(out).verify())
