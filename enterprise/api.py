import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager

import grpc
import strawberry
from fastapi import FastAPI, Request, Response
from fastapi.responses import FileResponse, JSONResponse
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from prometheus_client import Counter, Gauge, make_asgi_app
from strawberry.fastapi import GraphQLRouter
from starlette.concurrency import run_in_threadpool

import bank_pb2
import bank_pb2_grpc
import store
from ledger import Rejected

operations = Counter("bank_requests", "Posting attempts", ["result"])
pending = Gauge("bank_pending_events", "Events awaiting broker acknowledgement")


def backlog():
    with store.pool.connection() as db:
        return db.execute("SELECT count(*) AS n FROM outbox WHERE sent IS NULL").fetchone()["n"]


pending.set_function(backlog)


class Reader(bank_pb2_grpc.LedgerServicer):
    def GetTransfer(self, request, context):
        row = store.lookup(request.id)
        if not row:
            context.abort(grpc.StatusCode.NOT_FOUND, "Unknown transfer")
        return bank_pb2.Posting(**{k: row[k] for k in bank_pb2.Posting.DESCRIPTOR.fields_by_name
                                  if row[k] is not None})


@asynccontextmanager
async def lifespan(app):
    store.start()
    server = grpc.server(ThreadPoolExecutor(max_workers=6))
    bank_pb2_grpc.add_LedgerServicer_to_server(Reader(), server)
    server.add_insecure_port("0.0.0.0:50051")
    server.start()
    try:
        yield
    finally:
        server.stop(3).wait()
        store.pool.close()


app = FastAPI(title="Bank reliability lab", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())
if os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
    provider = TracerProvider()
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app, excluded_urls="metrics,ready")


@strawberry.type
class Transfer:
    id: strawberry.ID
    sender: str
    recipient: str
    amount: str


@strawberry.type
class Query:
    @strawberry.field
    async def transfer(self, id: strawberry.ID) -> Transfer | None:
        if not id.isdecimal() or len(id) > 19 or int(id) >= 2**63:
            return None
        row = await run_in_threadpool(store.lookup, int(id))
        if row:
            return Transfer(id=strawberry.ID(str(row["id"])), sender=row["sender"],
                            recipient=row["recipient"], amount=str(row["amount"]))
        return None


app.include_router(GraphQLRouter(strawberry.Schema(query=Query)), prefix="/graphql")


@app.get("/")
def home():
    return FileResponse("index.html")


@app.get("/ready")
def ready():
    with store.pool.connection() as db:
        db.execute("SELECT 1 FROM accounts LIMIT 1")
    return {"ok": True}


@app.get("/api/state")
def snapshot():
    return store.state()


@app.post("/api/transfers")
async def transfer(request: Request, response: Response):
    if request.headers.get("content-type", "").split(";")[0].strip() != "application/json":
        return JSONResponse({"error": "Expected JSON"}, 415)
    import json
    payload = bytearray()
    async for chunk in request.stream():
        if len(payload) + len(chunk) > 4096:
            return JSONResponse({"error": "Payload too large"}, 413)
        payload.extend(chunk)
    try:
        data = json.loads(payload)
    except (ValueError, RecursionError):
        return JSONResponse({"error": "Invalid JSON"}, 400)
    try:
        row, created = await run_in_threadpool(store.post, request.headers.get("idempotency-key"), data)
    except Rejected as error:
        operations.labels("rejected").inc()
        return JSONResponse({"error": str(error)}, error.status)
    operations.labels("created" if created else "replayed").inc()
    response.status_code = 201 if created else 200
    return {k: v for k, v in row.items() if k != "request_key"}


@app.get("/api/audit")
def audit_trail():
    return store.audit()
