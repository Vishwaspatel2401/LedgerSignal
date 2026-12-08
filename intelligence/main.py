"""FastAPI entry point. Run with:

    intelligence/venv/bin/uvicorn intelligence.main:app --reload

from the repo root (the venv lives inside intelligence/, but the command
still runs from the root so Python resolves the `intelligence` package
correctly) — the Kafka consumer starts automatically as a background task
when the app starts, and stops cleanly when it shuts down.
"""
import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from . import queries
from .consumer import consume_forever
from .db import SessionLocal
from .nl_query import answer_question

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Set if the consumer task stops on its own (e.g. the DLQ was unreachable).
# /health reports it, so a dead consumer can't hide behind a live web server.
consumer_error: BaseException | None = None


def _on_consumer_done(task: asyncio.Task) -> None:
    global consumer_error
    if task.cancelled():
        return  # normal shutdown
    consumer_error = task.exception()
    logger.critical("Kafka consumer stopped: %r", consumer_error, exc_info=consumer_error)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Launches the consumer loop as a background asyncio task alongside the
    # web server, rather than as a separate process — simplest option for a
    # single-instance dev setup; a real deployment might run the consumer as
    # its own process/container instead, scaled independently of the API.
    consumer_task = asyncio.create_task(consume_forever())
    consumer_task.add_done_callback(_on_consumer_done)
    yield
    consumer_task.cancel()
    try:
        await consumer_task
    except asyncio.CancelledError:
        pass


app = FastAPI(title="LedgerSignal Intelligence Service", lifespan=lifespan)

# The dashboard (Vite dev server, a different origin/port) needs to call
# this API directly from the browser — local-dev-only, so allowing every
# origin is fine here; a real deployment would name the actual frontend
# origin instead of "*".
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    if consumer_error is not None:
        # 503 so a load balancer or orchestrator restarts the process, which
        # re-reads the uncommitted message from Kafka.
        return JSONResponse(
            status_code=503,
            content={"status": "consumer_stopped", "error": repr(consumer_error)},
        )
    return {"status": "ok"}


@app.get("/transactions")
async def list_transactions(limit: int = 50):
    def _run():
        with SessionLocal() as session:
            return queries.list_recent_transactions(session, limit)

    return await asyncio.to_thread(_run)


@app.get("/accounts")
async def list_accounts():
    def _run():
        with SessionLocal() as session:
            return queries.list_accounts(session)

    return await asyncio.to_thread(_run)


@app.get("/summary")
async def summary():
    def _run():
        with SessionLocal() as session:
            return queries.get_summary_stats(session)

    return await asyncio.to_thread(_run)


class QueryRequest(BaseModel):
    question: str


class QueryResponse(BaseModel):
    answer: str


@app.post("/query", response_model=QueryResponse)
async def query(request: QueryRequest):
    """The NL query interface — ask a plain-English question about risk
    signals or spending, get a plain-English answer back. Runs the blocking
    Claude + DB work on a separate thread via asyncio.to_thread, same reason
    consumer.py does it for _process_event: this is a synchronous call
    stack (anthropic's SDK, SQLAlchemy) inside an async server, and running
    it inline would block every other request this server is handling."""
    def _run() -> str:
        with SessionLocal() as session:
            return answer_question(session, request.question)

    answer = await asyncio.to_thread(_run)
    return QueryResponse(answer=answer)
