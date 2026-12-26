"""Configuration for the intelligence service, loaded from intelligence/.env.

Deliberately its own .env, not shared with the Go service's — Python only
needs DATABASE_URL and Kafka settings, never the Plaid credentials or
encryption key Go uses. Same "least privilege" reasoning as splitting the two
services into independently deployable units in the first place.
"""
import os
from pathlib import Path

from dotenv import load_dotenv

# Load intelligence/.env specifically (by path relative to this file), rather
# than relying on load_dotenv()'s default "search upward from cwd" behavior —
# that would risk picking up the wrong .env if this service is ever started
# from a different working directory.
load_dotenv(Path(__file__).resolve().parent / ".env")

DATABASE_URL = os.environ["DATABASE_URL"]
KAFKA_BROKERS = os.environ["KAFKA_BROKERS"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
KAFKA_GROUP_ID = os.environ["KAFKA_GROUP_ID"]

# Where messages go when they can't be processed (see consumer.py). Defaults
# to "<main topic>.dlq" so it never needs setting in a normal setup.
KAFKA_DLQ_TOPIC = os.environ.get("KAFKA_DLQ_TOPIC", f"{KAFKA_TOPIC}.dlq")
KAFKA_DLQ_REPLAY_GROUP_ID = os.environ.get("KAFKA_DLQ_REPLAY_GROUP_ID", "intelligence-dlq-replay")

# Optional: without it, transactions are still scored and their rows wait for
# a summary.
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")

# Which risk levels get a Claude summary. All of them by default; the live demo
# leaves out LOW, which is most transactions and has nothing to explain.
CLAUDE_SUMMARY_LEVELS = os.environ.get("CLAUDE_SUMMARY_LEVELS", "LOW,MEDIUM,HIGH").replace(" ", "").split(",")

# Stop the whole service if the Kafka consumer stops. For Docker Compose, which
# restarts a container that exited but not one that's only unhealthy. Off by
# default, so on a laptop the API stays up to show what went wrong.
EXIT_WHEN_CONSUMER_STOPS = os.environ.get("EXIT_WHEN_CONSUMER_STOPS") == "true"

# Where the dashboard runs: the one browser origin allowed to call the API.
# The Go service reads the same variable for its Link routes.
DASHBOARD_ORIGIN = os.environ.get("DASHBOARD_ORIGIN", "http://localhost:5173")

# Per-attempt limit on a Claude call. The SDK's default is 10 minutes. A
# summary takes Haiku a second or two, so anything past this is an outage,
# not a slow answer. Combined with one SDK retry, a dead Claude costs at
# most about twice this per call, and the circuit breaker stops the calls
# after 5 of those in a row.
CLAUDE_TIMEOUT_SECONDS = float(os.environ.get("CLAUDE_TIMEOUT_SECONDS", "8"))
