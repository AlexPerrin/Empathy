import os
from datetime import UTC, datetime
from pathlib import Path

import psycopg

SCHEMA = Path(__file__).parent.parent / "schema.sql"
# First moment after the pilot (UTC), e.g. 2027-03-01. Unset while no end is planned.
# 30 days later metrics.collect() deletes all participant data.
PILOT_END = (datetime.fromisoformat(os.environ["PILOT_END"]).replace(tzinfo=UTC)
             if os.environ.get("PILOT_END") else None)


def pilot_over() -> bool:
    return PILOT_END is not None and datetime.now(UTC) >= PILOT_END


def connect() -> psycopg.Connection:
    return psycopg.connect(os.environ["DATABASE_URL"])


def apply_schema(conn: psycopg.Connection) -> None:
    # One transaction per statement: a single multi-statement transaction holds locks on several
    # tables at once and deadlocks with ingest's write batches when re-applied on a live system.
    for stmt in SCHEMA.read_text().split(";\n"):
        if stmt.strip():
            conn.execute(stmt)
            conn.commit()


if __name__ == "__main__":
    with connect() as c:
        apply_schema(c)
