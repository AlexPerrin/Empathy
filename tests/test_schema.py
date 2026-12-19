import os
import uuid

import psycopg
import pytest

from empathy.db import apply_schema, connect

pytestmark = pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")


@pytest.fixture
def conn():
    with connect() as c:
        apply_schema(c)
        apply_schema(c)  # must be idempotent
        yield c
        c.rollback()


def test_withdrawal_deletes_logs_but_keeps_unlinked_reports(conn):
    did = f"did:plc:test-{uuid.uuid4()}"
    (pseudonym,) = conn.execute(
        "INSERT INTO pilot_participants (did) VALUES (%s) RETURNING pseudonym", (did,)
    ).fetchone()
    conn.execute(
        "INSERT INTO feed_requests (did, arm, served_uris) VALUES (%s, 'bridging', '{}')", (did,)
    )
    conn.execute(
        "INSERT INTO self_reports (pseudonym, prompt_id, answer) VALUES (%s, 'p1', 4)", (pseudonym,)
    )

    conn.execute("DELETE FROM pilot_participants WHERE did = %s", (did,))

    assert conn.execute("SELECT count(*) FROM feed_requests WHERE did = %s", (did,)).fetchone()[0] == 0
    assert conn.execute(
        "SELECT count(*) FROM self_reports WHERE pseudonym = %s", (pseudonym,)
    ).fetchone()[0] == 1


def test_self_report_scale_enforced(conn):
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute(
            "INSERT INTO self_reports (pseudonym, prompt_id, answer) VALUES (%s, 'p1', 6)",
            (uuid.uuid4(),),
        )
