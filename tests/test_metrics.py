import os
from datetime import UTC, datetime, timedelta

import pytest

from empathy import metrics
from empathy.db import apply_schema, connect
from empathy.ingest import maintain_partitions, ops
from empathy.metrics import collect, compare, pilot_arm, report

ME, AUTHOR, OTHER = "did:m:me", "did:m:author", "did:m:other"
SERVED, UNSERVED = f"at://{AUTHOR}/app.bsky.feed.post/s", f"at://{AUTHOR}/app.bsky.feed.post/u"
needs_db = pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")


def test_compare_finds_a_real_difference_and_not_a_null_one():
    low, high = [(i % 3, 100) for i in range(60)], [(i % 3 + 2, 100) for i in range(60)]
    a, b, p = compare(high, low)
    assert (round(a, 4), round(b, 4)) == (0.03, 0.01) and p < 0.001
    assert compare(low, list(low))[2] == 1


@pytest.fixture
def conn():
    """One open transaction, rolled back: collect() and report() see the rows, nothing else does."""
    with connect() as c:
        apply_schema(c)
        maintain_partitions(c)
        c.commit, real = lambda: None, c.commit
        yield c
        c.commit = real
        c.rollback()


def reply(conn, actor, rkey, subject, minutes_ago, kind="reply"):
    uri = f"at://{actor}/app.bsky.feed.post/{rkey}"
    conn.execute("INSERT INTO interactions VALUES (%s, %s, %s, %s, now() - %s * interval '1 minute')",
                 (uri, actor, subject, kind, minutes_ago))
    return uri


def join(conn, did, served=()):
    conn.execute("INSERT INTO pilot_participants (did, consented_at) VALUES (%s, now() - interval '1 day')", (did,))
    conn.execute("INSERT INTO feed_requests VALUES (%s, %s, %s, now() - interval '2 hours')",
                 (did, pilot_arm(did), list(served)))


@needs_db
def test_collect_copies_and_follows_up(conn):
    join(conn, ME, [SERVED])
    (run,) = conn.execute("INSERT INTO clustering_runs DEFAULT VALUES RETURNING run_id").fetchone()
    conn.execute("INSERT INTO user_cluster VALUES (%s, %s, 1), (%s, %s, 2)", (run, ME, run, AUTHOR))
    r1 = reply(conn, ME, "r1", SERVED, 60)
    r2 = reply(conn, ME, "r2", UNSERVED, 60)
    reply(conn, ME, "self", r1, 59)  # replying to yourself is not an interaction
    reply(conn, ME, "before", SERVED, 60 * 30)  # before consent
    reply(conn, OTHER, "o", SERVED, 50)  # not a participant
    collect(conn)

    def rows():
        return conn.execute("SELECT uri, served, cross_cluster, replied_back, deep "
                            "FROM pilot_interactions ORDER BY uri").fetchall()
    assert rows() == [(r1, True, True, False, False), (r2, False, True, False, False)]

    stranger = reply(conn, OTHER, "x", r2, 40)  # answered, but not by the author
    back = reply(conn, AUTHOR, "back", r1, 40)
    collect(conn)
    assert rows() == [(r1, True, True, True, False), (r2, False, True, False, False)]
    reply(conn, ME, "r3", back, 30)
    reply(conn, ME, "r4", stranger, 30)
    collect(conn)
    assert rows()[0] == (r1, True, True, True, True)
    assert rows()[1] == (r2, False, True, False, True)

    for sql, p in ops({"did": ME, "time_us": 0, "kind": "commit", "commit": {
            "operation": "delete", "collection": "app.bsky.feed.post", "rkey": "r1"}}):
        conn.execute(sql, p)
    assert r1 not in [r[0] for r in rows()]  # the author's deletion reaches our copy


@needs_db
def test_everything_is_deleted_30_days_after_the_end(conn, monkeypatch):
    end = datetime.now(UTC) - timedelta(minutes=45)
    monkeypatch.setattr(metrics, "PILOT_END", end)
    join(conn, ME, [SERVED])
    during = reply(conn, ME, "during", SERVED, 60)
    reply(conn, ME, "after", SERVED, 30)
    collect(conn, end + timedelta(days=29))
    assert conn.execute("SELECT uri FROM pilot_interactions").fetchall() == [(during,)]
    collect(conn, end + timedelta(days=30))
    for table in ("pilot_participants", "feed_requests", "pilot_interactions"):
        assert conn.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)


@needs_db
def test_report_is_per_arm_and_hides_small_groups(conn):
    join(conn, ME, [SERVED])
    assert "too few" in report(conn) and "n=" not in report(conn)
    for i in range(60):
        did = f"did:m:{i}"
        join(conn, did, [SERVED, UNSERVED])
        if pilot_arm(did) == "bridging":  # every bridging user gets one of two served posts answered
            reply(conn, did, "r", SERVED, 60)
            reply(conn, AUTHOR, f"b{i}", f"at://{did}/app.bsky.feed.post/r", 50)
        conn.execute("INSERT INTO self_reports SELECT pseudonym, 'w1', %s FROM pilot_participants WHERE did = %s",
                     (4 if pilot_arm(did) == "bridging" else 2, did))
    conn.execute("DELETE FROM pilot_participants WHERE did = %s", (ME,))
    collect(conn)
    out = report(conn)
    assert "did:" not in out
    assert "reciprocity (per 100 served posts): bridging 50.00" in out and "chronological 0.00" in out
    assert "self-report (mean, 1-5): bridging 4.00" in out and "chronological 2.00" in out
