import os
import time
from datetime import UTC, datetime, timedelta

import pytest

from empathy.db import apply_schema, connect
from empathy.ingest import maintain_partitions, ops

T = int(time.time() * 1e6)  # interactions only accept times inside the partition window
ALICE, BOB = "did:plc:alice", "did:plc:bob"
BOB_POST = f"at://{BOB}/app.bsky.feed.post/p1"


def commit(did, col, rkey, op="create", record=None):
    return {"did": did, "time_us": T, "kind": "commit",
            "commit": {"operation": op, "collection": col, "rkey": rkey, "record": record}}


def reply(rkey):
    return commit(ALICE, "app.bsky.feed.post", rkey, record={
        "text": "hi", "langs": ["en"], "embed": {"$type": "app.bsky.embed.images"},
        "reply": {"parent": {"uri": BOB_POST}, "root": {"uri": BOB_POST}}})


def test_reply_writes_post_and_interaction():
    (_, post), (_, inter) = ops(reply("r1"))
    assert post[:2] == (f"at://{ALICE}/app.bsky.feed.post/r1", ALICE)
    assert post[3:] == (BOB_POST, BOB_POST, ["en"], 2, True)
    assert inter[2:4] == (BOB_POST, "reply")


@pytest.mark.parametrize("record", [
    None, {"subject": 5}, {"subject": {"uri": "at://x\x00"}}, {"subject": {}},
])
def test_malformed_like_raises(record):
    with pytest.raises((KeyError, TypeError, ValueError)):
        ops(commit(ALICE, "app.bsky.feed.like", "l1", record=record))


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_lifecycle_against_db():
    with connect() as conn:
        apply_schema(conn)
        maintain_partitions(conn)

        def run(e):
            for sql, p in ops(e):
                conn.execute(sql, p)

        def count(table, col, val):
            return conn.execute(f"SELECT count(*) FROM {table} WHERE {col} = %s", (val,)).fetchone()[0]

        like = commit(ALICE, "app.bsky.feed.like", "l1", record={"subject": {"uri": BOB_POST}})
        follow = commit(ALICE, "app.bsky.graph.follow", "f1", record={"subject": BOB})
        for e in (reply("r1"), reply("r1"), like, follow):  # replay of r1 must be harmless
            run(e)
        assert count("posts", "author_did", ALICE) == 1
        assert count("interactions", "actor_did", ALICE) == 2

        run(commit(ALICE, "app.bsky.feed.post", "r1", op="delete"))
        assert count("posts", "author_did", ALICE) == 0
        assert count("interactions", "kind", "reply") == 0

        run({"did": ALICE, "time_us": T, "kind": "account",
             "account": {"active": False, "status": "deleted"}})
        assert count("interactions", "actor_did", ALICE) == 0
        assert count("follows", "src_did", ALICE) == 0
        conn.rollback()


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_gc_deletes_only_expired_rows():
    from empathy.ingest import gc_once
    with connect() as conn:
        apply_schema(conn)
        for uri, age in (("at://gc/old", "49 hours"), ("at://gc/new", "1 hour")):
            conn.execute("INSERT INTO posts (uri, author_did, created_at, text_len, has_media) "
                         "VALUES (%s, 'did:plc:gc', now() - %s::interval, 1, false)", (uri, age))
        conn.commit()
        gc_once(conn)
        left = conn.execute("SELECT uri FROM posts WHERE author_did = 'did:plc:gc'").fetchall()
        conn.execute("DELETE FROM posts WHERE author_did = 'did:plc:gc'")
        conn.commit()
        assert left == [("at://gc/new",)]


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_partitions_cover_window_and_expire():
    def parts(conn):
        return {r[0] for r in conn.execute("SELECT c.relname FROM pg_inherits i JOIN pg_class c "
                "ON c.oid = i.inhrelid WHERE i.inhparent = 'interactions'::regclass")}
    with connect() as conn:
        apply_schema(conn)
        now = datetime.now(UTC)
        maintain_partitions(conn, now)
        assert f"interactions_{now:%Y%m%d%H}" in parts(conn)
        later = now + timedelta(hours=5)
        maintain_partitions(conn, later)
        oldest = (later - timedelta(hours=72)).replace(minute=0, second=0, microsecond=0)
        assert f"interactions_{oldest - timedelta(hours=1):%Y%m%d%H}" not in parts(conn)
        assert f"interactions_{oldest:%Y%m%d%H}" in parts(conn)
        maintain_partitions(conn, now)  # restore the real window for other tests


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_flush_keeps_order_and_saves_cursor():
    from empathy.ingest import flush
    with connect() as conn:
        apply_schema(conn)
        maintain_partitions(conn)
        (old,) = conn.execute("SELECT coalesce(max(time_us), 0) FROM ingest_cursor").fetchone()
        conn.commit()
        like = commit(ALICE, "app.bsky.feed.like", "flush1", record={"subject": {"uri": BOB_POST}})
        pending = ops(like) + ops(commit(ALICE, "app.bsky.feed.like", "flush1", op="delete"))
        pending += ops(commit(ALICE, "app.bsky.feed.like", "flush2", record={"subject": {"uri": BOB_POST}}))
        flush(conn, pending, T)
        try:
            uris = [u for (u,) in conn.execute("SELECT uri FROM interactions WHERE actor_did = %s "
                                               "ORDER BY uri", (ALICE,))]
            assert uris == [f"at://{ALICE}/app.bsky.feed.like/flush2"]  # created then deleted: gone
            assert conn.execute("SELECT time_us FROM ingest_cursor").fetchone()[0] == T
            assert pending == []
        finally:
            conn.execute("DELETE FROM interactions WHERE actor_did = %s", (ALICE,))
            conn.execute("DELETE FROM ingest_cursor" if not old else
                         "UPDATE ingest_cursor SET time_us = %s", () if not old else (old,))
            conn.commit()


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_reconnects_even_if_closing_the_dead_connection_hangs(monkeypatch):
    import threading

    from empathy import ingest

    class DeadConnection:
        def recv(self, timeout):
            raise TimeoutError

        def close(self):
            threading.Event().wait()

    attempts = []

    def fake_connect(*args, **kwargs):
        attempts.append(1)
        if len(attempts) == 3:
            raise KeyboardInterrupt  # how the test leaves the endless loop
        return DeadConnection()

    with connect() as conn:
        apply_schema(conn)
    monkeypatch.setattr(ingest, "ws_connect", fake_connect)
    monkeypatch.setattr(ingest, "gc_loop", lambda: None)
    monkeypatch.setattr(ingest.time, "sleep", lambda s: None)
    with pytest.raises(KeyboardInterrupt):
        ingest.run()
    assert len(attempts) == 3
