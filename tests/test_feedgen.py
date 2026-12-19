import os
from datetime import UTC, datetime, timedelta

import pytest

from empathy import feedgen

FEED = "at://did:plc:publisher/app.bsky.feed.generator/following"
URL = "/xrpc/app.bsky.feed.getFeedSkeleton"
ME, FRIEND, STRANGER = "did:plc:me", "did:plc:friend", "did:plc:stranger"


@pytest.fixture
def client():
    return feedgen.app.test_client()


def test_cursor_roundtrip_is_exact():
    t = datetime(2026, 12, 12, 20, 0, 0, 123457, tzinfo=UTC)
    assert feedgen.parse_cursor(feedgen.make_cursor(t, "at://x/y/z")) == (t, "at://x/y/z")


def test_did_document(client):
    doc = client.get("/.well-known/did.json").json
    assert doc["id"] == "did:web:feed.test"
    assert doc["service"][0]["serviceEndpoint"] == "https://feed.test"


def test_index_page(client):
    r = client.get("/")
    assert r.status_code == 200 and FEED in r.text


BRIDGING = "at://did:plc:publisher/app.bsky.feed.generator/bridging"
PILOT = "at://did:plc:publisher/app.bsky.feed.generator/pilot"


def test_describe_lists_feeds(client):
    feeds = client.get("/xrpc/app.bsky.feed.describeFeedGenerator").json["feeds"]
    assert feeds == [{"uri": FEED}, {"uri": BRIDGING}, {"uri": PILOT}]


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer not.a.jwt"}])
def test_unauthenticated_rejected(client, headers):
    r = client.get(URL, query_string={"feed": FEED}, headers=headers)
    assert r.status_code == 401


def test_unknown_feed(client):
    assert client.get(URL, query_string={"feed": "at://nope"}).status_code == 400


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_following_feed_pages_through_followed_posts(client, monkeypatch):
    monkeypatch.setattr(feedgen, "requester_did", lambda: ME)
    now = datetime.now(UTC)
    with feedgen.connect() as conn:
        conn.execute("INSERT INTO follow_backfill (did) VALUES (%s) ON CONFLICT DO NOTHING", (ME,))
        conn.execute("INSERT INTO follows VALUES ('at://me/f/1', %s, %s, now()) "
                     "ON CONFLICT DO NOTHING", (ME, FRIEND))
        for i, author in enumerate([FRIEND, FRIEND, STRANGER, FRIEND]):
            conn.execute("INSERT INTO posts (uri, author_did, created_at, text_len, has_media) "
                         "VALUES (%s, %s, %s, 1, false) ON CONFLICT DO NOTHING",
                         (f"at://{author}/app.bsky.feed.post/t{i}", author, now - timedelta(minutes=i)))
    try:
        seen, cursor = [], None
        while True:
            body = client.get(URL, query_string={"feed": FEED, "limit": 2, **({"cursor": cursor} if cursor else {})}).json
            seen += [p["post"] for p in body["feed"]]
            cursor = body.get("cursor")
            if not cursor:
                break
        assert seen == [f"at://{FRIEND}/app.bsky.feed.post/t{i}" for i in (0, 1, 3)]
        assert client.get(URL, query_string={"feed": FEED, "cursor": "garbage"}).status_code == 400
        monkeypatch.setitem(feedgen.FEEDS, FEED, (lambda conn, *a: conn.execute(
            "SET statement_timeout = 1; SELECT pg_sleep(1)"), True))
        assert client.get(URL, query_string={"feed": FEED}).status_code == 503
    finally:
        with feedgen.connect() as conn:
            conn.execute("DELETE FROM posts WHERE uri LIKE 'at://did:plc:%%/app.bsky.feed.post/t_'")
            conn.execute("DELETE FROM follows WHERE uri = 'at://me/f/1'")
            conn.execute("DELETE FROM follow_backfill WHERE did = %s", (ME,))


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_bridging_is_public_and_pages_by_score(client):
    with feedgen.connect() as conn:
        conn.execute("DELETE FROM feed_candidates")
        for i, score in enumerate([0.3, 0.1, 0.2]):
            conn.execute("INSERT INTO feed_candidates VALUES (%s, %s)", (f"at://b/p/{i}", score))
    try:
        seen, cursor = [], None
        while True:
            q = {"feed": BRIDGING, "limit": 2, **({"cursor": cursor} if cursor else {})}
            body = client.get(URL, query_string=q).json  # no Authorization header
            seen += [p["post"] for p in body["feed"]]
            if not (cursor := body.get("cursor")):
                break
        assert seen == ["at://b/p/0", "at://b/p/2", "at://b/p/1"]
    finally:
        with feedgen.connect() as conn:
            conn.execute("DELETE FROM feed_candidates")


def test_pilot_arms_are_stable_and_balanced():
    arms = [feedgen.pilot_arm(f"did:plc:{i}") for i in range(1000)]
    assert arms == [feedgen.pilot_arm(f"did:plc:{i}") for i in range(1000)]
    assert 450 < arms.count("bridging") < 550


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_pilot_serves_the_arm_and_logs_participants_only(client, monkeypatch):
    by_arm = {feedgen.pilot_arm(d): d for d in (f"did:plc:pilot{i}" for i in range(20))}
    bridger, chrono = by_arm["bridging"], by_arm["chronological-following"]
    friend_post, top_post = f"at://{FRIEND}/app.bsky.feed.post/pilot", "at://b/p/top"
    who = {}
    monkeypatch.setattr(feedgen, "requester_did", lambda: who["did"])

    def load(did):
        who["did"] = did
        return [p["post"] for p in client.get(URL, query_string={"feed": PILOT}).json["feed"]]

    def logged(conn):
        return conn.execute("SELECT did, arm, served_uris FROM feed_requests ORDER BY requested_at").fetchall()

    with feedgen.connect() as conn:
        conn.execute("DELETE FROM feed_candidates")
        conn.execute("INSERT INTO feed_candidates VALUES (%s, 1)", (top_post,))
        conn.execute("INSERT INTO follow_backfill (did) VALUES (%s)", (chrono,))
        conn.execute("INSERT INTO follows VALUES ('at://pilot/f/1', %s, %s, now())", (chrono, FRIEND))
        conn.execute("INSERT INTO posts (uri, author_did, created_at, text_len, has_media) "
                     "VALUES (%s, %s, now(), 1, false)", (friend_post, FRIEND))
    try:
        assert load(chrono) == [top_post]  # not consented yet: bridging, no log
        with feedgen.connect() as conn:
            assert logged(conn) == []
            conn.execute("INSERT INTO pilot_participants (did) VALUES (%s), (%s)", (bridger, chrono))
        assert load(bridger) == [top_post]
        assert load(chrono) == [friend_post]
        client.get(URL, query_string={"feed": PILOT, "limit": 1})  # the app's background poll
        with feedgen.connect() as conn:
            assert logged(conn) == [(bridger, "bridging", [top_post]),
                                    (chrono, "chronological-following", [friend_post])]
        monkeypatch.setattr(feedgen, "pilot_over", lambda: True)
        assert load(chrono) == [top_post]
        with feedgen.connect() as conn:
            assert len(logged(conn)) == 2
    finally:
        with feedgen.connect() as conn:
            conn.execute("DELETE FROM pilot_participants WHERE did LIKE 'did:plc:pilot%%'")
            conn.execute("DELETE FROM follow_backfill WHERE did = %s", (chrono,))
            conn.execute("DELETE FROM follows WHERE uri = 'at://pilot/f/1'")
            conn.execute("DELETE FROM posts WHERE uri = %s", (friend_post,))
            conn.execute("DELETE FROM feed_candidates")


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_warm_up_caches_every_key_and_logs_no_view(monkeypatch):
    looked_up = []

    def resolve(did):
        looked_up.append(did)
        raise OSError("unreachable")

    monkeypatch.setattr(feedgen._resolver.did, "resolve_atproto_key", resolve)
    with feedgen.connect() as conn:
        cols = "(did) VALUES (%s) ON CONFLICT DO NOTHING"
        for did in (ME, FRIEND):
            conn.execute(f"INSERT INTO follow_backfill {cols}", (did,))
            conn.execute(f"INSERT INTO pilot_participants {cols}", (did,))
        before = conn.execute("SELECT count(*) FROM feed_requests").fetchone()
        conn.commit()
        try:
            feedgen.warm()
            assert {ME, FRIEND} <= set(looked_up)
            assert conn.execute("SELECT count(*) FROM feed_requests").fetchone() == before
        finally:
            conn.execute("DELETE FROM pilot_participants WHERE did IN (%s, %s)", (ME, FRIEND))
            conn.commit()


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_health_fails_when_ingest_stalls(client):
    with feedgen.connect() as conn:
        old = conn.execute("SELECT time_us FROM ingest_cursor").fetchone()
        try:
            for minutes, status in ((None, 503), (9, 200), (16, 503)):
                conn.execute("DELETE FROM ingest_cursor")
                if minutes:
                    t = datetime.now(UTC) - timedelta(minutes=minutes)
                    conn.execute("INSERT INTO ingest_cursor VALUES (1, %s)", (int(t.timestamp() * 1e6),))
                conn.commit()
                assert client.get("/health").status_code == status
        finally:
            conn.execute("DELETE FROM ingest_cursor")
            if old:
                conn.execute("INSERT INTO ingest_cursor VALUES (1, %s)", old)
            conn.commit()
