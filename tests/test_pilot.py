import os
from types import SimpleNamespace

import pytest
from atproto_oauth import OAuthCallbackResult
from atproto_oauth.exceptions import OAuthError

from empathy import pilot
from empathy.db import apply_schema, connect

ME = "did:plc:pilotme"
POST_HEADERS = {"Origin": pilot.ORIGIN}
needs_db = pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")


class FakeOAuth:
    revoked = 0

    def authorize(self, handle, state):
        if handle == "nope":
            raise OAuthError("unknown handle")
        self.state = state
        return "https://auth.example/authorize"

    def callback(self, params):
        # the real class, so a wrong field name fails here too
        return OAuthCallbackResult(SimpleNamespace(did=ME, revoke=self.revoke), self.state)

    def revoke(self):
        self.revoked += 1


@pytest.fixture
def oauth(monkeypatch):
    fake = FakeOAuth()
    monkeypatch.setattr(pilot, "oauth", fake)
    return fake


@pytest.fixture
def client():
    return pilot.app.test_client()


def post(client, path, **data):
    return client.post(path, data=data, headers=POST_HEADERS, base_url=pilot.ORIGIN)


def get(client, path):
    return client.get(path, base_url=pilot.ORIGIN)


def did_of(client):
    with client.session_transaction(base_url=pilot.ORIGIN) as s:
        return s.get("did")


def test_client_metadata_asks_for_identity_only(client):
    meta = get(client, "/oauth/client-metadata.json").json
    assert meta["client_id"] == "https://pilot.test/oauth/client-metadata.json"
    assert meta["scope"] == "atproto"


def test_sign_in_is_bound_to_the_browser_and_drops_the_tokens(client, oauth):
    assert post(client, "/login", handle="@me.test").location == "https://auth.example/authorize"
    other = pilot.app.test_client()
    get(other, "/oauth/callback?code=x")  # someone else's callback link
    assert did_of(other) is None
    get(client, "/oauth/callback?code=x")
    assert did_of(client) == ME
    assert oauth.revoked == 2


def test_bad_handle_is_explained(client, oauth):
    assert post(client, "/login", handle="nope").location == "/"
    assert "Check your handle" in get(client, "/").text


def test_posts_need_our_origin_and_a_session(client):
    assert client.post("/withdraw", headers={"Origin": "https://evil.example"}).status_code == 403
    assert client.post("/withdraw").status_code == 403
    for path in ("/consent", "/withdraw", "/witness"):
        assert post(client, path, agree="yes").status_code == 401


@pytest.fixture
def me(client, oauth):
    post(client, "/login", handle="me.test")
    get(client, "/oauth/callback?code=x")
    with connect() as conn:
        apply_schema(conn)
    yield client
    with connect() as conn:
        conn.execute("DELETE FROM pilot_participants WHERE did = %s", (ME,))
        conn.execute("DELETE FROM witness_requests")


@needs_db
def test_consent_report_withdraw(me):
    def pseudonym():
        with connect() as conn:
            row = conn.execute("SELECT pseudonym FROM pilot_participants WHERE did = %s", (ME,)).fetchone()
            return row and row[0]

    assert "Take part?" in get(me, "/").text
    post(me, "/consent")  # box not ticked
    assert pseudonym() is None
    post(me, "/consent", agree="yes")
    p = pseudonym()
    assert "This week" in get(me, "/").text

    assert post(me, "/report", answer="6").status_code == 400
    post(me, "/report", answer="4")
    post(me, "/report", answer="1")  # one answer per week; the first stands
    assert "you have answered" in get(me, "/").text

    post(me, "/withdraw")
    assert pseudonym() is None
    with connect() as conn:
        answers = conn.execute("DELETE FROM self_reports WHERE pseudonym = %s RETURNING answer", (p,)).fetchall()
    assert answers == [(4,)]  # kept, but no longer linked to anyone


@needs_db
def test_no_sign_up_after_the_end(me, monkeypatch):
    monkeypatch.setattr(pilot, "pilot_over", lambda: True)
    post(me, "/consent", agree="yes")
    with connect() as conn:
        assert conn.execute("SELECT 1 FROM pilot_participants WHERE did = %s", (ME,)).fetchone() is None
    assert "The pilot has ended" in get(me, "/").text


@needs_db
def test_witness_request_is_always_for_your_own_post(me, monkeypatch):
    asked = []

    def get_posts(params):
        asked.extend(params["uris"])
        found = params["uris"][0].endswith("/3kabc")
        return SimpleNamespace(posts=[SimpleNamespace(cid="cid1")] if found else [])

    monkeypatch.setattr(pilot, "appview", SimpleNamespace(
        app=SimpleNamespace(bsky=SimpleNamespace(feed=SimpleNamespace(get_posts=get_posts)))))
    post(me, "/witness", link="https://evil.example/post/3kabc")
    assert asked == []
    post(me, "/witness", link="https://bsky.app/profile/someone.else/post/3knot")
    post(me, "/witness", link="https://bsky.app/profile/me.test/post/3kabc?ref=x")
    assert all(u.startswith(f"at://{ME}/") for u in asked)
    with connect() as conn:
        assert conn.execute("SELECT uri, cid FROM witness_requests").fetchall() == [
            (f"at://{ME}/app.bsky.feed.post/3kabc", "cid1")]
