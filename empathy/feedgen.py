"""Feed generator (PLAN.md §2.4).

Dev:  flask --app empathy.feedgen run
Prod: gunicorn -b 0.0.0.0:8000 empathy.feedgen:app   (behind HTTPS at FEEDGEN_HOSTNAME)
"""

import logging
import os
import threading
import time
from datetime import UTC, datetime, timedelta

from atproto import Client, DidInMemoryCache, IdResolver, verify_jwt
from atproto.exceptions import InvalidTokenError
from flask import Flask, jsonify, request
from psycopg.errors import QueryCanceled

from empathy.db import connect, pilot_over
from empathy.ingest import FOLLOW, INSERT_FOLLOW, s
from empathy.metrics import pilot_arm

log = logging.getLogger("feedgen")
# gunicorn configures only its own loggers; without this, feedgen's INFO lines are dropped
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

HOSTNAME = os.environ["FEEDGEN_HOSTNAME"]  # public HTTPS hostname, e.g. feed.example.org
SERVICE_DID = f"did:web:{HOSTNAME}"
PUBLISHER_DID = os.environ["FEEDGEN_PUBLISHER_DID"]  # the project account that holds the feed records
SKELETON = "app.bsky.feed.getFeedSkeleton"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MAX_LAG_S = 15 * 60
BACKFILL_MAX_PAGES = 100  # shortcut: caps backfill at 10k follows per user, raise if pilot users hit it

_resolver = IdResolver(cache=DidInMemoryCache())
app = Flask(__name__)


class AuthError(Exception):
    pass


def requester_did() -> str:
    header = request.headers.get("Authorization", "")
    if not header.startswith("Bearer "):
        raise AuthError("missing bearer token")
    try:
        # own_did checks aud, so tokens minted for other services are refused
        payload = verify_jwt(header[7:].strip(), _resolver.did.resolve_atproto_key, own_did=SERVICE_DID)
    except InvalidTokenError as e:
        raise AuthError(f"invalid token: {e}") from e
    if getattr(payload, "lxm", None) != SKELETON:
        raise AuthError(f"token not bound to {SKELETON}")
    return payload.iss


def parse_cursor(cursor: str | None) -> tuple[datetime, str] | None:
    if not cursor:
        return None
    us, uri = cursor.split("::", 1)  # ValueError on malformed input
    return EPOCH + timedelta(microseconds=int(us)), uri


def make_cursor(created_at: datetime, uri: str) -> str:
    return f"{(created_at - EPOCH) // timedelta(microseconds=1)}::{uri}"


# --- follow backfill: ingest only sees follows made after it started ---------------------------

def ensure_follows(did: str) -> None:
    with connect() as conn:
        new = conn.execute("INSERT INTO follow_backfill (did) VALUES (%s) ON CONFLICT DO NOTHING "
                           "RETURNING 1", (did,)).fetchone()
    if new:
        threading.Thread(target=backfill_follows, args=(did,), daemon=True).start()


def backfill_follows(did: str) -> None:
    """Copy a user's existing follow records from their PDS. First feed load is partial until done."""
    try:
        client = Client(_resolver.did.resolve(did).get_pds_endpoint())
        cursor, n = None, 0
        with connect() as conn:
            for _ in range(BACKFILL_MAX_PAGES):
                page = client.com.atproto.repo.list_records(
                    {"repo": did, "collection": FOLLOW, "limit": 100, "cursor": cursor})
                for r in page.records:
                    try:
                        conn.execute(INSERT_FOLLOW, (s(r.uri), did, s(r.value.subject), datetime.now(UTC)))
                        n += 1
                    except (AttributeError, ValueError):
                        continue  # malformed record in their repo
                cursor = page.cursor
                if not cursor or not page.records:
                    break
            conn.execute("UPDATE follow_backfill SET done_at = now() WHERE did = %s", (did,))
        log.info("backfilled %d follows for %s", n, did)
    except Exception:
        log.exception("follow backfill failed for %s; will retry on next request", did)
        with connect() as conn:
            conn.execute("DELETE FROM follow_backfill WHERE did = %s", (did,))


# --- feeds ------------------------------------------------------------------------------------

def following(conn, did: str, cursor: str | None, limit: int) -> dict:
    """Chronological posts (last 48 h) from accounts `did` follows. Also the pilot's control arm."""
    after = parse_cursor(cursor)
    ensure_follows(did)
    rows = conn.execute(
        # Per followed account, by index. As a plain join the planner walks all recent posts
        # newest first, which took 9+ minutes and starved ingest of disk (2026-12-19).
        "SELECT p.uri, p.created_at FROM (SELECT DISTINCT dst_did FROM follows WHERE src_did = %s) f "
        "CROSS JOIN LATERAL (SELECT uri, created_at FROM posts WHERE author_did = f.dst_did "
        + ("AND (created_at, uri) < (%s, %s) " if after else "")
        + "ORDER BY created_at DESC, uri DESC LIMIT %s) p "
        "ORDER BY p.created_at DESC, p.uri DESC LIMIT %s",
        (did, *(after or ()), limit, limit),
    ).fetchall()
    out = {"feed": [{"post": uri} for uri, _ in rows]}
    if len(rows) == limit:
        out["cursor"] = make_cursor(rows[-1][1], rows[-1][0])
    return out


def bridging(conn, did: str | None, cursor: str | None, limit: int) -> dict:
    """Top posts by bridging score (precomputed by score.py). Public: the requester is unused."""
    after = None
    if cursor:
        score, uri = cursor.split("::", 1)  # ValueError on malformed input
        after = (float(score), uri)
    rows = conn.execute(
        "SELECT uri, score FROM feed_candidates "
        + ("WHERE (score, uri) < (%s, %s) " if after else "")
        + "ORDER BY score DESC, uri DESC LIMIT %s",
        (*(after or ()), limit),
    ).fetchall()
    out = {"feed": [{"post": uri} for uri, _ in rows]}
    if len(rows) == limit:
        out["cursor"] = f"{rows[-1][1]!r}::{rows[-1][0]}"  # repr round-trips the float exactly
    return out


def pilot(conn, did: str | None, cursor: str | None, limit: int) -> dict:
    """The participant's arm, logged. Anyone who has not consented gets bridging, unlogged."""
    joined = did and conn.execute("SELECT 1 FROM pilot_participants WHERE did = %s", (did,)).fetchone()
    if not joined or pilot_over():
        return bridging(conn, did, cursor, limit)
    arm = pilot_arm(did)
    out = (bridging if arm == "bridging" else following)(conn, did, cursor, limit)
    if limit == 1:  # Bluesky's app polling for new posts in the background: nothing is shown
        return out
    # SELECT, not VALUES: someone withdrawing at this moment must not be logged (or cause an error)
    conn.execute("INSERT INTO feed_requests (did, arm, served_uris) "
                 "SELECT did, %s, %s FROM pilot_participants WHERE did = %s",
                 (arm, [p["post"] for p in out["feed"]], did))
    return out


FEED_URI = f"at://{PUBLISHER_DID}/app.bsky.feed.generator/"
FEEDS = {FEED_URI + "following": (following, True),  # uri -> (feed, requires auth)
         FEED_URI + "bridging": (bridging, False),
         FEED_URI + "pilot": (pilot, False)}


# --- warm-up ----------------------------------------------------------------------------------

def warm() -> None:
    """Do a participant's request ahead of time: cache every signing key, run both feeds once."""
    with connect() as conn:
        conn.execute("SET statement_timeout = '10s'")
        dids = [d for (d,) in conn.execute("SELECT did FROM pilot_participants ORDER BY random()")]
        conn.commit()  # hold no transaction open during the network lookups
        for did in dids:
            try:
                _resolver.did.resolve_atproto_key(did)
            except Exception:  # one unreachable identity must not leave the others cold
                log.exception("could not cache the key of %s", did)
        if dids:
            following(conn, dids[0], None, 30)
            bridging(conn, dids[0], None, 30)


def serve() -> Flask:
    """Gunicorn entry point. Bluesky hangs up within seconds, and on this memory-starved server an
    idle worker's first signed-in request was slower than that (2026-12-19)."""
    def loop():
        while True:
            try:
                warm()
            except Exception:
                log.exception("warm-up failed")
            time.sleep(30)
    threading.Thread(target=loop, daemon=True).start()
    return app


# --- routes -----------------------------------------------------------------------------------

def xrpc_error(name: str, message: str, status: int):
    return jsonify(error=name, message=message), status


@app.get("/")
def index():
    feeds = "\n".join(f"  {uri}" for uri in FEEDS)
    body = (f"Empathy feed generator ({SERVICE_DID}).\n"
            f"This is an AT Protocol service; open its feeds in a Bluesky client.\n\nFeeds:\n{feeds}\n")
    return body, 200, {"Content-Type": "text/plain; charset=utf-8"}


@app.get("/health")
def health():
    """For uptime monitoring: 503 when ingest has stalled. Scoring scans alone cause ~9 min of lag."""
    with connect() as conn:
        row = conn.execute("SELECT extract(epoch FROM now())::bigint - time_us / 1000000 "
                           "FROM ingest_cursor").fetchone()
    lag = row and row[0]
    return jsonify(ingest_lag_s=lag), 503 if lag is None or lag > MAX_LAG_S else 200


@app.get("/.well-known/did.json")
def did_document():
    return jsonify({
        "@context": ["https://www.w3.org/ns/did/v1"],
        "id": SERVICE_DID,
        "service": [{"id": "#bsky_fg", "type": "BskyFeedGenerator",
                     "serviceEndpoint": f"https://{HOSTNAME}"}],
    })


@app.get("/xrpc/app.bsky.feed.describeFeedGenerator")
def describe_feed_generator():
    return jsonify(did=SERVICE_DID, feeds=[{"uri": uri} for uri in FEEDS])


@app.get(f"/xrpc/{SKELETON}")
def get_feed_skeleton():
    if (entry := FEEDS.get(request.args.get("feed", ""))) is None:
        return xrpc_error("UnknownFeed", "unknown feed", 400)
    feed, needs_auth = entry
    try:
        did = requester_did()
    except AuthError as e:
        if needs_auth:
            return xrpc_error("AuthenticationRequired", str(e), 401)
        did = None
    limit = max(1, min(request.args.get("limit", 50, type=int), 100))
    try:
        # shortcut: one connection per request, add psycopg_pool if request volume makes this show up
        with connect() as conn:
            conn.execute("SET statement_timeout = '10s'")  # callers give up long before this
            return jsonify(feed(conn, did, request.args.get("cursor"), limit))
    except ValueError:
        return xrpc_error("InvalidRequest", "malformed cursor", 400)
    except QueryCanceled:
        log.warning("feed query timed out")
        return xrpc_error("Timeout", "the feed is busy, try again", 503)
