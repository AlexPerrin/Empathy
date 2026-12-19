"""Jetstream -> Postgres (PLAN.md §2.1). Run: python -m empathy.ingest"""

import json
import logging
import os
import threading
import time
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode

from websockets.exceptions import ConnectionClosed, InvalidHandshake
from websockets.sync.client import connect as ws_connect

from empathy.db import connect

log = logging.getLogger("ingest")

# us-west: on 2026-12-16 the us-east hosts cut replaying clients every 13-60 s, us-west did not
JETSTREAM = os.environ.get("JETSTREAM_URL", "wss://jetstream2.us-west.bsky.network/subscribe")
POST, LIKE, REPOST, FOLLOW = (
    "app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.feed.repost", "app.bsky.graph.follow",
)
TABLES = {POST: ("posts", "interactions", "pilot_interactions"),
          LIKE: ("interactions", "pilot_interactions"),
          REPOST: ("interactions", "pilot_interactions"), FOLLOW: ("follows",)}
MEDIA_EMBEDS = ("app.bsky.embed.images", "app.bsky.embed.video", "app.bsky.embed.recordWithMedia")
REWIND_US = 5_000_000  # replay a few seconds on resume; every write below is idempotent
COMMIT_EVERY_S = 1
GC_EVERY_S = 600

INSERT_POST = """INSERT INTO posts (uri, author_did, created_at, reply_parent, reply_root, langs,
  text_len, has_media) VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING"""
INSERT_INTERACTION = """INSERT INTO interactions (uri, actor_did, subject_uri, kind, created_at)
  VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING"""
INSERT_FOLLOW = """INSERT INTO follows (uri, src_did, dst_did, created_at)
  VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING"""
SAVE_CURSOR = """INSERT INTO ingest_cursor (id, time_us) VALUES (1, %s)
  ON CONFLICT (id) DO UPDATE SET time_us = EXCLUDED.time_us"""
# Batched so no single delete holds locks or WAL for minutes. Interactions expire by partition.
GC_POSTS = ("DELETE FROM posts WHERE ctid = ANY(ARRAY(SELECT ctid FROM posts "
            "WHERE created_at < now() - interval '48 hours' LIMIT 10000))")
# 72 h covers the 48 h scoring window plus the reciprocity metric's reply-back window
INTERACTION_TTL = timedelta(hours=72)
PARTITIONS_AHEAD = 3  # hours of future partitions, slack for clock skew


def s(x):
    """Records are user-written: require a real string Postgres will accept."""
    if not isinstance(x, str) or "\x00" in x:
        raise ValueError(f"bad string field: {x!r:.80}")
    return x


def ops(e: dict) -> list[tuple[str, tuple]]:
    """SQL for one Jetstream v1 event. Raises KeyError/TypeError/ValueError on malformed input."""
    did = s(e["did"])
    if e["kind"] == "account":
        if e["account"]["active"]:
            return []
        # deleted / suspended / takendown / deactivated: drop everything they authored, now
        return [("DELETE FROM posts WHERE author_did = %s", (did,)),
                ("DELETE FROM interactions WHERE actor_did = %s", (did,)),
                ("DELETE FROM follows WHERE src_did = %s", (did,)),
                ("DELETE FROM pilot_interactions WHERE did = %s", (did,))]
    if e["kind"] != "commit":
        return []

    c = e["commit"]
    col = c["collection"]
    tables = TABLES[col]
    uri = f"at://{did}/{col}/{s(c['rkey'])}"
    if c["operation"] == "delete":
        return [(f"DELETE FROM {t} WHERE uri = %s", (uri,)) for t in tables]
    if c["operation"] != "create":
        return []  # shortcut: updates ignored (Bluesky clients don't edit these), handle if that changes

    r = c["record"]
    # Witnessed time, not the client's createdAt, which can be forged to dodge the 48 h GC.
    at = datetime.fromtimestamp(e["time_us"] / 1e6, UTC)
    if col == POST:
        reply = r.get("reply")
        parent = s(reply["parent"]["uri"]) if reply else None
        root = s(reply["root"]["uri"]) if reply else None
        embed = (r.get("embed") or {}).get("$type", "")
        langs = [s(x) for x in (r.get("langs") or [])[:3]]
        out = [(INSERT_POST, (uri, did, at, parent, root, langs, len(s(r.get("text", ""))),
                              s(embed).startswith(MEDIA_EMBEDS)))]
        if parent:
            out.append((INSERT_INTERACTION, (uri, did, parent, "reply", at)))
        return out
    if col == FOLLOW:
        return [(INSERT_FOLLOW, (uri, did, s(r["subject"]), at))]
    return [(INSERT_INTERACTION, (uri, did, s(r["subject"]["uri"]), col.rsplit(".", 1)[1], at))]


def maintain_partitions(conn, now: datetime | None = None) -> None:
    """One partition per hour across the whole retention window (catch-up replays write into
    past hours), plus a few ahead; drop partitions wholly older than INTERACTION_TTL."""
    hour = (now or datetime.now(UTC)).replace(minute=0, second=0, microsecond=0)
    oldest = hour - INTERACTION_TTL
    start = oldest
    while start <= hour + timedelta(hours=PARTITIONS_AHEAD):
        end = start + timedelta(hours=1)
        conn.execute(f"CREATE TABLE IF NOT EXISTS interactions_{start:%Y%m%d%H} PARTITION OF "
                     f"interactions FOR VALUES FROM ('{start.isoformat()}') TO ('{end.isoformat()}')")
        start = end
    for (name,) in conn.execute("SELECT c.relname FROM pg_inherits i JOIN pg_class c "
                                "ON c.oid = i.inhrelid WHERE i.inhparent = 'interactions'::regclass"):
        if datetime.strptime(name[-10:], "%Y%m%d%H").replace(tzinfo=UTC) < oldest:
            conn.execute(f"DROP TABLE {name}")
    conn.commit()


def gc_once(conn) -> int:
    maintain_partitions(conn)
    deleted = 0
    while n := conn.execute(GC_POSTS).rowcount:
        conn.commit()
        deleted += n
    conn.commit()
    return deleted


def gc_loop() -> None:
    """Own thread and connection: a slow delete must never stop us reading the websocket,
    or Jetstream drops the connection (that loop left ingest 14 h behind)."""
    while True:
        try:
            with connect() as conn:
                log.info("gc deleted %d rows", gc_once(conn))
        except Exception:
            log.exception("gc failed; retrying next cycle")
        time.sleep(GC_EVERY_S)


def flush(conn, pending: list[tuple[str, tuple]], time_us: int) -> None:
    """Send a batch in one pipelined round trip, in order (a create then delete of the same
    record must stay ordered), with the cursor in the same transaction as the rows it covers."""
    with conn.pipeline(), conn.cursor() as cur:
        for sql, params in pending:
            cur.execute(sql, params)
        cur.execute(SAVE_CURSOR, (time_us,))
    conn.commit()
    pending.clear()


def consume(conn, ws) -> None:
    last_commit = last_log = time.monotonic()
    n = 0
    pending: list[tuple[str, tuple]] = []
    while True:
        # Liveness = data, not pings: during catch-up the client's pong handling stalls behind
        # its full receive queue and keepalive kills a healthy connection. TimeoutError is an
        # OSError, so run() reconnects; a normal close raises ConnectionClosedOK.
        msg = ws.recv(timeout=60)
        try:
            e = json.loads(msg)
            pending += ops(e)
        except (KeyError, TypeError, ValueError, AttributeError) as err:
            log.debug("skipping malformed event: %s", err)
            continue
        n += 1
        now = time.monotonic()
        if now - last_commit >= COMMIT_EVERY_S:
            flush(conn, pending, e["time_us"])
            last_commit = now
        if now - last_log >= 60:
            log.info("%.0f events/s, lag %.1fs", n / (now - last_log),
                     time.time() - e["time_us"] / 1e6)
            last_log, n = now, 0


def run() -> None:
    conn = connect()
    maintain_partitions(conn)  # before consuming: an insert with no partition would fail
    threading.Thread(target=gc_loop, daemon=True).start()
    while True:
        row = conn.execute("SELECT time_us FROM ingest_cursor").fetchone()
        conn.commit()
        params = [("wantedCollections", c) for c in TABLES]
        if row:
            params.append(("cursor", row[0] - REWIND_US))
        try:
            # max_queue: keep reading the socket while a flush waits on disk; at the default (16)
            # reads stall and Jetstream drops us as a slow consumer. ~1 KB/msg -> ~16 MB buffer.
            ws = ws_connect(f"{JETSTREAM}?{urlencode(params)}", max_size=2**22,
                            ping_interval=None, max_queue=16384)
            try:
                log.info("connected to %s, cursor=%s", JETSTREAM, row and row[0])
                consume(conn, ws)
            finally:
                # Not "with": on a silently dead connection close() can wait forever for its
                # reader thread, which left ingest stuck (2026-12-19). Nothing needs it to finish.
                threading.Thread(target=ws.close, daemon=True).start()
        except (OSError, ConnectionClosed, InvalidHandshake) as err:
            # Public Jetstream drops replaying clients every ~15-60 s regardless of read speed
            # (a bare reader at 20k msgs/s gets cut too), so reconnect fast; the cursor loses nothing.
            log.warning("jetstream disconnected (%s), retrying in 1s", err)
            time.sleep(1)
        finally:
            conn.rollback()  # drop the uncommitted tail; it replays from the saved cursor


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    try:
        run()
    except KeyboardInterrupt:
        pass  # uncommitted tail replays from the saved cursor on next start
