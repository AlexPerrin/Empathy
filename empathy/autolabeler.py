"""Witness auto-labeler (PLAN.md §2.5). Run: python -m empathy.autolabeler

Two loops against our own Ozone:
  requests -> label  authors ask in the pilot app, which has checked that the post is theirs
                     (Bluesky's app hides "Report post" on your own posts). Also, an author who reports their own post with a reason starting with "witness"
                     gets the label at once; every other report waits for a human in Ozone
  label stream -> Postgres `labels`, which score.py reads to keep witness posts out of the ranking
"""

import logging
import os
import re
import threading
import time
from base64 import b64encode

from atproto import Client, firehose_models, models
from atproto.exceptions import BadRequestError
from websockets.exceptions import ConnectionClosed, InvalidHandshake
from websockets.sync.client import connect as ws_connect

from empathy.db import connect
from empathy.ingest import POST

log = logging.getLogger("autolabeler")
OZONE_URL = os.environ.get("OZONE_URL", "http://ozone:3000")
WITNESS = "witness"  # score.py filters on this value; scripts/publish_labeler.py declares it
WITNESS_REASON = re.compile(r"\s*#?witness\b", re.IGNORECASE)
REPORT = "tools.ozone.moderation.defs#modEventReport"
POLL_S = 30

UPSERT_LABEL = """INSERT INTO labels (src_did, uri, val, cts) VALUES (%s, %s, %s, %s)
  ON CONFLICT (uri, val, src_did) DO UPDATE SET cts = EXCLUDED.cts"""
DELETE_LABEL = "DELETE FROM labels WHERE src_did = %s AND uri = %s AND val = %s"


def ozone_client() -> Client:
    client = Client(OZONE_URL)
    token = b64encode(f"admin:{os.environ['OZONE_ADMIN_PASSWORD']}".encode()).decode()
    client.request.add_additional_header("Authorization", f"Basic {token}")
    return client


def is_author_request(e) -> bool:
    """Ozone takes created_by from the reporter's signed token, so it can be trusted here."""
    if not isinstance(e.subject, models.ComAtprotoRepoStrongRef.Main):
        return False  # an account or a chat message, not a post
    return (e.subject.uri.startswith(f"at://{e.created_by}/{POST}/")
            and WITNESS_REASON.match(e.event.comment or "") is not None)


def emit_witness(client: Client, subject, external_id: str) -> None:
    """Ozone takes each external_id once, ever, so a repeat can't undo a reviewer's removal."""
    try:
        client.tools.ozone.moderation.emit_event({
            "created_by": os.environ["OZONE_SERVER_DID"],
            "subject": subject,
            "event": models.ToolsOzoneModerationDefs.ModEventLabel(
                create_label_vals=[WITNESS], negate_label_vals=[], comment="author request"),
            "external_id": external_id,
        })
        log.info("labeled %s (%s)", subject.uri, external_id)
    except BadRequestError as err:
        if getattr(err.response.content, "error", None) != "DuplicateExternalId":
            log.error("ozone refused %s: %s", external_id, err)


def label_queue(conn, client: Client) -> None:
    """Label the posts authors submitted in the pilot app."""
    for uri, cid in conn.execute("SELECT uri, cid FROM witness_requests").fetchall():
        emit_witness(client, models.ComAtprotoRepoStrongRef.Main(uri=uri, cid=cid),
                     f"witness-request-{uri}")
        conn.execute("DELETE FROM witness_requests WHERE uri = %s", (uri,))
        conn.commit()


def label_requests(client: Client, cursor: str | None) -> str | None:
    """Label every author request after `cursor`; returns the new cursor."""
    while True:
        page = client.tools.ozone.moderation.query_events(
            {"types": [REPORT], "collections": [POST], "comment": WITNESS,
             "sort_direction": "asc", "limit": 100, "cursor": cursor})
        for e in page.events:
            if not is_author_request(e):
                continue
            emit_witness(client, e.subject, f"witness-report-{e.id}")
        cursor = page.cursor or cursor  # an empty page has no cursor
        if len(page.events) < 100:
            return cursor


def report_loop() -> None:
    # shortcut: rescans all witness reports on restart, persist the cursor if that gets slow
    cursor = None
    client = ozone_client()
    while True:
        try:
            with connect() as conn:
                label_queue(conn, client)
            cursor = label_requests(client, cursor)
        except Exception:
            log.exception("report poll failed; retrying")
        time.sleep(POLL_S)


def apply_labels(conn, frame: bytes) -> None:
    msg = firehose_models.Frame.from_bytes(frame)
    if msg.is_error:
        raise OSError(f"label stream error: {msg.body.error}")
    for label in msg.body.get("labels", []):  # #info messages carry none
        key = (label["src"], label["uri"], label["val"])
        if label.get("neg"):
            conn.execute(DELETE_LABEL, key)
        else:
            conn.execute(UPSERT_LABEL, (*key, label["cts"]))
    conn.commit()


def run() -> None:
    threading.Thread(target=report_loop, daemon=True).start()
    # shortcut: replays the whole stream on each connect (idempotent), persist seq if it gets long
    url = f"{OZONE_URL.replace('http', 'ws', 1)}/xrpc/com.atproto.label.subscribeLabels?cursor=0"
    with connect() as conn:  # a database error ends the process; compose restarts it and we replay
        while True:
            try:
                with ws_connect(url) as ws:
                    log.info("connected to %s", url)
                    for frame in ws:
                        apply_labels(conn, frame)
                log.warning("label stream closed, reconnecting")
            except (OSError, ConnectionClosed, InvalidHandshake) as err:
                log.warning("label stream disconnected (%s), reconnecting", err)
            time.sleep(5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    run()
