import json
import os
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from empathy import autolabeler
from empathy.autolabeler import apply_labels, label_queue, label_requests, ozone_client
from empathy.db import apply_schema, connect

ALICE, BOB, LABELER = "did:plc:alice", "did:plc:bob", "did:plc:labeler"
CID = "bafyreidfayvfuwqa7qlnopdjiqrxzs6blmoeu4rujcjtnci5beludirz2a"


def report(id, by, comment, author=ALICE, subject=None):
    return {"id": id, "createdBy": by, "createdAt": "2026-12-18T00:00:00.000Z", "subjectBlobCids": [],
            "event": {"$type": autolabeler.REPORT, "comment": comment,
                      "reportType": "com.atproto.moderation.defs#reasonOther"},
            "subject": subject or {"$type": "com.atproto.repo.strongRef", "cid": CID,
                                   "uri": f"at://{author}/app.bsky.feed.post/p{id}"}}


@pytest.fixture
def ozone(monkeypatch):
    """A fake Ozone over real HTTP, so the SDK's request and response encoding is tested too."""
    class Handler(BaseHTTPRequestHandler):
        events, emitted, auth = [], [], set()

        def reply(self, status, body):
            self.auth.add(self.headers["Authorization"])
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

        def do_GET(self):
            self.reply(200, {"events": self.events, **({"cursor": "c1"} if self.events else {})})

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            if body["externalId"] in [e["externalId"] for e in self.emitted]:
                return self.reply(400, {"error": "DuplicateExternalId", "message": "dup"})
            self.emitted.append(body)
            self.reply(200, {"id": 99, "createdBy": LABELER, "createdAt": "2026-12-18T00:00:00.000Z",
                             "event": body["event"], "subject": body["subject"], "subjectBlobCids": []})

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(autolabeler, "OZONE_URL", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setenv("OZONE_ADMIN_PASSWORD", "pw")
    monkeypatch.setenv("OZONE_SERVER_DID", LABELER)
    yield Handler
    server.shutdown()
    server.server_close()


def test_labels_only_the_authors_own_witness_requests_once(ozone, caplog):
    ozone.events[:] = [
        report(1, ALICE, "Witness: my street this morning"),
        report(2, BOB, "witness"),  # someone else's post: for a reviewer
        report(3, ALICE, "not a witness post"),
        report(4, ALICE, None),
        report(5, ALICE, "witness", subject={"$type": "com.atproto.admin.defs#repoRef", "did": ALICE}),
    ]
    client = ozone_client()
    assert label_requests(client, None) == "c1"
    assert label_requests(client, None) == "c1"  # restart: the rescan is refused as a duplicate
    assert caplog.records == []
    (sent,) = ozone.emitted
    assert sent["subject"]["uri"] == f"at://{ALICE}/app.bsky.feed.post/p1"
    assert sent["event"]["createLabelVals"] == ["witness"]
    assert sent["createdBy"] == LABELER
    assert ozone.auth == {"Basic YWRtaW46cHc="}  # admin:pw

    ozone.events.clear()
    assert label_requests(client, "c1") == "c1"  # an empty page keeps the position


def frame(**label):
    """Encode a one-label #labels message by hand: the SDK only decodes."""
    def enc(x):
        if isinstance(x, bool):
            return b"\xf5" if x else b"\xf4"
        if isinstance(x, int):
            return bytes([x])
        if isinstance(x, str):
            b = x.encode()
            return (bytes([0x60 + len(b)]) if len(b) < 24 else bytes([0x78, len(b)])) + b
        if isinstance(x, list):
            return bytes([0x80 + len(x)]) + b"".join(map(enc, x))
        keys = sorted(x, key=lambda k: (len(k), k))
        return bytes([0xA0 + len(x)]) + b"".join(enc(k) + enc(x[k]) for k in keys)
    return enc({"op": 1, "t": "#labels"}) + enc({"seq": 1, "labels": [label]})


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_label_stream_applies_and_negates():
    uri = f"at://{ALICE}/app.bsky.feed.post/p1"
    label = {"src": LABELER, "uri": uri, "val": "witness", "cts": "2026-12-18T00:00:00.000Z"}
    with connect() as conn:
        apply_schema(conn)
        try:
            def rows():
                return conn.execute("SELECT uri, val FROM labels WHERE src_did = %s", (LABELER,)).fetchall()
            apply_labels(conn, frame(**label))
            apply_labels(conn, frame(**label))  # replay
            assert rows() == [(uri, "witness")]
            apply_labels(conn, frame(**label, neg=True))
            assert rows() == []
        finally:
            conn.rollback()
            conn.execute("DELETE FROM labels WHERE src_did = %s", (LABELER,))
            conn.commit()


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_pilot_app_requests_are_labeled_then_dequeued(ozone):
    uri = f"at://{ALICE}/app.bsky.feed.post/queued"
    with connect() as conn:
        apply_schema(conn)
        for _ in range(2):  # asking again later must not send a second label
            conn.execute("INSERT INTO witness_requests (uri, cid) VALUES (%s, %s)", (uri, CID))
            label_queue(conn, ozone_client())
            assert conn.execute("SELECT count(*) FROM witness_requests").fetchone() == (0,)
    assert [(e["subject"]["uri"], e["subject"]["cid"]) for e in ozone.emitted] == [(uri, CID)]
