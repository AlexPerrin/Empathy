import os

import pytest

from empathy import score
from empathy.clustering import cluster
from empathy.db import apply_schema, connect
from empathy.score import refresh


def test_cluster_splits_two_dense_groups():
    left = [f"did:l{i}" for i in range(5)]
    right = [f"did:r{i}" for i in range(5)]
    edges = [(a, b, 5.0) for g in (left, right) for i, a in enumerate(g) for b in g[i + 1:]]
    edges.append((left[0], right[0], 1.0))  # one weak bridge
    out = cluster(edges, min_size=5)
    assert len({out[d] for d in left}) == 1 and len({out[d] for d in right}) == 1
    assert out[left[0]] != out[right[0]]
    assert cluster(edges, min_size=6) == {}  # both groups below the size floor


@pytest.mark.skipif("DATABASE_URL" not in os.environ, reason="needs Postgres")
def test_refresh_ranks_only_cross_cluster_top_level_unlabeled_posts(monkeypatch):
    from empathy.ingest import maintain_partitions
    posts = {"bridge": None, "onecluster": None, "reply": "at://x/p/root", "witness": None}
    with connect() as conn:
        apply_schema(conn)
        maintain_partitions(conn)
        (run,) = conn.execute("INSERT INTO clustering_runs DEFAULT VALUES RETURNING run_id").fetchone()
        for i in range(4):  # cluster 1: u0..u3, cluster 2: v0..v3
            conn.execute("INSERT INTO user_cluster VALUES (%s, %s, 1), (%s, %s, 2)",
                         (run, f"did:t:u{i}", run, f"did:t:v{i}"))
        for name, parent in posts.items():
            uri = f"at://did:t:author/app.bsky.feed.post/{name}"
            conn.execute("INSERT INTO posts (uri, author_did, created_at, reply_parent, text_len, "
                         "has_media) VALUES (%s, 'did:t:author', now(), %s, 1, false)", (uri, parent))
            likers = ["did:t:u0", "did:t:u1"] + ([] if name == "onecluster" else ["did:t:v0"])
            for j, liker in enumerate(likers):
                conn.execute("INSERT INTO interactions VALUES (%s, %s, %s, 'like', now())",
                             (f"at://{liker}/app.bsky.feed.like/{name}{j}", liker, uri))
        conn.execute("INSERT INTO labels VALUES ('did:t:labeler', "
                     "'at://did:t:author/app.bsky.feed.post/witness', 'witness', now())")
        try:
            monkeypatch.setattr(score, "MIN_E", 1)
            refresh(conn)  # commits; cleanup below
            got = [u for (u,) in conn.execute("SELECT uri FROM feed_candidates")]
            assert got == ["at://did:t:author/app.bsky.feed.post/bridge"]
            monkeypatch.setattr(score, "MIN_E", 2)  # one like in cluster 2 is no longer enough
            refresh(conn)
            assert conn.execute("SELECT count(*) FROM feed_candidates").fetchone() == (0,)
        finally:
            for sql in ("DELETE FROM feed_candidates", "DELETE FROM labels WHERE src_did = 'did:t:labeler'",
                        "DELETE FROM interactions WHERE actor_did LIKE 'did:t:%%'",
                        "DELETE FROM posts WHERE author_did = 'did:t:author'",
                        f"DELETE FROM clustering_runs WHERE run_id = {run}"):
                conn.execute(sql)
            conn.commit()
