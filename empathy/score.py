"""Bridging score v1.1 (PLAN.md §2.3) and the jobs loop. Run: python -m empathy.score

r_c(p) = (E_c(p) + ALPHA) / (N_c + BETA)   smoothed endorsement rate of post p in cluster c,
         counted only where E_c(p) >= MIN_E
sim(a, b) = cosine similarity of clusters a and b's endorsement counts over all posts
bridge(p) = max over pairs of p's top-K clusters of min(r_a, r_b) * (1 - sim(a, b))
score(p) = bridge(p) * 0.5 ** (age_h / HALF_LIFE_H)

v1 took the geometric mean of the top-K rates: a post huge in one cluster with a little
spillover into a neighbouring cluster outranked everything (2026-12-16 run, see PLAN.md).
"""

import logging
import time
from datetime import UTC, datetime, timedelta

from empathy.clustering import run_clustering
from empathy.db import connect
from empathy.metrics import collect

log = logging.getLogger("score")
ALPHA, BETA = 0.5, 50  # BETA keeps tiny clusters from dominating the rate
TOP_K = 3  # pairs are taken among a post's top-K clusters
MIN_E = 5  # endorsers needed in a cluster before it counts
HALF_LIFE_H = 12
CANDIDATES = 1000
# shortcut: full recompute (~3.5 min of disk on alex-server for 48 h); make it incremental
# before refreshing more often. 30 min is plenty against a 12 h half-life.
REFRESH_S = 1800
RECLUSTER = timedelta(hours=24)

# Endorsements = likes and reposts. shortcut: replies left out until there is a hostility signal.
# Step 1: endorsements per (post, cluster), into a temp table so the planner has statistics
# for the cluster self-join below (as an unanalysed CTE it spilled > 30 GB of temp files).
ENDORSEMENTS = """
CREATE TEMP TABLE e ON COMMIT DROP AS
WITH uc AS (
  SELECT did, cluster_id FROM user_cluster
  WHERE run_id = (SELECT max(run_id) FROM clustering_runs))
SELECT i.subject_uri AS uri, uc.cluster_id, count(*)::float8 AS e
FROM interactions i JOIN uc ON uc.did = i.actor_did
WHERE i.kind IN ('like', 'repost') AND i.created_at > now() - interval '48 hours'
  AND i.actor_did <> split_part(i.subject_uri, '/', 3)
GROUP BY 1, 2
"""

SCORE = """
WITH sizes AS (
  SELECT cluster_id, count(*) AS n FROM user_cluster
  WHERE run_id = (SELECT max(run_id) FROM clustering_runs) GROUP BY 1),
norm AS (SELECT cluster_id, sqrt(sum(e * e)) AS norm FROM e GROUP BY 1),
sim AS (
  SELECT a.cluster_id AS a, b.cluster_id AS b, sum(a.e * b.e) / (na.norm * nb.norm) AS s
  FROM e a JOIN e b ON a.uri = b.uri AND a.cluster_id < b.cluster_id
  JOIN norm na ON na.cluster_id = a.cluster_id JOIN norm nb ON nb.cluster_id = b.cluster_id
  GROUP BY a.cluster_id, b.cluster_id, na.norm, nb.norm),
r AS (
  SELECT uri, cluster_id, (e + %(alpha)s) / (n + %(beta)s) AS r FROM e JOIN sizes USING (cluster_id)
  WHERE e >= %(min_e)s),
top AS (
  SELECT * FROM (
    SELECT r.*, row_number() OVER (PARTITION BY uri ORDER BY r DESC) AS rk FROM r) q
  WHERE rk <= %(k)s),
b AS (
  SELECT x.uri, max(least(x.r, y.r) * (1 - s.s)) AS bridge
  FROM top x JOIN top y ON x.uri = y.uri AND x.cluster_id < y.cluster_id
  JOIN sim s ON s.a = x.cluster_id AND s.b = y.cluster_id
  GROUP BY x.uri)
INSERT INTO feed_candidates (uri, score)
SELECT b.uri, b.bridge * power(0.5, extract(epoch FROM now() - p.created_at) / 3600 / %(half_life)s)
FROM b JOIN posts p ON p.uri = b.uri
WHERE p.reply_parent IS NULL  -- top-level posts only
  AND NOT EXISTS (SELECT 1 FROM labels l WHERE l.uri = b.uri AND l.val = 'witness')
ORDER BY 2 DESC LIMIT %(n)s
"""


def refresh(conn) -> int:
    """Replace the candidate table in one transaction; readers keep the old set until commit."""
    conn.execute("DELETE FROM feed_candidates")
    # Left to itself the planner probes indexes (a nested loop per clustered user, or a
    # subject_uri index walk across partitions): tens of millions of random reads, >10 min.
    # Sequential scans with hash joins read the 48 h window once.
    settings = ("enable_nestloop", "enable_indexscan", "enable_bitmapscan")
    for setting in settings:
        conn.execute(f"SET LOCAL {setting} = off")
    conn.execute(ENDORSEMENTS)
    for setting in settings:
        conn.execute(f"SET LOCAL {setting} = on")
    conn.execute("ANALYZE e")
    n = conn.execute(SCORE, {"alpha": ALPHA, "beta": BETA, "k": TOP_K, "min_e": MIN_E,
                             "half_life": HALF_LIFE_H, "n": CANDIDATES}).rowcount
    conn.commit()
    return n


def run() -> None:
    while True:
        try:  # on its own: a failed refresh must not cost pilot data, nor the other way round
            with connect() as conn:
                collect(conn)
        except Exception:
            log.exception("pilot metrics collection failed; retrying next cycle")
        try:
            with connect() as conn:
                (last,) = conn.execute("SELECT max(finished_at) FROM clustering_runs").fetchone()
            if last is None or datetime.now(UTC) - last > RECLUSTER:
                run_clustering()
            t = time.monotonic()
            with connect() as conn:
                log.info("refreshed %d candidates in %.0fs", refresh(conn), time.monotonic() - t)
        except Exception:
            log.exception("jobs cycle failed; retrying next cycle")
        time.sleep(REFRESH_S)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    run()
