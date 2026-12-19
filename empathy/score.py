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
WINDOW_H = 48
CANDIDATES = 1000
# Every refresh still joins the whole 48 h summary; 30 min is plenty against a 12 h half-life.
REFRESH_S = 1800
RECLUSTER = timedelta(hours=24)

# Endorsements = likes and reposts. shortcut: replies left out until there is a hostility signal.
COUNT = """
  SELECT i.subject_uri AS uri, uc.cluster_id, count(*) AS e
  FROM interactions i JOIN user_cluster uc ON uc.did = i.actor_did AND uc.run_id = %(run)s
  WHERE i.kind IN ('like', 'repost') AND i.created_at >= %(start)s AND i.created_at < %(end)s
    AND i.actor_did <> split_part(i.subject_uri, '/', 3)
  GROUP BY 1, 2
"""
# Into a temp table so the planner has statistics for the cluster self-join below (as an
# unanalysed CTE it spilled > 30 GB of temp files).
ENDORSEMENTS = f"""
CREATE TEMP TABLE e ON COMMIT DROP AS
SELECT uri, cluster_id, sum(e)::float8 AS e
FROM (SELECT uri, cluster_id, e FROM endorsements UNION ALL ({COUNT})) x GROUP BY 1, 2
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


def scan_settings(conn, value: str) -> None:
    # Left to itself the planner probes indexes (a nested loop per clustered user, or a
    # subject_uri index walk across partitions): tens of millions of random reads, >10 min.
    for setting in ("enable_nestloop", "enable_indexscan", "enable_bitmapscan"):
        conn.execute(f"SET LOCAL {setting} = {value}")


def summarise_hours(conn, run: int, now: datetime) -> datetime:
    """Sum each finished hour of the window once per clustering run; returns where the live
    (not yet summed) part starts. shortcut: likes removed after their hour was summed still
    count until the hour expires or the next clustering, subtract them if that ever matters."""
    this_hour = now.replace(minute=0, second=0, microsecond=0)
    oldest = this_hour - timedelta(hours=WINDOW_H - 1)
    for (name,) in conn.execute("SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid "
                                "WHERE i.inhparent = 'endorsements'::regclass").fetchall():
        if datetime.strptime(name[-10:], "%Y%m%d%H").replace(tzinfo=UTC) < oldest:
            conn.execute(f"DROP TABLE {name}")
    conn.execute("DELETE FROM endorsement_hours WHERE hour < %s", (oldest,))
    done = dict(conn.execute("SELECT hour, run_id FROM endorsement_hours").fetchall())
    row = conn.execute("SELECT to_timestamp(time_us / 1e6) FROM ingest_cursor").fetchone()
    conn.commit()
    hour = oldest
    # An hour is finished once ingest has read past it, which may be late when ingest is behind.
    while row and (end := hour + timedelta(hours=1)) <= min(this_hour, row[0]):
        if done.get(hour) != run:
            scan_settings(conn, "off")
            part = f"endorsements_{hour:%Y%m%d%H}"
            conn.execute(f"DROP TABLE IF EXISTS {part}")
            conn.execute(f"CREATE TABLE {part} PARTITION OF endorsements FOR VALUES IN ('{hour.isoformat()}')")
            conn.execute(f"INSERT INTO endorsements (hour, uri, cluster_id, e) SELECT %(start)s, c.* FROM ({COUNT}) c",
                         {"run": run, "start": hour, "end": end})
            conn.execute("INSERT INTO endorsement_hours VALUES (%s, %s) "
                         "ON CONFLICT (hour) DO UPDATE SET run_id = EXCLUDED.run_id", (hour, run))
            conn.commit()
        hour = end
    # Hours past this point may hold a summary if ingest's cursor was ever moved back: drop them.
    for (late,) in conn.execute("DELETE FROM endorsement_hours WHERE hour >= %s RETURNING hour", (hour,)).fetchall():
        conn.execute(f"DROP TABLE endorsements_{late.astimezone(UTC):%Y%m%d%H}")
    conn.commit()
    return hour


def refresh(conn, now: datetime | None = None) -> int:
    """Replace the candidate table in one transaction; readers keep the old set until commit."""
    now = now or datetime.now(UTC)
    (run_id,) = conn.execute("SELECT max(run_id) FROM clustering_runs").fetchone()
    live_from = summarise_hours(conn, run_id, now)
    conn.execute("DELETE FROM feed_candidates")
    scan_settings(conn, "off")
    conn.execute(ENDORSEMENTS, {"run": run_id, "start": live_from, "end": now + timedelta(hours=1)})
    scan_settings(conn, "on")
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
