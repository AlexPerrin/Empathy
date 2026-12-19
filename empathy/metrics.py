"""Pilot metrics (PLAN.md §2.7, PREREGISTRATION.md).

collect() runs in the score.py jobs loop: raw interactions expire after 72 h, so participants' own
ones are copied as they happen, and everything is deleted 30 days after PILOT_END.
Report: python -m empathy.metrics   (per-arm results only; run it once, after the pilot ends)
"""

import hashlib
import random
from datetime import UTC, datetime, timedelta

from empathy.db import PILOT_END, connect

RETENTION = timedelta(days=30)  # promised in the consent text
MIN_ARM = 10  # below this a "group total" would say too much about individuals
PERMUTATIONS = 10_000

COPY = """
INSERT INTO pilot_interactions (uri, did, subject_uri, kind, created_at, served, cross_cluster)
SELECT i.uri, i.actor_did, i.subject_uri, i.kind, i.created_at,
  EXISTS (SELECT 1 FROM feed_requests f WHERE f.did = i.actor_did
          AND f.requested_at <= i.created_at AND i.subject_uri = ANY(f.served_uris)),
  me.cluster_id <> author.cluster_id  -- NULL when either is unclustered
FROM pilot_participants p
JOIN interactions i ON i.actor_did = p.did AND i.created_at >= p.consented_at
LEFT JOIN user_cluster me ON me.did = p.did AND me.run_id = (SELECT max(run_id) FROM clustering_runs)
LEFT JOIN user_cluster author ON author.did = split_part(i.subject_uri, '/', 3) AND author.run_id = me.run_id
WHERE split_part(i.subject_uri, '/', 3) <> p.did AND i.created_at < %s
  AND NOT EXISTS (SELECT 1 FROM pilot_interactions x WHERE x.uri = i.uri)
ON CONFLICT DO NOTHING
"""

# replied_back: the post's author answered the participant within 72 h.
# deep: someone answered the participant, who then answered them (three turns), within 72 h.
FOLLOW_UP = """
UPDATE pilot_interactions r SET
  replied_back = replied_back OR EXISTS (
    SELECT 1 FROM interactions b WHERE b.subject_uri = r.uri AND b.kind = 'reply'
      AND b.actor_did = split_part(r.subject_uri, '/', 3) AND b.created_at <= r.created_at + interval '72 hours'),
  deep = deep OR EXISTS (
    SELECT 1 FROM interactions b JOIN interactions c ON c.subject_uri = b.uri
    WHERE b.subject_uri = r.uri AND b.kind = 'reply' AND b.actor_did <> r.did
      AND c.kind = 'reply' AND c.actor_did = r.did AND c.created_at <= r.created_at + interval '72 hours')
WHERE r.kind = 'reply' AND NOT (r.replied_back AND r.deep) AND r.created_at > now() - interval '74 hours'
"""

# Each query: (did, numerator, denominator) per participant. An arm's value is sum(num) / sum(den).
SERVED = ("SELECT did, count(DISTINCT u) AS n FROM feed_requests, unnest(served_uris) u GROUP BY did")
METRICS = {
    "reciprocity (per 100 served posts)": (100, f"""
        SELECT s.did, count(DISTINCT i.subject_uri) FILTER (WHERE i.replied_back), s.n
        FROM ({SERVED}) s LEFT JOIN pilot_interactions i ON i.did = s.did AND i.served GROUP BY s.did, s.n"""),
    "self-report (mean, 1-5)": (1, """
        SELECT p.did, avg(r.answer)::float8, 1 FROM pilot_participants p
        JOIN self_reports r USING (pseudonym) GROUP BY p.did"""),
    "depth (per 100 served posts)": (100, f"""
        SELECT s.did, count(DISTINCT i.subject_uri) FILTER (WHERE i.deep), s.n
        FROM ({SERVED}) s LEFT JOIN pilot_interactions i ON i.did = s.did AND i.served GROUP BY s.did, s.n"""),
    "cross-cluster share (%)": (100, """
        SELECT did, count(*) FILTER (WHERE cross_cluster), count(*) FROM pilot_interactions
        WHERE cross_cluster IS NOT NULL GROUP BY did"""),
}


def pilot_arm(did: str) -> str:
    """Stable 50/50 split, used both to serve the feed and to analyse it."""
    odd = hashlib.sha256(f"pilot:{did}".encode()).digest()[0] & 1
    return "bridging" if odd else "chronological-following"


def collect(conn, now: datetime | None = None) -> None:
    now = now or datetime.now(UTC)
    if PILOT_END and now >= PILOT_END + RETENTION:
        conn.execute("DELETE FROM pilot_participants")  # cascades; answers stay, unlinked
    else:
        conn.execute(COPY, (PILOT_END or now,))
        conn.execute(FOLLOW_UP)
    conn.commit()


def compare(bridging: list[tuple], chrono: list[tuple], seed: int = 1) -> tuple[float, float, float]:
    """(bridging value, chronological value, two-sided p) by permuting participants across arms."""
    def ratio(rows):
        return sum(n for n, _ in rows) / sum(d for _, d in rows)

    a, b = ratio(bridging), ratio(chrono)
    rows, k, rng = bridging + chrono, len(bridging), random.Random(seed)
    extreme = 0
    for _ in range(PERMUTATIONS):
        rng.shuffle(rows)
        extreme += abs(ratio(rows[:k]) - ratio(rows[k:])) >= abs(a - b) - 1e-12
    return a, b, (extreme + 1) / (PERMUTATIONS + 1)


def report(conn) -> str:
    lines = []
    for name, (scale, sql) in METRICS.items():
        arms = {"bridging": [], "chronological-following": []}
        for did, num, den in conn.execute(sql):
            if den:
                arms[pilot_arm(did)].append((num, den))
        n_b, n_c = (len(rows) for rows in arms.values())
        if min(n_b, n_c) < MIN_ARM:
            lines.append(f"{name}: too few participants to report (need {MIN_ARM} per arm)")
            continue
        a, b, p = compare(*arms.values())
        lines.append(f"{name}: bridging {a * scale:.2f} (n={n_b}), "
                     f"chronological {b * scale:.2f} (n={n_c}), p={p:.4f}")
    return "\n".join(lines)


if __name__ == "__main__":
    with connect() as c:
        print(report(c))
