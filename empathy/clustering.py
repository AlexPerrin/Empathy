"""Social-cluster assignment (PLAN.md §2.2). Run: python -m empathy.clustering

Clusters are internal ranking inputs only and never leave the database.
"""

import logging
from collections import Counter
from collections.abc import Iterable

import igraph as ig
import leidenalg as la

from empathy.db import connect

log = logging.getLogger("clustering")
MIN_CLUSTER = 50  # smaller groups count as "unclustered", not as a distinct perspective

# Undirected affinity: repeated interactions (>= 2 in the window) plus mutual follows.
EDGES = """
SELECT least(a, b), greatest(a, b), sum(w)::float FROM (
  SELECT actor_did AS a, split_part(subject_uri, '/', 3) AS b, count(*) AS w
  FROM interactions GROUP BY 1, 2 HAVING count(*) >= 2
  UNION ALL
  SELECT f1.src_did, f1.dst_did, 2 FROM follows f1
  JOIN follows f2 ON f2.src_did = f1.dst_did AND f2.dst_did = f1.src_did
  WHERE f1.src_did < f1.dst_did
) e WHERE a <> b GROUP BY 1, 2
"""


def cluster(edges: Iterable[tuple[str, str, float]], min_size: int = MIN_CLUSTER) -> dict[str, int]:
    """Leiden (modularity) over weighted undirected edges -> {did: cluster_id} for big clusters."""
    ids: dict[str, int] = {}
    pairs, weights = [], []
    for a, b, w in edges:
        pairs.append((ids.setdefault(a, len(ids)), ids.setdefault(b, len(ids))))
        weights.append(w)
    if not pairs:
        return {}
    g = ig.Graph(n=len(ids), edges=pairs, edge_attrs={"weight": weights})
    membership = la.find_partition(g, la.ModularityVertexPartition, weights="weight", seed=42).membership
    sizes = Counter(membership)
    return {did: c for did, c in zip(ids, membership) if sizes[c] >= min_size}


def run_clustering() -> int:
    with connect() as conn:
        # shortcut: streams edges but holds the graph in memory (~1 GB per 10M edges); move to a
        # sampled or incremental graph if the server runs short of RAM
        with conn.cursor(name="edges") as cur:
            conn.execute("SET LOCAL work_mem = '256MB'")
            cur.itersize = 100_000
            cur.execute(EDGES)
            assignment = cluster(cur)
        (run_id,) = conn.execute("INSERT INTO clustering_runs DEFAULT VALUES RETURNING run_id").fetchone()
        with conn.cursor().copy("COPY user_cluster (run_id, did, cluster_id) FROM STDIN") as copy:
            for did, c in assignment.items():
                copy.write_row((run_id, did, c))
        conn.execute("DELETE FROM clustering_runs WHERE run_id < %s", (run_id - 1,))  # keep previous
    log.info("run %d: %d users in %d clusters", run_id, len(assignment), len(set(assignment.values())))
    return run_id


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    run_clustering()
