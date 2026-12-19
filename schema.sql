-- Phase 1 schema. See PLAN.md §2. Idempotent: safe to re-apply, also while services run.
-- db.py splits on ";<newline>", so end every statement that way and nowhere else.

-- Ingest (§2.1). Every row keyed by its record URI so Jetstream delete commits map to one row.
CREATE TABLE IF NOT EXISTS posts (
  uri          text PRIMARY KEY,
  author_did   text NOT NULL,
  created_at   timestamptz NOT NULL,
  reply_parent text,
  reply_root   text,
  langs        text[] NOT NULL DEFAULT '{}',
  text_len     integer NOT NULL,
  has_media    boolean NOT NULL
);
CREATE INDEX IF NOT EXISTS posts_created_at ON posts (created_at);
CREATE INDEX IF NOT EXISTS posts_author ON posts (author_did, created_at);

-- ~26M rows/day: partitioned by hour so expiry is a DROP (no scan, no bloat) and the hot
-- partition's indexes stay in memory. ingest.maintain_partitions() creates/drops partitions.
CREATE TABLE IF NOT EXISTS interactions (
  uri         text NOT NULL,  -- the like/repost record, or the reply post itself
  actor_did   text NOT NULL,
  subject_uri text NOT NULL,
  kind        text NOT NULL CHECK (kind IN ('like', 'repost', 'reply')),
  created_at  timestamptz NOT NULL,
  -- created_at is Jetstream's witnessed time, identical on replay from the same host
  PRIMARY KEY (uri, created_at)
) PARTITION BY RANGE (created_at);
CREATE INDEX IF NOT EXISTS interactions_subject ON interactions (subject_uri);
CREATE INDEX IF NOT EXISTS interactions_actor ON interactions (actor_did, created_at);

CREATE TABLE IF NOT EXISTS follows (
  uri        text PRIMARY KEY,
  src_did    text NOT NULL,
  dst_did    text NOT NULL,
  created_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS follows_src ON follows (src_did);
CREATE INDEX IF NOT EXISTS follows_dst ON follows (dst_did);

-- Users whose pre-existing follows were copied from their PDS (feedgen.py). A row means started.
CREATE TABLE IF NOT EXISTS follow_backfill (
  did        text PRIMARY KEY,
  started_at timestamptz NOT NULL DEFAULT now(),
  done_at    timestamptz
);

CREATE TABLE IF NOT EXISTS ingest_cursor (
  id      integer PRIMARY KEY DEFAULT 1 CHECK (id = 1),  -- single row
  time_us bigint NOT NULL
);

-- Clustering (§2.2). Internal ranking input only; never exposed by any API.
CREATE TABLE IF NOT EXISTS clustering_runs (
  run_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  finished_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS user_cluster (
  run_id     bigint NOT NULL REFERENCES clustering_runs ON DELETE CASCADE,
  did        text NOT NULL,
  cluster_id integer NOT NULL,
  PRIMARY KEY (run_id, did)
);

-- Endorsements per post and cluster, summed once per hour by score.py so a refresh need not reread
-- 48 h of interactions. One partition per hour; endorsement_hours says which clustering run it used.
CREATE TABLE IF NOT EXISTS endorsements (
  hour       timestamptz NOT NULL,
  uri        text NOT NULL,
  cluster_id integer NOT NULL,
  e          integer NOT NULL
) PARTITION BY LIST (hour);

CREATE TABLE IF NOT EXISTS endorsement_hours (
  hour   timestamptz PRIMARY KEY,
  run_id bigint NOT NULL
);

-- Labels (§2.5): current state from subscribeLabels; a negation deletes the row.
CREATE TABLE IF NOT EXISTS labels (
  src_did text NOT NULL,
  uri     text NOT NULL,
  val     text NOT NULL,
  cts     timestamptz NOT NULL,
  PRIMARY KEY (uri, val, src_did)
);

-- Queue from the pilot app to autolabeler.py, which deletes a row once Ozone has the label.
CREATE TABLE IF NOT EXISTS witness_requests (
  uri          text PRIMARY KEY,
  cid          text NOT NULL,
  requested_at timestamptz NOT NULL DEFAULT now()
);

-- Feed (§2.4): precomputed by score.py; getFeedSkeleton pages with cursor = (score, uri).
CREATE TABLE IF NOT EXISTS feed_candidates (
  uri   text PRIMARY KEY,
  score double precision NOT NULL
);
CREATE INDEX IF NOT EXISTS feed_candidates_rank ON feed_candidates (score DESC, uri DESC);

-- Pilot (§2.6). Withdrawal = DELETE FROM pilot_participants; request logs cascade.
-- Self-reports stay, keyed only by pseudonym, and become unlinkable once the mapping row is gone.
CREATE TABLE IF NOT EXISTS pilot_participants (
  did          text PRIMARY KEY,
  pseudonym    uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
  consented_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS feed_requests (
  did          text NOT NULL REFERENCES pilot_participants ON DELETE CASCADE,
  arm          text NOT NULL CHECK (arm IN ('bridging', 'chronological-following')),
  served_uris  text[] NOT NULL,
  requested_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS feed_requests_did ON feed_requests (did, requested_at);

-- Participants' own interactions, copied by metrics.py before the 72 h expiry (§2.7).
CREATE TABLE IF NOT EXISTS pilot_interactions (
  uri           text PRIMARY KEY,
  did           text NOT NULL REFERENCES pilot_participants ON DELETE CASCADE,
  subject_uri   text NOT NULL,
  kind          text NOT NULL,
  created_at    timestamptz NOT NULL,
  served        boolean NOT NULL,  -- the Pilot feed had shown them the post
  cross_cluster boolean,           -- NULL when either side is unclustered
  replied_back  boolean NOT NULL DEFAULT false,
  deep          boolean NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS pilot_interactions_did ON pilot_interactions (did);

CREATE TABLE IF NOT EXISTS self_reports (
  pseudonym   uuid NOT NULL,
  prompt_id   text NOT NULL,
  answer      smallint NOT NULL CHECK (answer BETWEEN 1 AND 5),
  answered_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS self_reports_once ON self_reports (pseudonym, prompt_id);
