# Implementation plan: Empathy-first social network

Source design: [Empathy-first social network design](https://claude.ai/artifact/TVF5PrNZqNAbQwASEUPYoE) (rev 16, 2026-12-12).

The design's four build phases stay as they are. This plan makes Phase 1 concrete enough to start
coding, sketches Phases 2–4 at lower resolution, and lists the gaps in the design that have to be
settled before each phase.

---

## 1. Stack and repo layout

| Choice | Decision | Why |
| --- | --- | --- |
| Language (Phase 1, all of it) | Python 3.12 | The graph jobs need Python (`igraph`, `leidenalg`, `numpy`); Phase 1 services are plain websocket/HTTP/JSON work, so one language for everything |
| Web framework | Flask | Bluesky's cookbook has an official Python OAuth example on Flask; reused for feedgen and pilot |
| Repo | One Python project managed with `uv` (`ruff`, `pytest`) | No shared-package problem to solve in Phase 1; split only when Phase 2 adds the client |
| Storage | Postgres 16 (`psycopg` 3) | Several processes (ingest, feedgen, Python jobs) share the data; Ozone needs Postgres anyway; the bridging score is SQL joins |
| Firehose | Jetstream first, full `subscribeRepos` later | Jetstream is JSON and filterable by collection; enough for the pilot |
| Labeler | Ozone (self-hosted) + a small auto-labeler | Ozone publishes the `app.bsky.labeler.service` record and serves `subscribeLabels` / `queryLabels` |
| Client (Phase 2) | Expo / React Native + web, TypeScript | One codebase for mobile and web; the only TypeScript in the project |
| Deploy | Docker Compose on alex-server (`~/Empathy`), public via Cloudflare Tunnel `empathy` → `https://empathy.alexperr.in` | Shares nothing with the media stack: own network, no host ports, no SWAG. Tunnel ingress is managed in the Cloudflare dashboard; token in `.env` |

```
empathy/
  empathy/
    db.py              # Postgres connection + config
    ingest.py          # Jetstream consumer -> Postgres (posts, likes, reposts, replies, follows)
    feedgen.py         # getFeedSkeleton / describeFeedGenerator (bridging + chronological arms)
    score.py           # bridging score v1, refreshes the candidate table
    auth.py            # service-auth JWT verification (DID doc key lookup)
    autolabeler.py     # pushes witness labels into Ozone; reads the label stream
  pilot/               # Flask app: OAuth sign-in, consent, self-report prompts
  jobs/
    clustering.py      # nightly social-cluster assignment
    metrics.py         # reciprocity / depth / bridging evaluation
  tests/
  schema.sql
  docker-compose.yml   # postgres, ozone, ingest, feedgen, autolabeler, pilot
  pyproject.toml
```

Phase 2+ adds `client/` (Expo, TypeScript) alongside; `pds-gate`, `circles` and `funding` get
their language decided at their phase start.

---

## 2. Phase 1 — Feed and labels (detailed)

**Goal:** a bridging feed generator and a witness labeler usable from any AT Protocol client
(including Bluesky's app), plus the pilot harness needed to evaluate the gate.

**Gate (from design):** bridging signals beat a chronological baseline on reciprocity and
self-report in an opt-in pilot.

**Status (2026-12-18):** the gate is open. The first run is a two-week trial with the project owner,
possibly one friend, and a few test accounts (§2.9). It tests the system and cannot pass the gate.

### 2.1 Ingest (`empathy/ingest.py`)

- Subscribe to Jetstream (plain JSON over websocket, `websockets` library) for `app.bsky.feed.post`, `app.bsky.feed.like`, `app.bsky.feed.repost`,
  `app.bsky.graph.follow`, plus `account` events.
- Write to Postgres:
  - `posts(uri, author_did, created_at, reply_parent, reply_root, langs, text_len, has_media)` — 48-hour window, GC job.
  - `interactions(actor_did, subject_uri, kind, created_at)` — likes, reposts, replies.
  - `follows(src_did, dst_did)` — kept long-term; needed for clustering and the chronological arm.
- Honour `delete` commits and inactive-account events immediately (the design's deletion rule
  applies to us as a network service).
- Persist the Jetstream cursor so restarts resume without gaps.
- As built (milestone 2): `interactions` kept 72 h (scoring window + reciprocity reply-back);
  `created_at` is Jetstream's witnessed time, not the client's forgeable `createdAt`. Cursor is
  `time_us` (works on v1 and v2 Jetstream servers and across hosts), resumed with a 5 s rewind;
  all writes are idempotent. Measured 2026-12-12: ~380 events/s (263 likes, 42 reposts, 38 posts,
  30 follows), ≈ 26M interaction rows/day — the number that sizes G7.
- Revised 2026-12-16 after the unpartitioned table reached 30 GB and its row-by-row expiry
  scanned it and stalled ingest for 14 h: `interactions` is partitioned by hour and expires by
  dropping partitions; cleanup runs in its own thread so it can never block the websocket.

### 2.2 Clustering job (`jobs/clustering.py`)

- Nightly: build an undirected weighted graph from mutual follows plus recent like/reply edges.
- Run Leiden community detection; store `user_cluster(did, cluster_id, run_id)`.
- Keep only clusters above a minimum size (e.g. 50 users); others fall in an "unclustered" bucket
  that does not count as a distinct perspective.
- Cluster assignments are internal ranking inputs only, never exposed in any API (design: signals
  never score individuals).
- As built (milestone 4, `empathy/clustering.py`): edges are repeated interactions (≥ 2 in the
  72 h window, actor → post author) plus mutual follows, so G7's seed set isn't needed yet.
  Leiden/modularity, clusters ≥ 50 users, re-run every 24 h by the `scorer` service; previous run kept.
  Scoring (`empathy/score.py`) runs the §2.3 formula in SQL every 30 min with α = 0.5, β = 50,
  k = 2, 12 h half-life, top 1000 into `feed_candidates`; endorsements are likes + reposts only
  until there is a hostility signal for replies.
- First run, 2026-12-16 (~20 h of interactions): clustering 7.5 min → 695k users in 68 clusters;
  score refresh 207 s (sequential scans forced; the default plan took > 10 min).
- Finding: v1 ranked mostly viral posts. Top posts drew 80–85% of their endorsements from one
  cluster plus ~3% spillover into small neighbouring clusters (cosine similarity ~0.37 to the
  home cluster); the geometric mean let the home rate carry the post. Also 2 likes in a 55-user
  cluster counted as a community.
- v1.1 (2026-12-16): best pair among a post's top 3 clusters, scored by the weaker rate times
  (1 − cosine similarity of the two clusters' endorsement profiles); a cluster counts only with
  ≥ 5 endorsers. Swapped 40% of the top 1000. Top posts are now big in two large, moderately
  distinct clusters (e.g. an xkcd comic, 6.5k + 5.5k). Still popularity-tilted, since any rate
  favours widely seen posts; the v2 factorisation (needs a negative signal) is the real fix.
  Review before the bridging arm is evaluated against chronological.

### 2.3 Bridging score (`empathy/score.py`)

v1, explainable and cheap:

```
for each post p in the 48-hour window:
  E_c(p)  = endorsements (like, repost, non-hostile reply) from cluster c
  N_c     = active users in cluster c (normalisation)
  r_c(p)  = (E_c(p) + α) / (N_c + β)            # smoothed endorsement rate per cluster
  bridge(p) = geometric mean of the top-k r_c(p) across distinct clusters (k = 2..3)
  score(p)  = bridge(p) * time_decay(age) * (witness_labeled ? excluded_from_ranking : 1)
```

- Geometric mean across clusters rewards posts endorsed by *several* clusters over posts loved by one.
- v2 (after pilot data): Community Notes–style matrix factorization (rating ≈ μ + i_u + i_p + f_u·f_p,
  rank by the post intercept i_p). Needs a negative signal; likes alone are positive-only, so v2
  waits for the "show less" / self-report data.
- Witness-labeled posts: excluded from engagement ranking per the design. They can still appear in
  the chronological arm and on author profiles.

### 2.4 Feed generator (`empathy/feedgen.py`)

- Flask app with two routes: `/xrpc/app.bsky.feed.describeFeedGenerator` and
  `/xrpc/app.bsky.feed.getFeedSkeleton`, plus `/.well-known/did.json` for the `did:web`.
- Service auth (`empathy/auth.py`): verify the request's JWT, checking `aud = feedgen DID`, `exp`, and
  the signature against the issuer's DID-document signing key (ES256K / ES256), with a DID-doc cache.
  Choose the JWT library at milestone 3 (must support ES256K); this is the one place a TS SDK
  would have done the work for us, so it gets tests.
- Two published feed records under the project account:
  - **Bridging** — public, the product.
  - **Pilot** — for consented pilot users only. The requester DID (from service auth) is hashed to
    an arm: `bridging` or `chronological-following`. Non-consented requesters get the bridging arm
    and are not logged.
- Ranking runs as a precomputed candidate table refreshed every few minutes; `getFeedSkeleton`
  only pages through it (cursor = score + uri), so request latency stays low.
- Serve hydration-free skeletons; Bluesky's AppView hydrates.
- As built (milestone 3): auth via the `atproto` SDK's `verify_jwt` (signature, `aud`, `exp`) plus
  our own `lxm` check. Ingest only sees follows made after it started, so on a requester's first
  call the feedgen copies their existing follow records from their PDS in the background
  (`follow_backfill`); the first page is partial until that finishes.
- Log per request for pilot users only: arm, served URIs, timestamp. Retention: end of pilot + 30 days.

### 2.5 Witness labeler (`empathy/autolabeler.py` + Ozone)

Ozone is TypeScript but runs as its upstream Docker image; we write no TS. The auto-labeler talks
to it over HTTP.


- Self-host Ozone; declare label values in the `app.bsky.labeler.service` record:
  - `witness` — severity `alert`, `blurs: media`, `defaultSetting: warn`.
  - Optionally `grief`, `graphic-violence` if no adequate third-party labeler exists.
- Paths to a `witness` label:
  1. **Author request** — the author reports their own post to the labeler with a witness reason
     (or uses the Phase 2 client); auto-labeler applies the label after a lightweight check.
  2. **Reviewer** — Ozone queue for reports from others.
- The feedgen consumes our labeler's `subscribeLabels` stream into a `labels` table (and
  optionally trusted third-party labelers) so it can exclude witness posts from ranking.
- Publish the labeling criteria (design: labeler criteria are published openly).
- As built (milestone 5, code only; not deployed, no labeler account yet): Ozone and the
  auto-labeler sit in Compose behind the `labeler` profile, Ozone with its own Postgres (on /mnt/tank on alex-server; the main database
  stays on the SSD because it is limited by random reads). The
  auto-labeler (not the feedgen) consumes the label stream. The "lightweight check" is: reporter
  is the post's author and the reason starts with "witness"; anything else waits for a reviewer.
  Each report can label once, so a reviewer's removal sticks. The criteria are the label's
  description in `scripts/publish_labeler.py`. Ranking drops a labeled post at the next score
  refresh (≤ 30 min).
  Bluesky's app hides "Report post" on your own posts (checked in its source, 2026-12-18), so
  authors ask through a form in the pilot app (`witness_requests` queue) instead.

### 2.6 Pilot app (`pilot/`)

The gate needs self-report, which Bluesky's app cannot collect. A small web app fills the gap:

- Sign in with AT Protocol OAuth, starting from Bluesky's cookbook `python-oauth-web-app` (Flask,
  confidential client); store OAuth sessions in Postgres instead of its SQLite; explicit consent screen (what is logged, retention, withdrawal).
- On consent: add the DID to `pilot_participants`, show a link to subscribe to the Pilot feed.
- Self-report: 1–2 prompts per week ("Did something in your feed help you understand someone?"
  5-point scale), delivered by email-free web push or a DM from the project account linking to
  the app. Stored keyed by a per-pilot pseudonym, not DID.
- Withdrawal deletes the participant row, pseudonym mapping and request logs.
- As built (milestone 6, `empathy/pilot.py`, deployed 2026-12-18): sign-in uses the SDK's OAuth
  client as a public client with the `atproto` scope. Tokens are revoked right after sign-in, so
  there are no OAuth sessions to store. One prompt per ISO week, shown in the app. The Pilot feed is
  `pilot` in feedgen; the arm is a hash of the DID. Consent text approved by the
  project owner 2026-12-18. Open before a real study: reminders (push or DM).
  For the pre-registration: answers of people who withdraw can't be assigned to an arm afterwards.

### 2.7 Metrics and evaluation (`jobs/metrics.py`)

| Metric | Computed from | Comparison |
| --- | --- | --- |
| Reciprocity | Replies by pilot users to posts served to them, where the author replies back within 72 h | Per arm, rate per 100 served posts |
| Depth | Reply threads ≥ 3 turns involving a pilot user | Per arm |
| Cross-cluster engagement | Share of a pilot user's interactions on posts from other clusters | Per arm |
| Self-report | Pilot app responses | Per arm, mean and distribution |

- Pre-register the analysis before the pilot starts: primary metrics (reciprocity, self-report),
  minimum pilot size and duration (power calculation once a baseline rate is known; working
  assumption 4 weeks, a few hundred participants).
- Output only per-arm aggregates; no per-user scores leave the job.
- As built (milestone 7, `empathy/metrics.py`, deployed 2026-12-18): participants' interactions
  are copied every 30 min in the jobs loop because raw ones expire after 72 h; author deletions and
  withdrawal remove the copies. `PILOT_END` closes sign-up and logging, and 30 days later everything
  about participants is deleted. Bluesky's app polls feeds with `limit=1`; those requests are not
  logged, since they would inflate the chronological arm's served count. The analysis is in
  `PREREGISTRATION.md` (draft, has open decisions).

### 2.8 Phase 1 milestones

1. `pyproject.toml` (uv), `schema.sql`, Docker Compose, CI (`ruff`, `pytest`).
2. Ingest running against live Jetstream with cursor persistence and GC.
3. Feedgen serving a chronological-following feed (proves auth, cursoring, feed records).
4. Clustering job + bridging score v1; bridging feed published publicly.
5. Ozone up, witness label declared, auto-labeler + feedgen label consumption.
6. Pilot app with OAuth, consent and self-report; arm assignment in the Pilot feed.
7. Metrics job; pre-registration drafted; two-week trial (§2.9).
8. Real study: recruit, finish and register `PREREGISTRATION.md`, run it.
9. Gate review.

### 2.9 Two-week trial

- **Real accounts** (owner, possibly a friend): read the Bridging and Chronological feeds directly and
  note what feels good, dull or wrong. These notes are opinions, not outcome data.
- **Test accounts** (two or three): cover both arms, withdrawal, and an account that follows nobody.
  Their profiles say they are test accounts, and they do not like, reply to or follow strangers.
  Check Bluesky's rules on multiple accounts first.
- **Ends** 2027-01-03 00:00 UTC (`PILOT_END` on the server); participant data is deleted 30 days later.
- **Done when:** sign-in, consent, the weekly question, the witness label and withdrawal have each
  worked; `PILOT_END` has closed sign-up; both feeds stayed usable for two weeks, with failures noted.
- No statistics: `empathy/metrics.py` hides arms under 10 people. Trial data is deleted 30 days after
  `PILOT_END` and never counts towards the real study.

---

## 3. Phase 2 — Own client and hosting (outline)

- **Client (`client/`)** — Expo app (TypeScript) on the `@atproto` SDK with OAuth. The Python
  services stay as they are; if client and services need shared types, generate them from the
  lexicons rather than introducing a monorepo.
  - Feed picker defaulting to Bridging; chronological available; no time-spent optimisation.
  - Labeler subscriptions and per-label show / blur / warn / hide applied locally.
  - Media pipeline on device: strip EXIF/GPS/device metadata before upload; optional bystander
    face blur (on-device face detection) in the witness flow.
  - Witness flow: self-label as `witness`, optional capture attestation, optional send to archive
    partner.
  - "Read before you reply" friction for replies to accounts the user does not follow.
- **Hosting** — project-run PDS (standard image).
- **Hash-match gate (`pds-gate/`)** — see open question G1; reverse proxy in front of the
  PDS that checks `com.atproto.repo.uploadBlob` media against hash lists (PhotoDNA and/or PDQ)
  before passing it through; reports matches per jurisdiction (e.g. NCMEC in the US).
- **Transparency reports** — monthly counts of matches, removals, appeals.
- **Gate:** hash-match audit passed and transparency reporting live.

## 4. Phase 3 — Encrypted circles (outline)

- Circles service on AT Protocol Spaces (alpha — re-check its API at phase start) for membership
  and access control; stores ciphertext only.
- MLS via an audited implementation (OpenMLS compiled to WASM/native, or a TS MLS library if one
  has passed review by then).
- Per-post content keys, message franking for abuse reports, key rotation on member removal.
- Metadata minimisation: padded ciphertext sizes, batched fetches.
- **Gate:** external cryptography review and a completed DPIA.

## 5. Phase 4 — Social funding (outline)

- Personhood credential verification (zero-knowledge; partner TBD).
- MACI rounds with cluster matching; payout via a payment chain or Lightning.
- On-chain data limited to salted hashes; salts held by the funding service and deletable.
- **Gate:** a personhood partner chosen and the foundation legally in place.

---

## 6. Gaps in the design to settle

| # | Phase | Gap | Proposed resolution |
| --- | --- | --- | --- |
| G1 | 2 | The design puts hash matching "at the PDS before publication", but the standard PDS has no pre-publish hook. | Reverse proxy on `uploadBlob` (no fork) — or a small PDS fork if the proxy can't see all upload paths. Decide at Phase 2 start. |
| G2 | 2 | Access to CSAM hash lists (NCMEC, IWF, PhotoDNA) requires agreements and legal entity status. | Start applications during Phase 1; it gates Phase 2. |
| G3 | 1 | The bridging gate needs self-report, which no Phase 1 component collects. | Pilot app (§2.6) added to Phase 1. |
| G4 | 3 | Keys: the core flows wrap per-post keys with the MLS group key; the keys table says the master key. | Both: per-post key wrapped once for the group (members read) and once under the author's master key (author control). State this in the design. |
| G5 | 3 | Crypto-shredding a circle post only works if members' clients have not cached the plaintext or unwrapped key. | Clients cache decrypted content only in memory or under a device key that honours deletion events; document this as a known limit alongside screenshots. |
| G6 | 1 | The witness label needs a decision path: who can apply it, and can authors self-apply? | Author self-request + reviewer queue (§2.5); publish criteria. |
| G7 | 1 | Clustering needs network-wide follow data; resource cost unknown. | Start with the follow graph of pilot users' 2-hop neighbourhood, widen if feasible. |

## 7. Immediate next steps

1. Create the Python project, `schema.sql` and Docker Compose (milestone 1).
2. Register the project account and DID for the feed generator and labeler.
3. Start CSAM hash-list access applications (G2) — long lead time.
4. Write the pilot's consent text and pre-registration draft.
