# Pre-registration: Empathy feed pilot (DRAFT, not registered)

This describes a future study, not the two-week trial in `PLAN.md` §2.9. Nobody from that trial counts
towards it, and the trial's data is deleted before it starts.

Fix every item marked **[decide]** and register this before the first participant joins.

## Question
Does a feed ranked by endorsement across communities (bridging) lead to more reciprocal conversation,
and to more self-reported understanding of others, than a chronological feed of followed accounts?

## Design
- Two arms, about 50/50, assigned by a hash of the account identifier (`pilot_arm`). Assignment is fixed.
- Participants are not told their arm, though they may guess it: one feed shows only people they follow.
- Opt-in Bluesky users, 18 or older. Recruitment channels: **[decide]**.
- Duration: 4 weeks. Start and end dates: **[decide]**.

## Primary outcomes
1. **Reciprocity**: of the distinct posts served to a participant, the number per 100 where the
   participant replied and the post's author replied back within 72 hours.
2. **Self-report**: each participant's mean answer (1-5) to the weekly question "Did something in
   your Pilot feed help you understand someone this week?"

**Decision rule.** The gate passes only if bridging is higher on *both*, each with two-sided p < 0.05.
Because both must pass, no multiple-testing correction is applied.

## Secondary outcomes (descriptive, do not affect the gate)
- **Depth**: posts per 100 served where the participant replied, was answered, and replied again within 72 hours.
- **Cross-cluster share**: share of likes, reposts and replies that go to authors in another
  community, among interactions where both accounts have one.

## Analysis
- Code: `empathy/metrics.py`. Each arm's value is a ratio of sums over participants; p-values come
  from 10,000 permutations of participants between arms.
- Run once, after the end date plus 72 hours and before the data is deleted 30 days after the end.
  No interim looks.
- Reciprocity and depth include participants served at least one post; self-report includes those
  with at least one answer. Report the number in each arm for each outcome.
- "Served" means returned by our server, not necessarily seen. The app's one-post background checks
  for new content are not counted.
- Posts and interactions deleted by their author are excluded.

## Sample size
For self-report, detecting a difference of 0.3 points at 80% power and alpha 0.05, assuming a
standard deviation of 1.1, needs about 211 participants per arm with at least one answer. The 0.3
and the 1.1 are assumptions, not measurements. Reciprocity has no known baseline, so its power is
unknown. Final target: **[decide]**.

## Known limits
- The arms differ in more than ranking: chronological shows followed accounts, bridging mostly
  strangers. Authors who already know a participant may reply back more often, which works against bridging.
- The chronological feed can be short or empty for people who follow few active accounts.
- People who leave have their data deleted and drop out of every outcome. Uneven dropout could bias
  the result, and can't be measured by arm afterwards.
- Opt-in participants do not represent all Bluesky users.
