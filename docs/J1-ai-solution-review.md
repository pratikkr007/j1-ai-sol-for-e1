# Part 3 — J1: Review of the AI-proposed E1 solution

## Proposal under review

> Add a `depends_on` list to each task. Run a scheduled function every minute
> that scans all tasks and starts any whose dependencies are `COMPLETED`.

## What is right

- It recognizes that task prerequisites must be represented explicitly.
- It prevents a dependent task from running before its prerequisites.
- A scheduler is a reasonable mechanism for finding eligible work.
- It is simple to prototype and understand.

## What is risky

1. **Embedded dependency list:** A JSON/list field is easy to serialize but gives
   weaker referential integrity, indexing, uniqueness and graph queries than a
   normalized dependency table. Cycle checks and updates become harder.
2. **Full-table polling:** Scanning every task every minute adds work as the
   task table grows and can delay newly eligible work by nearly a minute.
3. **Concurrent scans:** Two schedulers can observe the same eligible task and
   launch duplicate agents unless task claiming is atomic.
4. **Ambiguous `COMPLETED`:** PR opened, checks green, merged and accepted are
   different milestones. An open PR is not a merge, and a merge may not equal
   acceptance.
5. **Missing recovery semantics:** Failure, abandonment, retries, cycles,
   worker crashes and duplicate external side effects need explicit handling.

## Three tests required before trusting it

1. **Dependency ordering and completion policy:** B depends on A. Prove B stays
   blocked while A runs; under `MERGED`, it remains blocked after PR open and
   becomes ready only after merge; under `ACCEPTED`, it remains blocked after
   merge until explicit acceptance. Verify B's branch starts from the commit
   that satisfies the selected policy.
2. **Concurrent scheduler scans:** Make B eligible and run two workers
   concurrently. Exactly one may claim/launch B. Also prove an independent task
   cannot start while another agent holds the global execution lock.
3. **Failure/cycle handling:** Failed and abandoned A must not unlock B;
   retrying A must not bypass the policy; adding A -> B when B already depends
   on A must be rejected.

## What to keep and change

| Keep | Change |
|---|---|
| Explicit dependency modelling | Store edges in a separate relational table |
| Automated scheduler | Prefer event wake-ups plus periodic reconciliation |
| Eligibility check | Use explicit `PR_GREEN`, `MERGED`, `ACCEPTED` policies |
| Task scanning as a fallback | Atomically claim tasks and a global execution slot |
| — | Add leases, idempotency/reconciliation, cycle checks and branch lineage |

## Implemented in this codebase

- Normalized `task_dependencies` table with foreign keys and cycle detection.
- `PR_GREEN`, `MERGED` (default), and `ACCEPTED` completion policies.
- Distinct `PR_OPEN`, `MERGED`, and `ACCEPTED` task states.
- Transactional `scheduler_outbox` readiness events.
- Event wake-up entry point plus periodic reconciliation fallback.
- Atomic task claims, worker leases and strict one-agent-at-a-time lock.
- Local Git branch creation from the configured base branch's commit.
- Tests for acceptance semantics, outbox delivery/acknowledgement and event wake-up,
  alongside the original dependency, concurrency, failure and Git tests.

## Remaining production integrations

The project does not include a live Linear/Jira connector, GitHub remote/PR
operations, an agent-vendor API, or a production message broker. A hosted
deployment should use PostgreSQL, a durable outbox dispatcher, remote commit-SHA
resolution, idempotency keys and external-agent reconciliation.


### Follow-up hardening added to the prototype

- Added a leased outbox dispatcher with retry after publish failure and at-least-once delivery semantics. The publish callback must be idempotent.
- Required the current worker to own a running task before it can transition that task.
- Required an explicit green-checks attestation before moving a running task to `PR_OPEN`; a real GitHub adapter must verify the provider's required checks before supplying it.
- Changed retry so a failed task is re-evaluated against its prerequisites instead of being forced directly to `READY`.

Remaining production risks include stale external agents after lease expiry (no external fencing/cancellation integration), provider-backed PR check verification, multi-parent Git integration branches, and scale/load testing.
