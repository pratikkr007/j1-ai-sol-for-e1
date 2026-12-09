# E1 — Dependency-aware sequential agent runner

Standalone reference implementation for dependency-aware coding-agent execution.

## Run locally

Python 3.10+ and Git are required for the full test suite.

```bash
python -m pip install -e .
python -m unittest discover -s tests -v
python -m e1_runner.demo
```

## J1 review: why the naive scheduled scan is insufficient

The naive proposal (`depends_on` embedded in each task plus a one-minute scan for
`COMPLETED`) is a useful starting point, but it does not define completion,
protect concurrent scheduler scans, or scale efficiently. This implementation
uses normalized dependency edges, explicit completion policies, transactional
readiness events, atomic task claims, leases, and a global agent lock.

### Dependency representation

Task relationships live in `task_dependencies`, not a JSON/list column. This
provides foreign keys, uniqueness, indexed reverse lookups and transactional
cycle validation. A ticketing connector can synchronize Linear/Jira links into
this table without making the scheduler depend on ticket-provider availability.

### Completion semantics

The dependent task selects the policy used to decide when its prerequisites
satisfy the dependency:

- `PR_GREEN`: prerequisite PR checks have passed and the integration records
  the prerequisite as `pr_open` (or later `merged`/`accepted`).
- `MERGED` (default): prerequisite must be merged. This is the safer default.
- `ACCEPTED`: prerequisite must be explicitly accepted after merge.

The state machine distinguishes `PR_OPEN`, `MERGED`, and `ACCEPTED`; a PR being
opened is not silently treated as a merge or acceptance. A production
Git-provider integration must only set `PR_OPEN` after required checks are
green, and an authorized reviewer/system must explicitly record acceptance.

### Event-driven scheduling and reconciliation

When a task state transition makes dependents eligible, readiness promotion
and insertion of `task.ready` records into `scheduler_outbox` happen in the
same SQLite transaction. `OutboxDispatcher` leases pending events, invokes a publisher callback, and
acknowledges successful delivery. Failed deliveries are released for retry;
expired leases can be reclaimed. Delivery is at-least-once, so the publisher
must be idempotent. `Scheduler.on_task_state_changed()` is the event/webhook
wake-up entry point.

`refresh_ready()` / `Scheduler.run_one()` provide periodic reconciliation as a
safety net for missed notifications and state drift. This is not a full
message-broker implementation; a hosted deployment should run a durable
outbox dispatcher and monitor undelivered events.

### Branch lineage

`GitBranchPreparer` creates/switches a real local Git branch from the configured
base branch's current commit before invoking the agent. For a single
prerequisite, the child's base branch is set to the parent's branch. A
multi-parent task is deliberately not assigned an arbitrary parent branch:
the integration must create an integration branch containing all required
prerequisite commits.

The adapter operates on a local checkout; pushing to GitHub, creating PRs and
resolving provider commit SHAs require a Git-hosting adapter.

### Concurrency and failure handling

A database transaction atomically claims the task and singleton
`agent_execution_lock`, so two scheduler workers cannot launch two agents at
once, including for independent ready tasks. Worker leases support recovery
after a worker disappears. Failed or abandoned prerequisites do not unlock
children; retrying a failed task does not bypass its dependency graph.

A worker must own the current task lease to transition a running task, and
`PR_OPEN` requires an explicit green-checks attestation. Retrying a failed task
returns it to blocked/readiness evaluation rather than forcing it directly to
ready. The database lock prevents duplicate active claims, not exactly-once
external side effects. Lease expiry still cannot fence an already-running
external agent process: a production adapter must use provider idempotency keys,
reconcile external agent state, and cancel or fence stale executions.
For multi-host production, replace SQLite with PostgreSQL transactions/row
locking and a durable event transport.

## Tests

The unit suite covers dependency ordering, PR-green/merged/accepted semantics,
failure and abandonment, cycle rejection, duplicate worker claims, strict
global sequential execution, readiness outbox dispatch/retry, event-triggered wake-up,
explicit PR-check attestation, retry dependency safety, local Git branch
ancestry and lease ownership.

## Production integration gaps

This is a tested orchestration core, not a hosted platform. It does not include
a Linear/Jira connector, remote GitHub operations, a coding-agent vendor API,
a web API or a production message broker. Those integrations should update
task state through the same validated state machine and use idempotent external
operations.
