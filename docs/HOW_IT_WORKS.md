# How it works

This page follows one message from the agent that sends it to the agent that does the work. Each step names the file and function that does it.

**Platforms.** This page describes behaviour that is the same on every platform. Commands for running the hub, in Linux shell and Windows PowerShell 5.1 forms, are in `docs/OPERATIONS.md`; check the PowerShell forms on your own machine before you rely on them.

## The parts

- **Broker.** One web process (`hub/api.py:create_app`). It holds the queue in a SQLite file through `hub/store.py:Store`.
- **Coordinator token.** The credential that sends and approves. It comes from `HUB_COORDINATOR_TOKEN`. It is the only token that can use `POST /v1/dispatch` or `POST /v1/approve/{id}`; a worker token gets HTTP 403 on both.
- **Worker tokens.** One per receiving agent, from `HUB_WORKER_TOKENS`. The first is `worker-1`, the second `worker-2`. This is how the hub tells receiving agents apart. A worker token can claim, heartbeat and complete tasks and cannot send or approve.
- **Optional bridges.** A shared folder, GitHub issues and a one-shot webhook. They are off unless enabled. What they send out needs an approval first (`THREAT_MODEL.md`, threat 2).

## The flow

```
 sender (coordinator token)   broker (127.0.0.1)                  receiving agent (worker token)
                              hub/api.py + hub/store.py
      |                                                                   |
      | 1 POST /v1/dispatch                                               |
      |------------------------> Store.dispatch                           |
      |                          hash request -> task_digest              |
      |                          state = awaiting_approval                |
      |<------------ id + task_digest                                     |
      |                                                                   |
      |                          2 POST /v1/worker/claim <----------------|
      |                          Store.claim: only 'queued' tasks         |
      |                          -> null while still awaiting_approval    |
      |                                                                   |
 approval (coordinator token)                                             |
      | 3 POST /v1/approve/{id}  (same digest)                            |
      |------------------------> Store.approve                            |
      |                          digest must match, state must be         |
      |                          awaiting_approval -> state = queued      |
      |                                                                   |
      |                          4 POST /v1/worker/claim <----------------|
      |                          Store.claim: lease + epoch -> running    |
      |                                                                   |
      |                          5 POST /v1/worker/complete <-------------|
      |                          Store.complete: epoch must match         |
      |                          -> completed (or failed / cancelled)     |
      |                                                                   |
      | 6 GET /v1/logs/{id}  -> Store.logs  (events recorded for the task)|
```

## Step by step

1. **Send.** `POST /v1/dispatch` calls `hub/store.py:Store.dispatch`. It checks the limits (timeout, cost, queue depth, hop count), hashes the request into `task_digest` with `hub/store.py:digest`, stores the task as `awaiting_approval` and writes a `dispatched` event.
   - Digest covers: `workspace`, `payload`, `action_class`, `timeout_seconds`, `cost_reserved`, `target_worker`, `parent_task_id`, `priority`, `depends_on`.
   - Digest does not cover: `idempotency_key`, `thread_id`, `correlation_id`.
   - The digest also covers the lineage depth, and for relay tasks the relay source, delivery id, payload digest and sender id. The payload is hashed after `hub/security.py:redact` has masked it, so the approver sees the masked text and the digest matches that.
   - The digest is deterministic: the same content in the same workspace gives the same digest every time.
   - A repeated `idempotency_key` in the same workspace does not create a second task. If the content is the same, the hub returns the earlier task in whatever state it has reached, including a finished one, so a retry can return an old result. If the content differs, it is refused (`idempotency_conflict`). Reusing the key with a different `thread_id` or `correlation_id` is also refused.
2. **Wait.** While the task is `awaiting_approval`, `hub/store.py:Store.claim` cannot see it. It selects only `queued` tasks, so a worker gets `null`.
3. **Approve.** `POST /v1/approve/{id}` calls `hub/store.py:Store.approve`. Approval is refused unless the digest you send equals the stored digest (`digest_mismatch`, HTTP 409) and the task is still `awaiting_approval` (`invalid_state`). The route needs the coordinator role (`hub/api.py:create_app` defines the `coordinator` dependency), so a worker token gets HTTP 403.
4. **Take the work.** `Store.claim` gives a queued task to a worker under a lease. If the task named a `target_worker`, only that worker can take it. Each claim raises `lease_epoch`. A workspace with a running or interrupted task gives no other task to any worker until that one is resolved.
5. **Report.** `POST /v1/worker/complete` calls `hub/store.py:Store.complete`. It needs the same worker, the same epoch and an unexpired lease. A late or duplicate report gets `stale_lease` (HTTP 409). If the lease runs out, the task becomes `interrupted` the next time any worker calls claim, and is never put back on the queue. Until then it still shows `running`. Only a coordinator token can clear it, with `hub/store.py:Store.reconcile_interrupted`, which can only mark it `cancelled`. A broker restart also moves each `running` task to `interrupted` (`hub/store.py:Store.recover_after_restart`), whether or not its lease had expired. The one exception is a shared-folder export whose lease is still live (`hub/store.py:Store._preserve_external_drive_lease`), which stays `running`.
6. **Audit.** Most steps write a row through `hub/store.py:Store._event` into the `events` table, and `GET /v1/logs/{id}` returns the rows for one task. Not every action leaves a per-task row. An emergency stop cancels waiting and queued tasks without writing an event for them, and the `emergency_stop` event it does write has no task id, so no task's log shows it (`hub/store.py:Store.emergency_stop`). Event data passes through `hub/security.py:redact` before it is stored. Redaction masks known token values and common credential patterns. A credential in a format it does not recognise is stored as it arrived (`THREAT_MODEL.md`, residual risk 5).

## What the approval gate is

A check on a digest, made with a credential. It stops three things: work that was never approved, work whose digested content changed after approval, and a caller who does not hold the coordinator token. It does not check who is holding the token, so it is not proof that a person looked. `THREAT_MODEL.md`, residual risk 1, says the same. See the first answer in `docs/FAQ.md`.

It does not gate everything. Reading from outside (importing shared-folder files, polling issue comments) creates inert or `awaiting_approval` records. An inert record cannot run until it is promoted and approved; a task created by a relay dispatch needs approval only. Cancel requests need no digest (`hub/store.py:Store.cancel`), and an allow-listed relay sender can request a cancel without approval (`hub/store.py:Store.request_relay_cancel`, `THREAT_MODEL.md` residual risk 4). The digest leaves out `idempotency_key`, `thread_id` and `correlation_id`. Two requests that differ only in those fields have the same digest.

## Who does the work

The broker never runs anything itself. A separate worker process (`hub/worker.py:run_once`) claims tasks, then starts one fixed command-line tool through `hub/adapters.py:CLIAdapter.run`: fixed arguments, no shell, a scrubbed environment, a timeout and an output cap. Adapters are switched off in `config.example.json` and refuse to run until enabled. The quickstart in the README plays the worker by hand with `curl`, so no adapter is needed.

## Agents talking through MCP

`scripts/mcp-entry.py` starts `hub/mcp_server.py`. Its tools (`agent_send`, `agent_approve` and the rest) are thin calls to the same HTTP routes, made with the coordinator token. That is why an MCP agent can both send and approve. See `docs/FAQ.md`.

## Bridges

- Shared folder: `hub/drive_bridge.py:sync_drive_once` imports files as inert records. `hub/drive_bridge.py:export_approved_task` writes a task out only after local approval.
- GitHub issues: `hub/relay.py:parse_envelope` checks incoming comments. Results go out through `hub/relay.py:GitHubRelay.publish_one` only after `hub/store.py:Store.approve_outbox`.
- Webhook: `hub/webhook_bridge.py:run_transaction` prepares, waits for the approval digest, and sends once.
