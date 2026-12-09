# Questions a buyer would ask

Each answer cites the code or `THREAT_MODEL.md`.

**Platforms.** The answers describe the code and do not depend on the platform, with one exception: stopping a timed-out task's child processes is implemented for Windows only (question 7). Commands are in `docs/OPERATIONS.md`, with Linux and Windows PowerShell 5.1 forms; check the PowerShell forms on your own machine.

## 1. What stops an agent approving its own work?

Nothing in the code. Approval is a credential, not proof that a person looked (`THREAT_MODEL.md`, residual risk 1). Approval needs the coordinator token and the matching digest (`hub/store.py:Store.approve`). The MCP tools send and approve with the same token (`hub/mcp_server.py:_call`), so an agent connected that way can call both `agent_dispatch` and `agent_approve`. The tool text tells the agent not to; that is advice, not enforcement.

If it matters, keep the coordinator token away from the agents and approve through your own client. That holds only against an agent that cannot read your environment or the database (question 6). Be clear about what that does: only the coordinator token can send (`POST /v1/dispatch`) as well as approve, and a worker token can only claim, heartbeat and complete (`hub/api.py:create_app`). An agent that holds only a worker token can therefore neither approve nor send. It can receive work and report results. Of the coordinator and worker tokens, none can send but not approve. The optional relay token can create `awaiting_approval` tasks and cannot approve. An agent that sends with `POST /v1/dispatch` needs the coordinator token, which also approves. The audit log records the approver as `coordinator` whoever held the token.

## 2. What does the gate stop, and what does it not?

It stops work that was never approved, work whose digested content changed after approval, and callers with the wrong credential. `Store.claim` takes only `queued` tasks. `Store.approve` needs the stored digest and the right state. The digest covers `workspace`, `payload`, `action_class`, `timeout_seconds`, `cost_reserved`, `target_worker`, `parent_task_id`, `priority` and `depends_on`, plus the lineage depth and any relay fields. It leaves out `idempotency_key`, `thread_id` and `correlation_id` (`hub/store.py:Store.dispatch`). Tests: `tests/test_approval_gate.py`. The README quickstart shows a wrong digest (HTTP 409) and a worker token (HTTP 403) being refused.

It does not gate everything. Reading from outside (importing shared-folder files, polling issue comments) is not gated: it creates inert or `awaiting_approval` records. Cancel requests are not gated either: they need no digest (`hub/store.py:Store.cancel`), and an allow-listed relay sender can request a cancel without approval (`hub/store.py:Store.request_relay_cancel`; `THREAT_MODEL.md`, residual risk 4). An emergency stop is not gated by a digest.

## 3. What leaves the machine?

When the hub is started with the supplied script, the broker binds to `127.0.0.1`; the code itself checks no peer address (`THREAT_MODEL.md`, trust boundary 1). The MCP entry, worker and relay client refuse a broker address that is not loopback (`hub/mcp_server.py:_broker_url`, `hub/worker.py:_url`). Three optional paths can send data out, each only after an approval: results posted to a private GitHub repository's issues (`hub/github_client.py:GitHubClient.request`, fixed host `api.github.com`), a one-shot HTTPS webhook (`hub/webhook_bridge.py:run_transaction`), and files written to a shared folder you choose (`hub/drive_bridge.py:export_approved_task`). The worker starts a local command-line tool; whatever that tool sends to its own provider is outside this code. See `THREAT_MODEL.md`, threat 2.

## 4. What is logged?

Most steps of a task write an event with who, what and when into the `events` table (`hub/store.py:Store._event`). Read a task's events with `GET /v1/logs/{id}`. Not everything leaves one. An emergency stop cancels waiting and queued tasks without writing an event for them, and the `emergency_stop` event it does write has no task id, so no task's log shows it (`hub/store.py:Store.emergency_stop`). Event data passes through `hub/security.py:redact` before it is stored; that masks known token values and common credential patterns and nothing else (see question 5). Refused calls leave no event: a wrong digest, a missing or unknown token (401) and a wrong role (403) are not recorded in the events table. The web server also logs each request's route and status code.

## 5. Can secrets end up in the log or the results?

Yes, if they are in a format the masking does not know. Known token values and common credential shapes are masked (`hub/security.py:redact`). It works on patterns, so a credential in another format passes through into the database and the results. `THREAT_MODEL.md`, residual risk 5, says so. The hub's own tokens come from the environment and are not written to the database.

## 6. Can another program on the PC use it?

Only with a token. Every route except `/health` needs one, compared in constant time (`hub/security.py:authenticate`). But anything running as the same user can read the environment or edit the database file, and there is no TLS. `THREAT_MODEL.md`, residual risk 2, calls this same-user trust.

## 7. What can the agents actually run?

The hub itself runs nothing. A separate worker starts one fixed command-line tool per task: fixed arguments, no shell, a scrubbed environment, a timeout and an output cap (`hub/adapters.py:CLIAdapter.run`). It is off until you enable it in `config.json`. It is not a sandbox: the tool runs with your account's rights (`THREAT_MODEL.md`, residual risk 3). Stopping a timed-out task kills its whole process tree only on Windows; elsewhere only the main process is killed.

## 8. What if an agent hangs or the PC restarts?

Work is never re-run on its own. A restart moves each `running` task to `interrupted` straight away (`hub/store.py:Store.recover_after_restart`). The one exception is a shared-folder export whose lease is still live (`hub/store.py:Store._preserve_external_drive_lease`), which stays `running`. A hung worker's task moves to `interrupted` only after its lease has expired and something calls claim, or at the next restart, so until then it shows `running`. The coordinator token clears an `interrupted` task with `Store.reconcile_interrupted`, which can only mark it `cancelled`. The hub offers no command that frees a `running` task directly; `docs/OPERATIONS.md` says what an operator can do instead.

## 9. Is there a kill switch?

Yes, with limits. `POST /v1/emergency-stop` cancels waiting and queued tasks, sets a cancel request on running ones, and blocks new dispatches and claims (`hub/store.py:Store.emergency_stop`). It does not kill a running worker process; the worker has to act on the request. Lift it with `POST /v1/emergency-stop?stopped=false`. It needs the coordinator token.

## 10. What does it not protect against?

Taken from `THREAT_MODEL.md`: a compromised PC or account; anyone or anything that holds the coordinator token; prompt injection into the downstream model; a worker tool that chooses to read outside its folder; bugs in the tools it calls; malicious dependencies (`requirements-lock.txt` pins exact versions but they are not hash-checked, and the README quickstart installs `requirements.txt`, which allows version ranges); use by several tenants; exposure beyond loopback. It is a single broker on a single SQLite file, with no clustering, backup tooling or tamper evidence. The full list of residual risks is in `THREAT_MODEL.md`.
