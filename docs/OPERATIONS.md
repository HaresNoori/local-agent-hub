# Running it day to day

One broker, one PC.

**Platforms.** Linux commands are for bash and were run on Linux with Python 3.13. Windows PowerShell 5.1 forms are given next to them. They avoid `&&`, `export`, `python3` and the `curl` alias, and write JSON bodies to a file first. Check them on your own machine before you rely on them. Under the default execution policy the scripts may need `powershell -ExecutionPolicy Bypass -File scripts\start.ps1 -Approved` (and the same for the others). Paths and lists use the platform's own separators: `HUB_ALLOWED_WORKSPACE_ROOTS` is split on `os.pathsep`, which is `:` on Linux and `;` on Windows.

## Settings that matter

| Variable | What it does |
|---|---|
| `HUB_COORDINATOR_TOKEN` | The token that sends, approves, cancels and stops. Required. It is the only token that can send (`POST /v1/dispatch`). |
| `HUB_WORKER_TOKENS` | Comma-separated tokens, one per receiving agent: `worker-1`, `worker-2`, in order. |
| `HUB_ENABLE_WORKERS` | `1` switches the worker routes on. Off by default (HTTP 423). |
| `HUB_DB_PATH` | The database file. If unset, `hub.sqlite3` in the working directory (`hub/api.py:create_app`). `scripts/start.ps1` overwrites it with `state\hub.sqlite3`. |
| `HUB_ALLOWED_WORKSPACE_ROOTS` | Folders a task's `workspace` must sit inside, separated by `os.pathsep`. If unset, every dispatch is refused with `workspace_not_allowed` (`hub/store.py:Store.register_workspace`). `scripts/start.ps1` does not set it, so set it yourself first. |

Each token may make 30 requests in any 60 seconds. More gets HTTP 429 `rate_limited`. The numbers are defaults in `hub/store.py:Store`; no environment variable changes them.

## Start

**Linux.** From the repository root:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
mkdir -p state/workspaces
export HUB_COORDINATOR_TOKEN="$(.venv/bin/python -c 'import secrets; print(secrets.token_urlsafe(32))')"
export HUB_DB_PATH="$PWD/state/hub.sqlite3"
export HUB_ALLOWED_WORKSPACE_ROOTS="$PWD/state/workspaces"
nohup .venv/bin/python -m uvicorn --factory hub.api:create_app --host 127.0.0.1 --port 8765 > state/broker.log 2>&1 &
echo $! > state/broker.pid
```

Add `HUB_WORKER_TOKENS` and `HUB_ENABLE_WORKERS=1` before the last two lines if agents will claim work. Then set up the shell for the commands on this page:

```bash
export HUB=http://127.0.0.1:8765
AUTH="Authorization: Bearer $HUB_COORDINATOR_TOKEN"
curl -s --retry 10 --retry-connrefused --retry-delay 1 $HUB/health
```

**Windows (PowerShell 5.1).** From the repository root:

```powershell
scripts\install.ps1 -Approved
$bytes = New-Object byte[] 32
(New-Object System.Security.Cryptography.RNGCryptoServiceProvider).GetBytes($bytes)
$env:HUB_COORDINATOR_TOKEN = [Convert]::ToBase64String($bytes)
New-Item -ItemType Directory -Force state\workspaces | Out-Null
$env:HUB_ALLOWED_WORKSPACE_ROOTS = (Join-Path (Get-Location) "state\workspaces")
scripts\start.ps1 -Approved
$hub = "http://127.0.0.1:8765"
$headers = @{ Authorization = "Bearer $env:HUB_COORDINATOR_TOKEN" }
for ($i = 0; $i -lt 10; $i++) { try { Invoke-RestMethod -Uri "$hub/health"; break } catch { Start-Sleep -Seconds 1 } }
```

The broker takes a moment to start, so the last line tries the health call up to ten times. If it prints nothing, read `state\broker.err.log`.

`scripts/start.ps1` refuses to start without the token and without `.venv`. It starts uvicorn hidden on `127.0.0.1:8765`, the only port it offers (to use another port, start uvicorn yourself as the Linux block does), and records the process id and start time in `state\broker-process.json`. Add `-EnableWorkers` (needs `HUB_WORKER_TOKENS` and a reviewed `config.json` with `worker.enabled` true) or `-EnableRelay` (needs `HUB_RELAY_TOKEN`) only when you need them.

## Stop

**Linux.** `kill "$(cat state/broker.pid)"`. The lock files are released by the operating system when the process ends.

**Windows.** `scripts\stop.ps1 -Approved` stops only the process recorded in `state\broker-process.json`, after checking its start time matches, then removes the record.

A stop or restart moves each task that is `running` to `interrupted` the next time the broker starts, whether or not its lease had run out (`hub/store.py:Store.recover_after_restart`). The one exception is a shared-folder export whose lease is still live (`hub/store.py:Store._preserve_external_drive_lease`), which stays `running`. See "When an agent stops answering".

## Emergency stop

This cancels every task that is waiting or queued, sets a cancel request on running tasks, refuses new dispatches and claims, and leaves the broker up. Running tasks are not killed by the hub. The worker sees the request on its next heartbeat and has to stop itself.

Linux:

```bash
curl -s -X POST "$HUB/v1/emergency-stop?stopped=true" -H "$AUTH"
```

Windows (PowerShell 5.1). `scripts\emergency-stop.ps1 -Approved` makes this call, and only to port 8765. This command does the same and uses your `$hub` address:

```powershell
Invoke-RestMethod -Method Post -Uri "$hub/v1/emergency-stop?stopped=true" -Headers $headers
```

**Lift the stop.** Linux:

```bash
curl -s -X POST "$HUB/v1/emergency-stop?stopped=false" -H "$AUTH"
```

Windows (PowerShell 5.1). No script lifts the stop, so use this command:

```powershell
Invoke-RestMethod -Method Post -Uri "$hub/v1/emergency-stop?stopped=false" -Headers $headers
```

While stopped, a worker's claim returns HTTP 423 `emergency_stop`. The tasks the stop cancelled stay cancelled; lifting it does not bring them back. Running tasks keep their cancel request after the stop is lifted; they can only finish as cancelled. `GET /v1/status` shows `emergency_stop` as true or false.

What the audit log keeps. Tasks that were running get an `emergency_cancellation_requested` event. Tasks that were waiting or queued are set to `cancelled` with no cancellation event, and the `emergency_stop` event itself has no task id, so `GET /v1/logs/{id}` does not show it for any task (`hub/store.py:Store.emergency_stop`). Use `GET /v1/status` and the cancelled states as the record.

## Where state lives

| What | Where |
|---|---|
| Tasks, approvals, audit events | The SQLite file at `HUB_DB_PATH` (Windows script: `state\hub.sqlite3`). WAL mode, so `-wal` and `-shm` files can appear beside it. |
| Writer lock | `<database>.writer.lock`, beside the database. A second broker on the same file is refused (`broker_owned`). |
| Workspace lock | `.local-agent-hub.writer.lock`, inside each workspace folder. |
| Broker logs | Linux, as started above: `state/broker.log`. Windows script: `state\broker.out.log` and `state\broker.err.log`. They are web-server logs of request lines and status codes. The hub puts no tokens in URLs, so none should appear, but check before you share a log. |
| Tokens | The process environment only. They are not stored in the database. |
| Worker task folders | `private-tasks/` under the repository, one fresh folder per task. |

## Back up and restore

The database is one file, but it is live. Use SQLite's own backup call, which copes with the WAL files. The README and `THREAT_MODEL.md` say there is no tamper evidence, so a backup is a copy, not proof. Copy it somewhere else as well.

Linux, from the repository root:

```bash
.venv/bin/python -c "import sqlite3,sys; s=sqlite3.connect(sys.argv[1]); d=sqlite3.connect(sys.argv[2]); s.backup(d); d.close()" "$HUB_DB_PATH" "$HUB_DB_PATH.bak"
.venv/bin/python -c "import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute('PRAGMA integrity_check').fetchone()[0])" "$HUB_DB_PATH.bak"
```

The second command prints `ok` for a sound copy. Windows (PowerShell 5.1), from the repository root:

```powershell
$db = "state\hub.sqlite3"
.\.venv\Scripts\python.exe -c "import sqlite3,sys; s=sqlite3.connect(sys.argv[1]); d=sqlite3.connect(sys.argv[2]); s.backup(d); d.close()" $db "$($db).bak"
.\.venv\Scripts\python.exe -c "import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute('PRAGMA integrity_check').fetchone()[0])" "$($db).bak"
```

**Restore.** Stop the broker first. A crash can leave `-wal` and `-shm` files beside the database. Delete them before you put the backup in place, so that a leftover log is not applied to the restored file. Then start the broker.

```bash
rm -f "$HUB_DB_PATH-wal" "$HUB_DB_PATH-shm"
cp "$HUB_DB_PATH.bak" "$HUB_DB_PATH"
```

```powershell
$db = "state\hub.sqlite3"
Remove-Item -ErrorAction SilentlyContinue "$($db)-wal", "$($db)-shm"
Copy-Item "$($db).bak" $db -Force
```

Anything recorded after the backup is gone: tasks, approvals and results. Agents may still hold ids and digests the restored database has never seen. A task that was `running` in the backup becomes `interrupted` when the broker starts (with one exception, see "Stop").

## When an agent stops answering

The hub gives the operator less here than you might expect, so this section starts with what the code does.

**What the hub does.**

- A worker that stops renewing its lease loses the task, but the task is **not** marked `interrupted` when the lease runs out. It becomes `interrupted` only when something calls `POST /v1/worker/claim` (`hub/store.py:Store.claim`), or when the broker restarts. `Store.recover_expired_leases` exists but nothing in `hub/` calls it. Until then the task shows `running`.
- The coordinator token cannot move it. `POST /v1/reconcile/{id}` accepts only `interrupted` tasks and answers HTTP 409 `invalid_state` for a `running` one. `POST /v1/cancel/{id}` on a `running` task only sets `cancellation_requested`. The worker would have to acknowledge that, and an acknowledgement after the lease has expired is refused with `stale_lease`.
- The hub has no operator command that expires a lease early or puts a task back on the queue.
- While a task is `running` or `interrupted`, the hub gives no other task in that workspace to any worker (`Store.claim`), so a stuck task blocks its workspace until you clear it.

**Step 1: find the task.** The inbox takes a `states` filter. `lease_until` is in Unix seconds; the second command prints the current time to compare.

```bash
curl -s "$HUB/v1/inbox?states=running,interrupted" -H "$AUTH" | jq '.[] | {id, state, worker_id, lease_until, cancellation_requested}'
date +%s
```

```powershell
(Invoke-RestMethod -Uri "$hub/v1/inbox?states=running,interrupted" -Headers $headers) | Select-Object id, state, worker_id, lease_until, cancellation_requested
[int][double]((Get-Date).ToUniversalTime() - [datetime]"1970-01-01").TotalSeconds
```

**Step 2: make it `interrupted`.** There are two ways, both from the code.

*Option A: after `lease_until` has passed, make one claim call with a worker token from your `HUB_WORKER_TOKENS`.* The worker routes must be on, or the call returns HTTP 423: set `HUB_ENABLE_WORKERS=1` on Linux, or start with `scripts\start.ps1 -Approved -EnableWorkers` on Windows. The call turns every expired `running` task into `interrupted`. It also hands out the next queued task that fits that worker, if there is one, and starts a lease on it. Check `GET /v1/inbox?states=queued` first, and use a worker token that has nothing queued for it. The call returns `null` when nothing fits; the stuck task is then `interrupted`, which `GET /v1/inbox?states=running,interrupted` confirms. A claim during an emergency stop returns 423 before it looks at leases, so lift the stop first.

```bash
WORKER_TOKEN=${HUB_WORKER_TOKENS%%,*}
curl -s -X POST $HUB/v1/worker/claim -H "Authorization: Bearer $WORKER_TOKEN" -H "Content-Type: application/json" -d '{"lease_seconds":30}'
```

```powershell
$workerToken = ($env:HUB_WORKER_TOKENS -split ",")[0].Trim()
$workerHeaders = @{ Authorization = "Bearer $workerToken" }
$claimFile = Join-Path $env:TEMP "claim.json"
Set-Content -Path $claimFile -Value '{"lease_seconds":30}' -Encoding ascii
Invoke-RestMethod -Method Post -Uri "$hub/v1/worker/claim" -Headers $workerHeaders -ContentType "application/json" -InFile $claimFile
Remove-Item $claimFile
```

*Option B: restart the broker.* Each `running` task becomes `interrupted` straight away (with one exception, see "Stop"), including healthy ones whose lease has not expired. Their workers get `stale_lease` when they report.

**Step 3: clear it.** Check the worker's process by hand. Then call `POST /v1/reconcile/{id}` with the task's digest, `process_termination_confirmed` and an evidence note. The hub records your statement and does not check it. The task becomes `cancelled` and the workspace is freed. The hub never marks such a task completed.

```bash
ID=<the task id from step 1>
DIGEST=$(curl -s $HUB/v1/status/$ID -H "$AUTH" | jq -r .task_digest)
curl -s -X POST $HUB/v1/reconcile/$ID -H "$AUTH" -H "Content-Type: application/json" \
  -d "{\"task_digest\":\"$DIGEST\",\"process_termination_confirmed\":true,\"evidence_note\":\"worker process checked and gone\"}"
```

```powershell
$id = "<the task id from step 1>"
$digest = (Invoke-RestMethod -Uri "$hub/v1/status/$id" -Headers $headers).task_digest
$body = @"
{"task_digest":"$digest","process_termination_confirmed":true,"evidence_note":"worker process checked and gone"}
"@
$file = Join-Path $env:TEMP "reconcile.json"
Set-Content -Path $file -Value $body -Encoding ascii
Invoke-RestMethod -Method Post -Uri "$hub/v1/reconcile/$id" -Headers $headers -ContentType "application/json" -InFile $file
Remove-Item $file
```

Without `true` the call is refused with `termination_confirmation_required`.

**Step 4: send the work again** as a new task with a **new** idempotency key, and approve it again. The old key would return the cancelled task.

*Example.* A practice's bank-reconciliation agent (`worker-1`) is working on a client's March file and hangs. Its task shows `running` for an hour, past its `lease_until`, and reconcile refuses it. The partner checks that the agent's process is gone, makes one claim call with a worker token, sees the task become `interrupted`, reconciles it with a note, and sends the March file again under a new key.

## Rotate the approver key

There is no separate approver key. Approving uses the coordinator token, `HUB_COORDINATOR_TOKEN`. Rotating it means changing that variable everywhere it is read, and restarting the broker.

1. Make a new random token (the commands under "Start" show how).
2. Stop the broker. A `running` task will become `interrupted` on the next start (with one exception, see "Stop"), and its worker's late report will get `stale_lease`. Tasks that are `awaiting_approval` or `queued` are kept.
3. Start it with the new `HUB_COORDINATOR_TOKEN`. The old token then gets HTTP 401. On Windows, set `$env:HUB_COORDINATOR_TOKEN` and run `scripts\start.ps1 -Approved` again.
4. Update every MCP client that uses `scripts/mcp-entry.py`: they read `HUB_COORDINATOR_TOKEN` from their own environment.
5. Clear each interrupted task as in "When an agent stops answering".

Worker tokens rotate the same way, through `HUB_WORKER_TOKENS`. The position in the list is the worker's name, so keep the order, and give each worker its new token.

If you need approval to stay out of the agents' hands, do not give the agents the coordinator token. Today the MCP tools use it for both sending and approving (`hub/mcp_server.py:agent_approve`), so an agent that holds it can do both. Of the coordinator and worker tokens, none can send but not approve. The optional relay token can create `awaiting_approval` tasks and cannot approve.
