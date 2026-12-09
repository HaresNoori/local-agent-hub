# local-agent-hub

A small broker that lets several local AI agents pass each other messages and work requests, and that holds each request until an approval call carrying the request's digest has been made with the coordinator token.
It is meant to listen on loopback only (the Windows start script binds `127.0.0.1`; the code itself checks no peer address) and keeps its state in one SQLite file.

## Main limits (summary)

This is a summary. The full list is in [`THREAT_MODEL.md`](../THREAT_MODEL.md#residual-risks).

- **Approval is a credential, not proof that a person looked.** An agent connected through MCP holds the same token as the approver and can approve its own work. Keep approval a separate step, with a token the agents do not hold.
- **Not approval-gated:** reading in from outside (importing shared-folder files, polling issue comments) and cancel requests. Imports and relay dispatches create inert or `awaiting_approval` records. Cancelling needs no digest, and an allow-listed relay sender can cancel a task without approval.
- **Prompt text from allow-listed relay authors is trusted.** Prompt injection into the downstream model is not addressed.
- **No sandbox.** A worker runs a local command-line tool with your account's rights.
- **Same-user trust.** Another process running as your user can read the tokens and edit the database. There is no TLS and no peer check.
- **Redaction is pattern-based.** Credential formats it does not recognise pass through.
- **No size cap on results at the API.** Only the adapter caps its output.
- **One broker, one SQLite file.** No clustering, no backup tooling, no tamper evidence.
- Not for shared or multi-tenant use, and not for exposure beyond loopback.

Three more points (emergency stop at claim time, webhook specifics, shared-folder sync is not a lock) are in the full list.

## Quickstart

This sends one message between two agents and shows what the hub refuses along the way. The bash form needs Python 3.11 or later, `curl` and `jq`. Run it from the repository root, in one shell, so the variables carry from block to block.

**Platforms.** The quickstart has a bash form, run on Linux with Python 3.13, and a Windows PowerShell 5.1 form, run on Windows 11 under Windows PowerShell 5.1 with Python 3.14. Windows day-to-day commands are in `docs/OPERATIONS.md`.

The names `agent-a` and `agent-b` are labels. The hub has no registration step. An agent is a bearer token: the first entry in `HUB_WORKER_TOKENS` is `worker-1`, the second is `worker-2`, and a message is addressed to an agent with `target_worker`. Only the coordinator token can send (`/v1/dispatch`) and approve. Worker tokens can claim, heartbeat and complete tasks, and nothing else. So in this walkthrough "agent-a sends" means "whoever holds the coordinator token sends". The tokens below are demo values; use random ones for anything real.

**1. Install and start the hub.** Everything goes in a temporary folder, so the repository stays clean. This installs `requirements.txt`, which allows version ranges, so you get the newest versions it permits. (`requirements-lock.txt` has exact versions; see the note after step 6.)

```bash
DEMO=$(mktemp -d)
python3 -m venv "$DEMO/venv"
"$DEMO/venv/bin/pip" install -q -r requirements.txt
mkdir -p "$DEMO/workspaces/practice"
export HUB_COORDINATOR_TOKEN=coord-demo-token-0001
export HUB_WORKER_TOKENS=worker-token-aaaa,worker-token-bbbb
export HUB_ENABLE_WORKERS=1
export HUB_DB_PATH="$DEMO/hub.sqlite3"
export HUB_ALLOWED_WORKSPACE_ROOTS="$DEMO/workspaces"
"$DEMO/venv/bin/python" -m uvicorn --factory hub.api:create_app --host 127.0.0.1 --port 8765 --log-level warning &
HUB_PID=$!
export HUB=http://127.0.0.1:8765
curl -s --retry 10 --retry-connrefused --retry-delay 1 $HUB/health
```

```text
{"ok":true,"worker_execution_enabled":true,"relay_enabled":false}
```

**2. Send one message from agent-a to agent-b.** It is stored, not delivered:

```bash
WS="$DEMO/workspaces/practice"
curl -s -X POST $HUB/v1/dispatch -H "Authorization: Bearer $HUB_COORDINATOR_TOKEN" -H "Content-Type: application/json" \
  -d "{\"workspace\":\"$WS\",\"idempotency_key\":\"qs-1\",\"target_worker\":\"worker-2\",\"action_class\":\"message\",\"payload\":{\"kind\":\"message\",\"text\":\"Client file is ready for review.\"}}" \
  | tee "$DEMO/msg.json" | jq '{id, state, target_worker, task_digest}'
ID=$(jq -r .id "$DEMO/msg.json"); DIGEST=$(jq -r .task_digest "$DEMO/msg.json")
```

```text
{
  "id": "69dae707-27f1-49b0-bf45-4093de49c503",
  "state": "awaiting_approval",
  "target_worker": "worker-2",
  "task_digest": "c694b71aabf0c8751de5035c7552f4d6592ab9d5c025c279dd9cad2354499e4d"
}
```

The id is random and differs on every run. The digest is a hash of the request, so the same content sent from the same workspace path always gives the same digest. Yours will differ here because the temporary folder name differs. Sending the same idempotency key again with the same content does not create a second task: the hub returns the earlier task, whatever state it has reached. The same key with different content is refused with HTTP 409 `idempotency_conflict` (see `docs/HOW_IT_WORKS.md`).

**3. See the refusals.** agent-b asks for work before approval and gets nothing. A wrong digest is refused. A worker token cannot approve and cannot send:

```bash
curl -s -X POST $HUB/v1/worker/claim -H "Authorization: Bearer worker-token-bbbb" -H "Content-Type: application/json" -d '{"lease_seconds":30}'; echo
curl -s -w ' (HTTP %{http_code})\n' -X POST $HUB/v1/approve/$ID -H "Authorization: Bearer $HUB_COORDINATOR_TOKEN" -H "Content-Type: application/json" \
  -d '{"task_digest":"0000000000000000000000000000000000000000000000000000000000000000"}'
curl -s -w ' (HTTP %{http_code})\n' -X POST $HUB/v1/approve/$ID -H "Authorization: Bearer worker-token-bbbb" -H "Content-Type: application/json" -d "{\"task_digest\":\"$DIGEST\"}"
curl -s -w ' (HTTP %{http_code})\n' -X POST $HUB/v1/dispatch -H "Authorization: Bearer worker-token-aaaa" -H "Content-Type: application/json" \
  -d "{\"workspace\":\"$WS\",\"idempotency_key\":\"qs-2\",\"action_class\":\"message\",\"payload\":{\"kind\":\"message\",\"text\":\"Sent with a worker token.\"}}"
```

```text
null
{"detail":{"error":"digest_mismatch","detail":"Approval digest does not match immutable task"}} (HTTP 409)
{"detail":"Coordinator role required"} (HTTP 403)
{"detail":"Coordinator role required"} (HTTP 403)
```

`null` means nothing was handed over.

**4. Approve the exact content, then let agent-b take it.** The approval call carries the digest from step 2. The coordinator token makes the call. The hub does not check who is holding it.

```bash
curl -s -X POST $HUB/v1/approve/$ID -H "Authorization: Bearer $HUB_COORDINATOR_TOKEN" -H "Content-Type: application/json" \
  -d "{\"task_digest\":\"$DIGEST\",\"note\":\"read and agreed\"}" | jq '{state, approved_by, approval_note}'
curl -s -X POST $HUB/v1/worker/claim -H "Authorization: Bearer worker-token-aaaa" -H "Content-Type: application/json" -d '{"lease_seconds":300}'; echo
curl -s -X POST $HUB/v1/worker/claim -H "Authorization: Bearer worker-token-bbbb" -H "Content-Type: application/json" -d '{"lease_seconds":300}' | tee "$DEMO/claim.json" | jq '{state, worker_id, lease_epoch}'
```

```text
{
  "state": "queued",
  "approved_by": "coordinator",
  "approval_note": "read and agreed"
}
null
{
  "state": "running",
  "worker_id": "worker-2",
  "lease_epoch": 1
}
```

agent-a's own token gets `null`: the task is addressed to `worker-2`. The claim asks for a 300-second lease, the longest the hub grants (`hub/store.py:Store.claim`), so you can pause before step 5. A report made after the lease ends gets `stale_lease`.

**5. Report the result and read the audit log:**

```bash
curl -s -X POST $HUB/v1/worker/complete -H "Authorization: Bearer worker-token-bbbb" -H "Content-Type: application/json" \
  -d "{\"task_id\":\"$ID\",\"worker_id\":\"worker-2\",\"lease_epoch\":$(jq .lease_epoch "$DEMO/claim.json"),\"result\":{\"text\":\"Reviewed.\"}}" | jq '{state, result}'
curl -s $HUB/v1/logs/$ID -H "Authorization: Bearer $HUB_COORDINATOR_TOKEN" | jq -c '[.[] | {actor, event}]'
```

```text
{
  "state": "completed",
  "result": {
    "text": "Reviewed."
  }
}
[{"actor":"coordinator","event":"dispatched"},{"actor":"coordinator","event":"approved"},{"actor":"worker-2","event":"claimed"},{"actor":"worker-2","event":"completed"}]
```

The log names the sender and the approver both as `coordinator`, because the same token did both. It cannot show whether a person or an agent approved. See `docs/FAQ.md`.

**6. Stop the hub and clean up.**

```bash
kill $HUB_PID
rm -rf "$DEMO"
unset DEMO HUB_PID HUB HUB_COORDINATOR_TOKEN HUB_WORKER_TOKENS HUB_ENABLE_WORKERS HUB_DB_PATH HUB_ALLOWED_WORKSPACE_ROOTS WS ID DIGEST
```

After these steps `git status` shows no new files in the repository.

### Windows PowerShell 5.1

The same six steps, with the same requests in the same order. This form needs Python 3.11 or later and nothing else: no `curl`, no `jq`. Run it from the repository root, in one PowerShell window, so the variables carry from block to block. If `python` is not found, use `py -3` in its place. To use another port, change `$port` in step 1.
**1. Install and start the hub.** Everything goes in a temporary folder, and the tokens are made fresh in your session:

```powershell
$ProgressPreference = "SilentlyContinue"
$port = 8791
$demo = Join-Path ([System.IO.Path]::GetTempPath()) ("hub-quickstart-" + [guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Force $demo | Out-Null
python -m venv (Join-Path $demo "venv")
$py = Join-Path $demo "venv\Scripts\python.exe"
& $py -m pip install -q --disable-pip-version-check -r requirements.txt
$ws = Join-Path (Join-Path $demo "workspaces") "practice"
New-Item -ItemType Directory -Force $ws | Out-Null
function New-Token {
    $bytes = New-Object byte[] 24
    (New-Object System.Security.Cryptography.RNGCryptoServiceProvider).GetBytes($bytes)
    return ([BitConverter]::ToString($bytes) -replace "-", "").ToLower()
}
$coordToken = "coord-" + (New-Token)
$tokenA = "worker-a-" + (New-Token)
$tokenB = "worker-b-" + (New-Token)
$env:HUB_COORDINATOR_TOKEN = $coordToken
$env:HUB_WORKER_TOKENS = "$tokenA,$tokenB"
$env:HUB_ENABLE_WORKERS = "1"
$env:HUB_DB_PATH = Join-Path $demo "hub.sqlite3"
$env:HUB_ALLOWED_WORKSPACE_ROOTS = Split-Path $ws -Parent
$hubProc = Start-Process -FilePath $py -ArgumentList @("-m", "uvicorn", "--factory", "hub.api:create_app", "--host", "127.0.0.1", "--port", "$port", "--log-level", "warning") -PassThru -WindowStyle Hidden -RedirectStandardOutput (Join-Path $demo "broker.out.log") -RedirectStandardError (Join-Path $demo "broker.err.log")
$hub = "http://127.0.0.1:$port"
$headers = @{ Authorization = "Bearer $coordToken" }
$headersA = @{ Authorization = "Bearer $tokenA" }
$headersB = @{ Authorization = "Bearer $tokenB" }
$file = Join-Path $demo "body.json"
function Read-Refusal {
    $code = [int]$Error[0].Exception.Response.StatusCode
    $text = $Error[0].ErrorDetails.Message
    if (-not $text) { $text = (New-Object System.IO.StreamReader($Error[0].Exception.Response.GetResponseStream())).ReadToEnd() }
    "$($text | ConvertFrom-Json | ConvertTo-Json -Compress -Depth 5) (HTTP $code)"
}
for ($i = 0; $i -lt 10; $i++) { try { Invoke-RestMethod -Uri "$hub/health"; break } catch { Start-Sleep -Seconds 1 } }
```

```text
  ok worker_execution_enabled relay_enabled
  -- ------------------------ -------------
True                     True         False
```

The broker takes a moment to start, so the last line tries the health call up to ten times. If it prints nothing, read `broker.err.log` in the temporary folder (`$demo`).
**2. Send one message from agent-a to agent-b.** It is stored, not delivered:

```powershell
$wsJson = $ws.Replace("\", "\\")
$body = @"
{"workspace":"$wsJson","idempotency_key":"qs-1","target_worker":"worker-2","action_class":"message","payload":{"kind":"message","text":"Client file is ready for review."}}
"@
Set-Content -Path $file -Value $body -Encoding ascii
$msg = Invoke-RestMethod -Method Post -Uri "$hub/v1/dispatch" -Headers $headers -ContentType "application/json" -InFile $file
$msg | Select-Object id, state, target_worker, task_digest | Format-List
$id = $msg.id
$digest = $msg.task_digest
```

```text
id            : b431b5c4-2075-4e93-bb58-56631b566512
state         : awaiting_approval
target_worker : worker-2
task_digest   : eaaa6bc24982ce59ff3e5ab8f7816e0d06b4f12a6fe18d9ee7f335ddce560591
```

The id is random and differs on every run, and the digest differs because the temporary folder name differs.

**3. See the refusals.** agent-b asks for work before approval and gets nothing. A wrong digest is refused. A worker token cannot approve and cannot send:

```powershell
Set-Content -Path $file -Value '{"lease_seconds":30}' -Encoding ascii
$r = Invoke-RestMethod -Method Post -Uri "$hub/v1/worker/claim" -Headers $headersB -ContentType "application/json" -InFile $file
if ($null -eq $r) { "null" } else { $r }
$zeros = "0" * 64
$body = @"
{"task_digest":"$zeros"}
"@
Set-Content -Path $file -Value $body -Encoding ascii
try { Invoke-RestMethod -Method Post -Uri "$hub/v1/approve/$id" -Headers $headers -ContentType "application/json" -InFile $file } catch { Read-Refusal }
$body = @"
{"task_digest":"$digest"}
"@
Set-Content -Path $file -Value $body -Encoding ascii
try { Invoke-RestMethod -Method Post -Uri "$hub/v1/approve/$id" -Headers $headersB -ContentType "application/json" -InFile $file } catch { Read-Refusal }
$body = @"
{"workspace":"$wsJson","idempotency_key":"qs-2","action_class":"message","payload":{"kind":"message","text":"Sent with a worker token."}}
"@
Set-Content -Path $file -Value $body -Encoding ascii
try { Invoke-RestMethod -Method Post -Uri "$hub/v1/dispatch" -Headers $headersA -ContentType "application/json" -InFile $file } catch { Read-Refusal }
```

```text
null
{"detail":{"error":"digest_mismatch","detail":"Approval digest does not match immutable task"}} (HTTP 409)
{"detail":"Coordinator role required"} (HTTP 403)
{"detail":"Coordinator role required"} (HTTP 403)
```

`null` means nothing was handed over.

**4. Approve the exact content, then let agent-b take it.** The approval call carries the digest from step 2. The coordinator token makes the call. The hub does not check who is holding it.

```powershell
$body = @"
{"task_digest":"$digest","note":"read and agreed"}
"@
Set-Content -Path $file -Value $body -Encoding ascii
(Invoke-RestMethod -Method Post -Uri "$hub/v1/approve/$id" -Headers $headers -ContentType "application/json" -InFile $file) | Select-Object state, approved_by, approval_note | Format-List
Set-Content -Path $file -Value '{"lease_seconds":300}' -Encoding ascii
$r = Invoke-RestMethod -Method Post -Uri "$hub/v1/worker/claim" -Headers $headersA -ContentType "application/json" -InFile $file
if ($null -eq $r) { "null" } else { $r }
$claim = Invoke-RestMethod -Method Post -Uri "$hub/v1/worker/claim" -Headers $headersB -ContentType "application/json" -InFile $file
$claim | Select-Object state, worker_id, lease_epoch | Format-List
```

```text
state         : queued
approved_by   : coordinator
approval_note : read and agreed

null

state       : running
worker_id   : worker-2
lease_epoch : 1
```

agent-a's own token gets `null`: the task is addressed to `worker-2`. The claim asks for a 300-second lease, as in the bash form, so you can pause before step 5.

**5. Report the result and read the audit log:**

```powershell
$body = @"
{"task_id":"$id","worker_id":"worker-2","lease_epoch":$($claim.lease_epoch),"result":{"text":"Reviewed."}}
"@
Set-Content -Path $file -Value $body -Encoding ascii
(Invoke-RestMethod -Method Post -Uri "$hub/v1/worker/complete" -Headers $headersB -ContentType "application/json" -InFile $file) | Select-Object state, @{ Name = "result_text"; Expression = { $_.result.text } } | Format-List
(Invoke-RestMethod -Uri "$hub/v1/logs/$id" -Headers $headers) | Select-Object actor, event | Format-Table
```

```text
state       : completed
result_text : Reviewed.

actor       event
-----       -----
coordinator dispatched
coordinator approved
worker-2    claimed
worker-2    completed
```

**6. Stop the hub and clean up.** This stops only the process step 1 started, by its process id, and deletes the temporary folder:

```powershell
Stop-Process -Id $hubProc.Id
Wait-Process -Id $hubProc.Id -Timeout 10 -ErrorAction SilentlyContinue
Start-Sleep -Seconds 1
Remove-Item -Recurse -Force $demo
foreach ($name in "HUB_COORDINATOR_TOKEN", "HUB_WORKER_TOKENS", "HUB_ENABLE_WORKERS", "HUB_DB_PATH", "HUB_ALLOWED_WORKSPACE_ROOTS") { Remove-Item "Env:$name" }
```

After these steps `git status` shows no new files in the repository.

**Exact versions.** `requirements-lock.txt` pins every dependency, but its `pywin32==312` line has no platform marker and cannot be installed on Linux. On Linux, drop that line into a temporary copy and install from that:

```bash
LOCK=$(mktemp)
grep -vi '^pywin32' requirements-lock.txt > "$LOCK"
python3 -m venv "${TMPDIR:-/tmp}/hub-lock-venv"
"${TMPDIR:-/tmp}/hub-lock-venv/bin/pip" install -r "$LOCK"
rm "$LOCK"
```

More: `docs/HOW_IT_WORKS.md` (message flow and the approval gate), `docs/OPERATIONS.md` (running it day to day), `docs/FAQ.md` (questions a buyer would ask).

## Architecture

```
 agent-a / agent-b             approver (coordinator token)
 (MCP stdio server) --HTTP--> broker (FastAPI + SQLite, 127.0.0.1) <--HTTP-- worker
                                 |                                         (adapter subprocess)
                                 +-- optional shared-folder bridge ("drive")
                                 +-- optional issue-based relay ("github")
                                 +-- optional one-shot webhook bridge
```

| Module | Role |
|---|---|
| `hub/store.py` | SQLite state machine: tasks, approvals, leases, logs, handovers, emergency stop |
| `hub/api.py` | FastAPI app, bearer-token auth, role separation (coordinator, worker, relay) |
| `hub/mcp_server.py` | MCP stdio server exposing the broker as tools |
| `hub/worker.py`, `hub/adapters.py` | Worker loop and CLI adapters with a scrubbed environment and output caps |
| `hub/drive_bridge.py` | Untrusted file-based message exchange through a shared folder |
| `hub/relay.py`, `hub/github_client.py` | Optional relay via a private repository's issues; outbound delivery needs approval |
| `hub/webhook_bridge.py` | One-shot, approval-gated outbound webhook; the connection is pinned to the validated public address from a single DNS lookup |
| `hub/security.py` | Token comparison, fingerprints, secret redaction |

## Windows scripts

The PowerShell scripts below are the supplied way to run the same broker on Windows. Day-to-day commands for Windows PowerShell 5.1 and for Linux are in `docs/OPERATIONS.md`. Requires Python 3.11 or later.

```powershell
scripts\install.ps1 -Approved                  # creates .venv, installs requirements.txt
$env:HUB_COORDINATOR_TOKEN = "<random token>"  # never commit real tokens
scripts\start.ps1 -Approved                    # serves on 127.0.0.1:8765
scripts\stop.ps1 -Approved
```

Exact versions are in `requirements-lock.txt`, which `install.ps1` does not use (it installs `requirements.txt`). `start.ps1` always keeps the database in `state\hub.sqlite3`: it sets `HUB_DB_PATH` itself, replacing any value you set. If the app is started some other way and `HUB_DB_PATH` is unset, it falls back to `./hub.sqlite3` in the working directory. `start.ps1` does not set `HUB_ALLOWED_WORKSPACE_ROOTS`; set it in the same session first, or every dispatch is refused with `workspace_not_allowed`. Copy `config.example.json` to `config.json` and review
it before enabling workers.

Point an MCP client at `scripts/mcp-entry.py` (stdio). It talks to the broker at `HUB_BROKER_URL`
(default `http://127.0.0.1:8765`).

## MCP tools

| Tool | Purpose |
|---|---|
| `agent_send`, `agent_dispatch` | Submit a message or a work task (idempotency key required) |
| `agent_status`, `agent_result`, `agent_logs` | Inspect tasks |
| `agent_inbox`, `agent_thread` | Read messages and threads |
| `agent_approve` | Approve a task by its digest |
| `agent_cancel`, `agent_reconcile_interrupted`, `agent_handover` | Task lifecycle controls |
| `agent_emergency_stop` | Halt all claiming |
| `agent_outbox`, `agent_approve_relay_delivery`, `agent_abandon_relay_delivery` | Relay delivery review |
| `agent_drive_sync`, `agent_drive_status`, `agent_drive_messages`, `agent_drive_promote`, `agent_drive_export` | Shared-folder bridge |

## HTTP API (summary)

| Group | Endpoints |
|---|---|
| Health and status | `GET /health`, `GET /v1/status[/{task_id}]`, `GET /v1/logs/{task_id}` |
| Tasks | `POST /v1/dispatch`, `GET /v1/inbox`, `GET /v1/thread/{id}`, `POST /v1/approve/{id}`, `/v1/cancel/{id}`, `/v1/reconcile/{id}`, `/v1/handover/{id}`, `/v1/emergency-stop` |
| Worker | `POST /v1/worker/claim`, `/v1/worker/heartbeat`, `/v1/worker/complete` |
| Shared folder | `/v1/drive/*` (sync, status, messages, promote, export, cancel) |
| Relay | `/v1/relay/*` (dispatch, tasks, outbox claim, approve, abandon, complete, heartbeat) |

Drive and relay endpoints are off unless enabled with `HUB_ENABLE_DRIVE` / `HUB_ENABLE_RELAY`.

## Security model

- **Loopback only.** The start script binds `127.0.0.1`; the server itself checks no peer address. The MCP entry, the worker and the relay client refuse non-loopback broker URLs.
- **Approval gate.** Task content is hashed. A task runs only after the coordinator credential submits the matching digest. The credential is not proof of a human: an MCP client holds it, so keep approval a separate step you perform. Messages from outside (shared folder, relay) are stored as untrusted data. Imports create inert records, which must be promoted and approved before they run; relay dispatches create `awaiting_approval` tasks, which need approval only.
- **Separate tokens.** Coordinator, worker and relay credentials are distinct environment variables, are not stored in the database, and known token values and common credential patterns are masked in payloads, results, errors, notes and event data. The masking is pattern-based, so a credential in a format it does not recognise passes through.
- **Restricted workers.** Adapters run a fixed command line, in a fresh directory under the package's task root, with a scrubbed environment, a timeout and an output cap. Workspace paths are checked against an allow-list at dispatch but are not used as working directories. Provider keys pass only through an explicit allow-list.
- **Fail closed.** Unconfigured adapters refuse to run; an emergency stop blocks new claims.

This is a local coordination tool, not a hardened multi-tenant service. Do not expose it beyond loopback.

## Tests

Windows (PowerShell, from the repository root, after `scripts\install.ps1 -Approved`):

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
.\.venv\Scripts\python.exe -m unittest discover -s tests
```

Linux (the lock file's `pywin32` line cannot be installed there, so leave it out; the second command runs the tests):

```bash
python3 -m venv "${TMPDIR:-/tmp}/hub-test-venv"
grep -vi '^pywin32' requirements-lock.txt | "${TMPDIR:-/tmp}/hub-test-venv/bin/pip" install -r /dev/stdin
"${TMPDIR:-/tmp}/hub-test-venv/bin/python" -m unittest discover -s tests
```

One test, `test_mcp.MCPAPITests.test_actual_mcp_stdio_initialize_and_tool_list`, starts `python.exe` and therefore errors on Linux, and one test is skipped there because it covers Windows process-tree behaviour.

They use in-process test clients and temporary-directory databases only. They bind no
ports, need no running broker, and use fakes for GitHub, the shared folder and the webhook (the
`127.0.0.1:8765` strings in tests are inert configuration values). `tests/test_refusals.py`,
`tests/test_approval_gate.py` and `tests/test_webhook_pinning.py` cover refusal and edge paths.
`tests/test_packaging.py` checks statically that the Python 3.11 minimum matches `pyproject.toml`
and that the source parses with the 3.11 grammar; it does not run the suite on 3.11.

## Examples

Both run in process against a temporary database, with no server and no network:

```
python examples/submit_approve_complete.py   # submit, approve, claim, complete
python examples/refused_unapproved.py        # unapproved claim, bad digest, wrong role, no token, stop
```

`python scripts/privacy_check.py <denylist-file>` scans the tree (contents and file names) for
terms listed one per line in a file you supply. No denylist is stored in the repository.

## Limitations

- Windows-oriented: the supplied scripts are PowerShell, and process-tree termination is implemented for Windows only (elsewhere only the root process of a timed-out task is killed).
- Adapters are thin wrappers around example CLIs; `agent-d` is a placeholder that always refuses.
- Single broker, single SQLite file, no clustering.
- The webhook bridge reads replies only from the folder named in `HUB_WEBHOOK_INBOX_ROOT`. If that is unset, the bridge refuses to run.
- Early (0.1.0) design with no stability guarantees.

## License

MIT, see `LICENSE`.
