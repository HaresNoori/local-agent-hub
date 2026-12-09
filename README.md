# local-agent-hub

**Let several local AI agents hand each other work, with a person approving each request before it runs.**

## Who it is for

- People running more than one AI agent on a single PC who want them to coordinate.
- Small teams that want a human sign-off step between agents.
- Engineers connecting agents to a shared hand-off point through MCP or HTTP.

## What you get

- One place on your own machine where agents leave messages and work requests.
- Requests held until an approval is given for that exact request.
- A single local database holding the task history.
- MCP tools and an HTTP API for connecting agents.
- Start and stop scripts for Windows.

## Proof

A test replays the documented walkthrough against the code (`tests/test_docs.py`), so the quickstart is checked rather than assumed. The health check in the quick start below returns:

```
{"ok":true,"worker_execution_enabled":false,"relay_enabled":false}
```

## Quick start

```bash
python3 -m venv .venv && .venv/bin/pip install -q -r requirements.txt
export HUB_COORDINATOR_TOKEN=coord-demo-token-0001
export HUB_WORKER_TOKENS=worker-token-aaaa,worker-token-bbbb
export HUB_DB_PATH=/tmp/hub.sqlite3
.venv/bin/python -m uvicorn --factory hub.api:create_app --host 127.0.0.1 --port 8791 --log-level warning &
curl -s --retry 10 --retry-connrefused --retry-delay 1 http://127.0.0.1:8791/health
```

A Windows PowerShell form of the same steps is in docs/USAGE.md.

Python 3.11 or later, and `curl`. The step-by-step walkthrough that sends and approves a message, the Windows scripts and the tests are in [`docs/USAGE.md`](docs/USAGE.md).

## Work with us

MinEx Associates (https://minex.org) or Hares Noori, Mining Specialist (https://haresnoori.github.io).

## Licence

MIT, see `LICENSE`. Security notes are in [`THREAT_MODEL.md`](THREAT_MODEL.md).
