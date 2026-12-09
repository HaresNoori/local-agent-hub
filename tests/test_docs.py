"""The documentation must keep matching the code.

Part one reads the documents and checks them against the code: the routes, methods, query
parameters, environment variables, files, functions and links they name. Part two replays the
walkthrough in docs/USAGE.md in process, using the tokens, target and printed results it
contains. Part three checks the behaviours the documents state about the digest, idempotency,
restarts, leases, the emergency stop, redaction and rate limits. Nothing here binds a port.
"""
from __future__ import annotations

import ast
import inspect
import os
import re
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from hub.api import create_app
from hub.security import authenticate, redact
from hub.store import HubError, Store

ROOT = Path(__file__).resolve().parents[1]
OWN_DOCS = [ROOT / "README.md"] + sorted((ROOT / "docs").glob("*.md"))
DOC_FILES = OWN_DOCS + [ROOT / "THREAT_MODEL.md"]

# `path/to/file.py:Name.attr` or `file.py::Class::test`, with or without a folder.
CITATION = re.compile(r"`?((?:[A-Za-z_][\w-]*/)*[A-Za-z_][\w-]*\.py)(:{1,2})([A-Za-z_]\w*(?:(?:\.|::)[A-Za-z_]\w*)*)`?")
FILE_REF = re.compile(r"`((?:hub|tests|scripts|docs|examples)/[\w./-]+\.(?:py|ps1|md|json|txt))`")
SCRIPT_REF = re.compile(r"scripts\\([\w.-]+\.ps1)")


def text_of(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def find_file(name: str) -> Path | None:
    direct = ROOT / name
    if direct.is_file():
        return direct
    if "/" not in name:
        for folder in ("hub", "tests", "scripts", "examples"):
            if (ROOT / folder / name).is_file():
                return ROOT / folder / name
    return None


def defines(tree: ast.AST, dotted: str) -> bool:
    """True if a function or class with this dotted path is defined in the module."""
    node = tree
    for part in dotted.replace("::", ".").split("."):
        kinds = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
        match = [n for n in getattr(node, "body", []) if isinstance(n, kinds) and n.name == part]
        if not match:
            return False
        node = match[0]
    return True


def section(path: Path, heading: str) -> str:
    body = text_of(path)
    start = body.index(heading + "\n")
    end = body.find("\n## ", start + len(heading))
    return body[start:] if end == -1 else body[start:end]


POWERSHELL_HEADING = "### Windows PowerShell 5.1"


def bash_quickstart() -> str:
    """The USAGE.md quickstart up to the PowerShell form."""
    return section(ROOT / "docs" / "USAGE.md", "## Quickstart").split(POWERSHELL_HEADING)[0]


def powershell_quickstart() -> str:
    """The PowerShell form of the USAGE.md quickstart, from its heading to the next second-level heading."""
    quick = section(ROOT / "docs" / "USAGE.md", "## Quickstart")
    assert POWERSHELL_HEADING in quick, "the USAGE.md quickstart has no PowerShell form"
    return POWERSHELL_HEADING + quick.split(POWERSHELL_HEADING, 1)[1]


def code_blocks(body: str, language: str) -> str:
    blocks = re.findall(r"```%s\n(.*?)```" % language, body, re.S)
    return "\n".join(blocks).replace("\\\n", " ")


# ---------------------------------------------------------------- the API as the code defines it

def app_routes() -> dict[tuple[str, str], set[str]]:
    """{(METHOD, path template with {} for every path parameter): query parameter names}."""
    with tempfile.TemporaryDirectory() as tmp:
        store = Store(Path(tmp) / "docs.sqlite3", allowed_workspaces=[tmp])
        try:
            app = create_app(store)
            found = {}
            for route in app.routes:
                if not hasattr(route, "methods") or not hasattr(route, "dependant"):
                    continue
                path = re.sub(r"\{[^}]+\}", "{}", route.path)
                queries = {q.name for q in route.dependant.query_params}
                for method in route.methods:
                    found[(method, path)] = queries
            return found
        finally:
            store.close()


def normal_path(raw: str) -> tuple[str, set[str]]:
    path, _, query = raw.partition("?")
    path = re.sub(r"\$\{?\w+\}?|\{[^}]*\}|<[^>]*>", "{}", path).rstrip(".,;:)")
    names = {pair.split("=")[0] for pair in query.split("&") if pair}
    return path, names


def curl_requests(body: str):
    """Every (method, path, query names, where) the bash blocks send with curl, in order."""
    found = []
    for line in code_blocks(body, "bash").split("\n"):
        if "curl" not in line:
            continue
        url = re.search(r"(?:\$HUB|\$\{HUB\}|http://127\.0\.0\.1:\d+)(/[^\s\"']*)", line)
        if not url:
            continue
        explicit = re.search(r"-X\s+(\w+)", line)
        method = explicit.group(1) if explicit else ("POST" if re.search(r"\s(-d|--data\S*)\s", line) else "GET")
        found.append((method,) + normal_path(url.group(1)) + ("curl: " + line.strip()[:60],))
    return found


def powershell_requests(body: str):
    """Every (method, path, query names, where) the powershell blocks send, in order."""
    found = []
    for line in code_blocks(body, "powershell").split("\n"):
        if "Invoke-RestMethod" not in line:
            continue
        url = re.search(r"-Uri\s+\"\$hub(/[^\"]*)\"", line)
        if not url:
            continue
        explicit = re.search(r"-Method\s+(\w+)", line)
        found.append(((explicit.group(1) if explicit else "GET").upper(),) + normal_path(url.group(1)) + ("powershell: " + line.strip()[:60],))
    return found


def requests_in(body: str):
    """Every (method, path, query names, where) the text sends or names."""
    found = curl_requests(body) + powershell_requests(body)
    for method, raw in re.findall(r"\b(GET|POST)\s+(/(?:v1/|health)[^\s`'\"\[\]]*)", body):
        found.append((method,) + normal_path(raw) + ("prose: %s %s" % (method, raw),))
    return found


class RouteTests(unittest.TestCase):
    def test_every_request_the_documents_show_or_name_is_a_real_method_and_path(self):
        known = app_routes()
        for doc in DOC_FILES:
            for method, path, queries, where in requests_in(text_of(doc)):
                with self.subTest(doc=doc.name, request=where):
                    self.assertIn((method, path), known, "%s shows %s %s, which the API does not serve" % (doc.name, method, path))
                    missing = queries - known[(method, path)]
                    self.assertFalse(missing, "%s sends query parameter(s) %s that %s %s does not take" % (doc.name, sorted(missing), method, path))

    def test_the_documents_name_requests_at_all(self):
        for doc in OWN_DOCS:
            with self.subTest(doc=doc.name):
                self.assertTrue(requests_in(text_of(doc)), "%s names no request; the check above would pass without looking at anything" % doc.name)


# ---------------------------------------------------------------- environment, files, symbols, links

def names_read_by_code() -> str:
    folders = [ROOT / "hub", ROOT / "scripts"]
    return "\n".join(text_of(p) for folder in folders for p in folder.iterdir() if p.suffix in (".py", ".ps1"))


def shell_locals(body: str) -> set[str]:
    """Names the document uses as its own shell variables, not as hub settings."""
    return set(re.findall(r"\b(\w+)=\$!", body)) | set(re.findall(r"\$\{?(\w+)\}?/(?:v1|health)", body))


class EnvironmentTests(unittest.TestCase):
    def test_every_hub_variable_in_a_command_or_a_table_is_read_by_the_code(self):
        source = names_read_by_code()
        for doc in OWN_DOCS:
            body = text_of(doc)
            commands = code_blocks(body, "bash") + "\n" + code_blocks(body, "powershell")
            names = set(re.findall(r"\bHUB_[A-Z_]+\b", commands)) | set(re.findall(r"`(HUB_[A-Z_]+)`", body))
            for name in sorted(names - shell_locals(commands)):
                with self.subTest(doc=doc.name, variable=name):
                    self.assertRegex(source, r"[\"'$:]%s\b" % name, "%s uses %s, which hub/ and scripts/ never read" % (doc.name, name))

    def test_the_server_entry_point_in_the_quickstart_resolves(self):
        match = re.search(r"--factory\s+([\w.]+):(\w+)", code_blocks(section(ROOT / "docs" / "USAGE.md", "## Quickstart"), "bash"))
        self.assertIsNotNone(match)
        module, function = match.groups()
        path = ROOT / (module.replace(".", "/") + ".py")
        self.assertTrue(path.is_file(), path)
        self.assertTrue(defines(ast.parse(text_of(path)), function))

    def test_the_install_commands_name_files_that_exist(self):
        for doc in OWN_DOCS:
            for name in set(re.findall(r"-r\s+(requirements[\w.-]*\.txt)", code_blocks(text_of(doc), "bash") + code_blocks(text_of(doc), "powershell"))):
                with self.subTest(doc=doc.name, file=name):
                    self.assertTrue((ROOT / name).is_file())

    def test_the_documented_workspace_roots_separator_is_the_platform_one(self):
        with tempfile.TemporaryDirectory() as tmp:
            one, two = Path(tmp, "one"), Path(tmp, "two")
            one.mkdir(); two.mkdir()
            with patch.dict(os.environ, {"HUB_ALLOWED_WORKSPACE_ROOTS": os.pathsep.join([str(one), str(two)])}):
                store = Store(Path(tmp) / "sep.sqlite3")
                try:
                    self.assertEqual(len(store.allowed_workspaces), 2)
                finally:
                    store.close()
        self.assertIn("os.pathsep", text_of(ROOT / "docs" / "OPERATIONS.md"))

    def test_start_script_facts_stated_in_the_documents(self):
        script = text_of(ROOT / "scripts" / "start.ps1")
        self.assertRegex(script, r"\$env:HUB_DB_PATH\s*=", "start.ps1 no longer sets HUB_DB_PATH itself")
        self.assertNotIn("HUB_ALLOWED_WORKSPACE_ROOTS", script, "start.ps1 now sets the workspace roots; update the documents")


class CitationTests(unittest.TestCase):
    def test_every_document_cites_code(self):
        for doc in OWN_DOCS:
            with self.subTest(doc=doc.name):
                self.assertTrue(CITATION.search(text_of(doc)) or FILE_REF.search(text_of(doc)), "%s cites nothing" % doc.name)

    def test_every_cited_file_and_function_exists(self):
        for doc in DOC_FILES:
            for name, _sep, symbol in CITATION.findall(text_of(doc)):
                with self.subTest(doc=doc.name, cited=name + ":" + symbol):
                    path = find_file(name)
                    self.assertIsNotNone(path, "%s cites %s, which does not exist" % (doc.name, name))
                    self.assertTrue(defines(ast.parse(text_of(path)), symbol), "%s cites %s:%s, which is not defined" % (doc.name, name, symbol))

    def test_every_file_path_named_in_backticks_exists(self):
        for doc in DOC_FILES:
            for name in FILE_REF.findall(text_of(doc)):
                with self.subTest(doc=doc.name, cited=name):
                    self.assertTrue((ROOT / name).is_file(), "%s names %s, which does not exist" % (doc.name, name))

    def test_every_powershell_script_named_exists(self):
        for doc in OWN_DOCS:
            for name in set(SCRIPT_REF.findall(text_of(doc))):
                with self.subTest(doc=doc.name, script=name):
                    self.assertTrue((ROOT / "scripts" / name).is_file(), "%s names scripts\\%s, which does not exist" % (doc.name, name))

    def test_markdown_links_point_at_real_files_and_headings(self):
        def slug(heading: str) -> str:
            return re.sub(r"[^\w\- ]", "", heading.lower()).strip().replace(" ", "-")
        for doc in OWN_DOCS:
            prose = re.sub(r"```.*?```", "", text_of(doc), flags=re.S)
            for target in re.findall(r"\[[^\]]+\]\(([^)\s]+)\)", prose):
                if target.startswith("http"):
                    continue
                file_part, _, anchor = target.partition("#")
                with self.subTest(doc=doc.name, link=target):
                    path = (doc.parent / file_part).resolve() if file_part else doc
                    self.assertTrue(path.is_file(), "%s links to %s" % (doc.name, target))
                    if anchor:
                        headings = [slug(h) for h in re.findall(r"^#+\s+(.*)$", text_of(path), re.M)]
                        self.assertIn(anchor, headings, "%s links to a heading that is not in %s" % (doc.name, path.name))


# ---------------------------------------------------------------- the README walkthrough, replayed

class WalkthroughTests(unittest.TestCase):
    """Replays the USAGE.md quickstart in process with the values it contains."""

    def setUp(self):
        quick = bash_quickstart()
        self.quick = quick
        self.coordinator = re.search(r"export HUB_COORDINATOR_TOKEN=(\S+)", quick).group(1)
        self.workers = re.search(r"export HUB_WORKER_TOKENS=(\S+)", quick).group(1).split(",")
        self.target = re.search(r'target_worker\\":\\"([\w-]+)\\"', quick).group(1)
        self.printed_statuses = [int(n) for n in re.findall(r"\(HTTP (\d+)\)", quick)]
        texts = re.findall(r"```text\n(.*?)```", quick, re.S)
        self.printed_events = re.findall(r'"event":"(\w+)"', texts[-1])
        self.tmp = tempfile.TemporaryDirectory()
        self.workspace = Path(self.tmp.name) / "workspaces" / "practice"
        self.workspace.mkdir(parents=True)
        env = {"HUB_COORDINATOR_TOKEN": self.coordinator, "HUB_WORKER_TOKENS": ",".join(self.workers),
               "HUB_ENABLE_WORKERS": "1", "HUB_DB_PATH": str(Path(self.tmp.name) / "hub.sqlite3"),
               "HUB_ALLOWED_WORKSPACE_ROOTS": str(self.workspace.parent)}
        patcher = patch.dict(os.environ, env)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.client = TestClient(create_app())
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self.client.app.state.store.close)

    def header(self, token):
        return {"Authorization": "Bearer " + token}

    def test_the_tokens_in_the_readme_map_to_the_worker_names_it_states(self):
        self.assertEqual(authenticate(self.coordinator).role, "coordinator")
        for index, token in enumerate(self.workers, start=1):
            principal = authenticate(token)
            self.assertEqual((principal.role, principal.subject), ("worker", "worker-%d" % index))
        self.assertIn(self.target, [authenticate(t).subject for t in self.workers])

    def test_the_walkthrough_gives_the_statuses_states_and_events_the_readme_prints(self):
        target_token = [t for t in self.workers if authenticate(t).subject == self.target][0]
        other_token = [t for t in self.workers if t != target_token][0]
        statuses = []
        body = {"workspace": str(self.workspace), "idempotency_key": "qs-1", "target_worker": self.target,
                "action_class": "message", "payload": {"kind": "message", "text": "Client file is ready for review."}}
        task = self.client.post("/v1/dispatch", headers=self.header(self.coordinator), json=body).json()
        self.assertEqual(task["state"], "awaiting_approval")
        self.assertIsNone(self.client.post("/v1/worker/claim", headers=self.header(target_token), json={"lease_seconds": 30}).json())
        for token, digest in ((self.coordinator, "0" * 64), (target_token, task["task_digest"])):
            statuses.append(self.client.post("/v1/approve/" + task["id"], headers=self.header(token), json={"task_digest": digest}).status_code)
        statuses.append(self.client.post("/v1/dispatch", headers=self.header(other_token),
                                         json=dict(body, idempotency_key="qs-2", target_worker=None)).status_code)
        self.assertEqual(statuses, self.printed_statuses)
        approved = self.client.post("/v1/approve/" + task["id"], headers=self.header(self.coordinator),
                                    json={"task_digest": task["task_digest"], "note": "read and agreed"}).json()
        self.assertEqual((approved["state"], approved["approved_by"]), ("queued", "coordinator"))
        self.assertIsNone(self.client.post("/v1/worker/claim", headers=self.header(other_token), json={"lease_seconds": 30}).json())
        claim = self.client.post("/v1/worker/claim", headers=self.header(target_token), json={"lease_seconds": 30}).json()
        self.assertEqual((claim["state"], claim["worker_id"]), ("running", self.target))
        done = self.client.post("/v1/worker/complete", headers=self.header(target_token), json={
            "task_id": task["id"], "worker_id": self.target, "lease_epoch": claim["lease_epoch"], "result": {"text": "Reviewed."}}).json()
        self.assertEqual(done["state"], "completed")
        events = self.client.get("/v1/logs/" + task["id"], headers=self.header(self.coordinator)).json()
        self.assertEqual([e["event"] for e in events], self.printed_events)
        self.assertEqual({e["actor"] for e in events[:2]}, {"coordinator"})


# ---------------------------------------------------------------- the PowerShell quickstart

AUTOMATIC_VARIABLES = {"_", "null", "true", "false", "args", "input", "error", "env", "psitem", "lastexitcode",
                       "psscriptroot", "pwd", "home", "matches", "host", "progresspreference", "erroractionpreference"}
BANNED_IN_POWERSHELL = ["&&", "||", "??", "export ", "python3", "curl ", "jq ", "-ashashtable", "$iswindows", "-skiphttperrorcheck", "out-file"]


def unassigned_variables(script: str) -> list[str]:
    """Variables the script reads before it assigns them. Names the script's functions take as parameters,
    and the loop variable of a foreach, count as assigned."""
    assigned = set(AUTOMATIC_VARIABLES)
    for params in re.findall(r"param\s*\(([^)]*)\)", script) + re.findall(r"function\s+[\w-]+\s*\(([^)]*)\)", script):
        assigned |= {n.lower() for n in re.findall(r"\$(\w+)", params)}
    assigned |= {n.lower() for n in re.findall(r"foreach\s*\(\s*\$(\w+)\s+in\b", script)}
    bad = []
    for match in re.finditer(r"\$\{?(\w+)\}?(\s*=(?!=))?", script):
        name = match.group(1).lower()
        if match.group(2):
            assigned.add(name)
        elif name not in assigned:
            bad.append(match.group(1))
    return bad


class PowerShellQuickstartTests(unittest.TestCase):
    def setUp(self):
        self.bash = bash_quickstart()
        self.ps = powershell_quickstart()
        self.script = code_blocks(self.ps, "powershell")

    def test_every_route_and_method_the_powershell_quickstart_calls_exists(self):
        known = app_routes()
        calls = powershell_requests(self.ps)
        self.assertTrue(calls, "the PowerShell quickstart calls nothing")
        for method, path, queries, where in calls:
            with self.subTest(request=where):
                self.assertIn((method, path), known, "the PowerShell quickstart calls %s %s, which the API does not serve" % (method, path))
                self.assertFalse(queries - known[(method, path)])

    def test_the_two_forms_call_the_same_routes_in_the_same_order(self):
        bash = [(m, p) for m, p, _q, _w in curl_requests(self.bash)]
        powershell = [(m, p) for m, p, _q, _w in powershell_requests(self.ps)]
        self.assertTrue(bash and powershell)
        self.assertEqual(powershell, bash)

    def test_the_two_forms_send_the_same_worker_names_and_lease_lengths(self):
        for pattern in (r'lease_seconds\\?":(\d+)', r'target_worker\\?":\\?"([\w-]+)', r'worker_id\\?":\\?"([\w-]+)', r'idempotency_key\\?":\\?"([\w-]+)'):
            with self.subTest(pattern=pattern):
                bash = re.findall(pattern, code_blocks(self.bash, "bash"))
                powershell = re.findall(pattern, self.script)
                self.assertTrue(bash and powershell)
                self.assertEqual(set(powershell), set(bash))

    def test_the_powershell_quickstart_starts_the_same_server_entry_point_on_loopback(self):
        match = re.search(r"--factory\W+([\w.]+):(\w+)", self.script)
        self.assertIsNotNone(match, "the PowerShell quickstart does not start the server with --factory")
        module, function = match.groups()
        self.assertTrue(defines(ast.parse(text_of(ROOT / (module.replace(".", "/") + ".py"))), function))
        self.assertIn('"127.0.0.1"', self.script)
        uses = re.findall(r"-Id\s+(\$\w+)\.Id", self.script)
        self.assertTrue(uses, "clean-up must stop the server by process id")
        self.assertEqual(uses.count("$hubProc"), len(re.findall(r"-Id\s+\$\w+\.Id", self.script)),
                         "clean-up must act on the process id recorded when the server started")

    def test_no_bash_only_or_banned_syntax_inside_any_powershell_fence(self):
        for doc in OWN_DOCS:
            for index, block in enumerate(re.findall(r"```powershell\n(.*?)```", text_of(doc), re.S)):
                for token in BANNED_IN_POWERSHELL:
                    with self.subTest(doc=doc.name, block=index, token=token):
                        self.assertNotIn(token, block.lower(),"%s: a powershell block contains %r" % (doc.name, token))
                with self.subTest(doc=doc.name, block=index, token="ternary"):
                    self.assertIsNone(re.search(r"\s\?\s+\S.*\s:\s", block), "%s: a powershell block uses a ternary" % doc.name)

    def test_every_variable_is_assigned_before_it_is_used(self):
        self.assertTrue(self.script.strip())
        self.assertEqual(unassigned_variables(self.script), [])

    def test_the_variable_check_itself_catches_a_use_before_assignment(self):
        self.assertEqual(unassigned_variables("$a = 1\n$b = $a\n"), [])
        self.assertEqual(unassigned_variables("$b = $a\n$a = 1\n"), ["a"])
        self.assertEqual(unassigned_variables("Write-Output $missing"), ["missing"])

    def test_the_cleanup_removes_what_the_quickstart_created_and_nothing_else(self):
        self.assertIn("Stop-Process", self.script)
        self.assertNotIn("Get-Process", self.script)
        self.assertNotRegex(self.script, r"Stop-Process\s+-Name|taskkill|Get-Process[^\n]*Stop-Process")
        self.assertRegex(self.script, r"Remove-Item\s+-Recurse\s+-Force\s+\$demo\b")
        self.assertNotIn("scripts\\start.ps1", self.script)
        self.assertNotIn("scripts\\emergency-stop.ps1", self.script)


# ---------------------------------------------------------------- the short README quick start

class ReadmeQuickStartTests(unittest.TestCase):
    """The short start block in README.md must agree with the code and with docs/USAGE.md."""

    def setUp(self):
        body = text_of(ROOT / "README.md")
        self.body = body
        self.block = code_blocks(section(ROOT / "README.md", "## Quick start"), "bash")
        self.usage = text_of(ROOT / "docs" / "USAGE.md")

    def test_the_server_entry_point_resolves_and_binds_loopback(self):
        match = re.search(r"--factory\s+([\w.]+):(\w+)", self.block)
        self.assertIsNotNone(match)
        module, function = match.groups()
        path = ROOT / (module.replace(".", "/") + ".py")
        self.assertTrue(path.is_file(), path)
        self.assertTrue(defines(ast.parse(text_of(path)), function))
        self.assertIn("--host 127.0.0.1", self.block)

    def test_the_port_is_the_same_in_the_server_line_and_the_health_url_and_in_usage(self):
        server = re.findall(r"--port\s+(\d+)", self.block)
        health = re.findall(r"http://127\.0\.0\.1:(\d+)/health", self.block)
        usage = re.findall(r"^\$port\s*=\s*(\d+)", self.usage, re.M)
        self.assertEqual(len(server), 1)
        self.assertEqual(len(health), 1)
        self.assertTrue(usage, "docs/USAGE.md PowerShell form sets no $port")
        self.assertEqual({server[0], health[0]}, set(usage))

    def test_the_health_check_prints_what_the_hub_returns_with_the_readme_settings(self):
        token = re.search(r"export HUB_COORDINATOR_TOKEN=(\S+)", self.block).group(1)
        workers = re.search(r"export HUB_WORKER_TOKENS=(\S+)", self.block).group(1)
        printed = re.search(r"```\n(\{[^`]*\})\n```", self.body).group(1)
        with tempfile.TemporaryDirectory() as tmp:
            env = {"HUB_COORDINATOR_TOKEN": token, "HUB_WORKER_TOKENS": workers, "HUB_DB_PATH": str(Path(tmp) / "hub.sqlite3")}
            with patch.dict(os.environ, env):
                client = TestClient(create_app())
                try:
                    reply = client.get("/health")
                finally:
                    client.app.state.store.close()
        self.assertEqual(reply.status_code, 200)
        self.assertEqual(reply.text.replace(" ", ""), printed)

    def test_the_readme_points_at_usage_and_its_install_files_exist(self):
        self.assertIn("(docs/USAGE.md)", self.body)
        for name in re.findall(r"-r\s+(requirements[\w.-]*\.txt)", self.block):
            self.assertTrue((ROOT / name).is_file())


# ---------------------------------------------------------------- behaviours the documents state

class BehaviourTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.ws = self.root / "ws"
        self.other_ws = self.root / "other"
        self.ws.mkdir(); self.other_ws.mkdir()
        self.db = self.root / "behaviour.sqlite3"
        self.store = Store(self.db, allowed_workspaces=[self.root])
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(lambda: self.store.close())

    def send(self, key, **kw):
        args = dict(workspace=str(self.ws), payload={"text": "a"}, idempotency_key=key)
        args.update(kw)
        return self.store.dispatch(**args)

    def run_task(self, key="run", worker="worker-1", lease=60, **kw):
        task = self.send(key, target_worker=worker, **kw)
        self.store.approve(task["id"], task_digest=task["task_digest"])
        return task, self.store.claim(worker, lease)

    def expire(self, task_id):
        with closing(sqlite3.connect(str(self.db))) as c:
            c.execute("UPDATE tasks SET lease_until=0 WHERE id=?", (task_id,)); c.commit()

    def test_digest_covers_and_leaves_out_exactly_the_fields_how_it_works_lists(self):
        body = text_of(ROOT / "docs" / "HOW_IT_WORKS.md")
        listed = {}
        for label, key in (("Digest covers:", "covers"), ("Digest does not cover:", "leaves")):
            line = re.search(re.escape(label) + r"(.*)", body).group(1)
            listed[key] = re.findall(r"`(\w+)`", line)
        self.assertFalse(set(listed["covers"]) & set(listed["leaves"]), "a field is listed as both covered and not covered")
        parent = self.send("parent", payload={"text": "parent"})
        variants = {
            "workspace": {"workspace": str(self.other_ws)}, "payload": {"payload": {"text": "b"}},
            "action_class": {"action_class": "other"}, "timeout_seconds": {"timeout_seconds": 301},
            "cost_reserved": {"cost_reserved": 0.5}, "target_worker": {"target_worker": "worker-9"},
            "parent_task_id": {"parent_task_id": parent["id"]}, "priority": {"priority": 5},
            "depends_on": {"depends_on": [parent["id"]]},
            "idempotency_key": {}, "thread_id": {"thread_id": "other-thread"}, "correlation_id": {"correlation_id": "other-correlation"},
        }
        base = self.send("base")["task_digest"]
        for count, field in enumerate(listed["covers"] + listed["leaves"]):
            self.assertIn(field, variants, "the test does not know how to vary %s" % field)
            changed = self.send("variant-%d" % count, **variants[field])["task_digest"]
            if field in listed["covers"]:
                self.assertNotEqual(changed, base, "%s is listed as covered but does not change the digest" % field)
            else:
                self.assertEqual(changed, base, "%s is listed as not covered but changes the digest" % field)
        every_request_field = set(inspect.signature(Store.dispatch).parameters) - {"self", "principal", "relay_source", "relay_delivery_id", "relay_payload_digest", "relay_sender_id"}
        self.assertEqual(set(listed["covers"]) | set(listed["leaves"]), every_request_field,
                         "a dispatch field is missing from the digest lists in docs/HOW_IT_WORKS.md")

    def test_the_digest_is_deterministic_and_a_repeated_key_returns_the_earlier_finished_task(self):
        first = self.send("same")
        self.assertEqual(self.send("same-again")["task_digest"], first["task_digest"])
        self.store.approve(first["id"], task_digest=first["task_digest"])
        claim = self.store.claim("worker-1", 30)
        self.store.complete(first["id"], "worker-1", claim["lease_epoch"], result={"done": True})
        replay = self.send("same")
        self.assertEqual((replay["id"], replay["state"]), (first["id"], "completed"))
        with self.assertRaises(HubError) as ctx:
            self.send("same", thread_id="not-the-original")
        self.assertEqual(ctx.exception.code, "idempotency_conflict")

    def test_a_restart_interrupts_a_running_task_whose_lease_is_still_valid(self):
        task, claim = self.run_task(lease=300)
        self.store.close()
        self.store = Store(self.db, allowed_workspaces=[self.root])
        self.assertEqual(self.store.get_task(task["id"])["state"], "interrupted")
        with self.assertRaises(HubError) as ctx:
            self.store.complete(task["id"], "worker-1", claim["lease_epoch"], result={})
        self.assertEqual(ctx.exception.code, "stale_lease")

    def test_an_expired_lease_stays_running_until_a_claim_and_the_coordinator_cannot_free_it_sooner(self):
        task, claim = self.run_task()
        self.expire(task["id"])
        self.assertEqual(self.store.get_task(task["id"])["state"], "running")
        with self.assertRaises(HubError) as ctx:
            self.store.reconcile_interrupted(task["id"], task_digest=task["task_digest"], process_termination_confirmed=True, evidence_note="checked")
        self.assertEqual(ctx.exception.code, "invalid_state")
        self.store.cancel(task["id"], "coordinator", "stuck")
        stuck = self.store.get_task(task["id"])
        self.assertEqual((stuck["state"], stuck["cancellation_requested"]), ("running", 1))
        with self.assertRaises(HubError) as ctx:
            self.store.complete(task["id"], "worker-1", claim["lease_epoch"], cancelled=True)
        self.assertEqual(ctx.exception.code, "stale_lease")
        self.store.emergency_stop(True)
        with self.assertRaises(HubError) as ctx:
            self.store.claim("worker-2")
        self.assertEqual(ctx.exception.status, 423)
        self.assertEqual(self.store.get_task(task["id"])["state"], "running")
        self.store.emergency_stop(False)
        self.assertIsNone(self.store.claim("worker-2"))
        self.assertEqual(self.store.get_task(task["id"])["state"], "interrupted")
        done = self.store.reconcile_interrupted(task["id"], task_digest=task["task_digest"], process_termination_confirmed=True, evidence_note="checked")
        self.assertEqual(done["state"], "cancelled")

    def test_a_manual_claim_also_hands_out_a_queued_task(self):
        stuck, _ = self.run_task("stuck")
        self.expire(stuck["id"])
        waiting = self.send("waiting", workspace=str(self.other_ws), target_worker="worker-2")
        self.store.approve(waiting["id"], task_digest=waiting["task_digest"])
        got = self.store.claim("worker-2")
        self.assertEqual(got["id"], waiting["id"])
        self.assertEqual(self.store.get_task(stuck["id"])["state"], "interrupted")

    def test_a_stuck_task_blocks_its_workspace_until_it_is_cleared(self):
        stuck, _ = self.run_task("stuck")
        later = self.send("later", target_worker="worker-1")
        self.store.approve(later["id"], task_digest=later["task_digest"])
        self.assertIsNone(self.store.claim("worker-1"))
        self.expire(stuck["id"])
        self.assertIsNone(self.store.claim("worker-1"))
        self.assertEqual(self.store.get_task(later["id"])["state"], "queued")

    def test_emergency_stop_leaves_no_event_for_cancelled_waiting_and_queued_tasks(self):
        waiting = self.send("waiting", workspace=str(self.other_ws))
        queued = self.send("queued", target_worker="worker-2")
        self.store.approve(queued["id"], task_digest=queued["task_digest"])
        running, _ = self.run_task("running", worker="worker-1", workspace=str(self.other_ws), payload={"text": "r"})
        self.store.emergency_stop(True)
        for task in (waiting, queued):
            self.assertEqual(self.store.get_task(task["id"])["state"], "cancelled")
            self.assertFalse([e for e in self.store.logs(task["id"]) if "cancel" in e["event"] or "stop" in e["event"]])
        self.assertIn("emergency_cancellation_requested", [e["event"] for e in self.store.logs(running["id"])])
        with closing(sqlite3.connect(str(self.db))) as c:
            ids = [r[0] for r in c.execute("SELECT task_id FROM events WHERE event='emergency_stop'")]
        self.assertEqual(ids, [None])
        with self.assertRaises(HubError) as ctx:
            self.send("after-stop")
        self.assertEqual(ctx.exception.status, 423)

    def test_only_the_coordinator_token_can_send_or_approve(self):
        tokens = {"HUB_COORDINATOR_TOKEN": "c" * 24, "HUB_WORKER_TOKENS": "w" * 24, "HUB_ENABLE_WORKERS": "1"}
        with patch.dict(os.environ, tokens):
            client = TestClient(create_app(self.store))
            task = self.send("gate")
            worker = {"Authorization": "Bearer " + tokens["HUB_WORKER_TOKENS"]}
            body = {"workspace": str(self.ws), "payload": {}, "idempotency_key": "w"}
            self.assertEqual(client.post("/v1/dispatch", headers=worker, json=body).status_code, 403)
            self.assertEqual(client.post("/v1/approve/" + task["id"], headers=worker, json={"task_digest": task["task_digest"]}).status_code, 403)

    def test_redaction_is_pattern_based(self):
        self.assertEqual(redact("Bearer abcdefghijklmnop"), "Bearer [REDACTED]")
        unknown = "AKIAIOSFODNN7EXAMPLE"
        self.assertEqual(redact("key " + unknown), "key " + unknown)

    def test_the_documented_rate_limit_is_the_default(self):
        body = text_of(ROOT / "docs" / "OPERATIONS.md")
        count, window = re.search(r"(\d+) requests in any (\d+) seconds", body).groups()
        defaults = inspect.signature(Store).parameters
        self.assertEqual((int(count), int(window)), (defaults["rate_limit"].default, defaults["rate_window"].default))

    def test_nothing_in_the_hub_calls_recover_expired_leases(self):
        callers = [p.name for p in (ROOT / "hub").glob("*.py") if re.search(r"\.recover_expired_leases\(", text_of(p))]
        self.assertEqual(callers, [], "update docs/OPERATIONS.md: the hub now calls recover_expired_leases")


if __name__ == "__main__":
    unittest.main()
