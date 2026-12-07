import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import threading
import unittest
from http.client import HTTPMessage
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import NamedTuple
from urllib.parse import parse_qs, urlsplit


ROOT = Path(__file__).resolve().parents[1]
STATEMENTS = "/v1/statements"
CATALOG = "/v1/catalog"
DATABASE = f"{CATALOG}/databases/scopedb"
SCHEMA = f"{DATABASE}/schemas/public"
TARGET = f"{SCHEMA}/tables/events"
LEGACY = "/v1/databases/scopedb/schemas/public/tables"
CATALOG_APPEND = f"{TARGET}/ingest"
LEGACY_APPEND = f"{LEGACY}/events/rows"
APPEND_PATHS = {CATALOG_APPEND, LEGACY_APPEND}
SCRATCH_NAME = r"permission_probe_[0-9a-f]{32}"
SCRATCH_TABLE_PATH = re.compile(rf"{SCHEMA}/tables/{SCRATCH_NAME}")
TABLE_ETAG = '"mock-table-v1"'
SCRATCH_GET_ETAG = '"mock-scratch-current"'
SCRATCH_PREVIEW_ETAG = '"mock-scratch-preview"'
TABLE_DEFINITION = {
    "name": "events",
    "columns": [{"name": "time", "data_type": "timestamp"}],
    "options": {"preserve_this": True},
}


class Request(NamedTuple):
    method: str
    path: str
    query: dict
    headers: HTTPMessage
    body: bytes

    def json(self):
        return json.loads(self.body)

    def rows(self):
        return [json.loads(line) for line in self.body.splitlines() if line.strip()]


class MockScopeDB:
    def __init__(self, mode):
        self.mode = mode
        self.requests = []
        self.statements = {}

    def respond(self, request):
        self.requests.append(request)
        method, path = request.method, request.path
        if (method, path) == ("POST", STATEMENTS):
            statement_id = f"00000000-0000-0000-0000-000000000011.mock-{len(self.statements) + 1}"
            self.statements[statement_id] = request
            snapshot = {"statement_id": statement_id, "status": "finished"}
            sql = request.json()["statement"].upper()
            if (self.mode == "readonly" and len(self.statements) == 2) or (
                self.mode == "all" and sql.startswith("DROP TABLE ")
            ):
                snapshot.update(
                    status="failed",
                    error={"code": "mock_statement_error", "message": "mock statement failure"},
                )
            elif (self.mode == "readonly" and len(self.statements) == 1) or (
                self.mode == "writeonly" and "INSERT INTO" in sql
            ):
                snapshot["status"] = "running"
                return 202, snapshot, None
            return 200, snapshot, None

        if path.startswith(f"{STATEMENTS}/"):
            statement_id = path.removeprefix(f"{STATEMENTS}/").removesuffix("/cancel")
            if statement_id in self.statements:
                if method == "GET" and path == f"{STATEMENTS}/{statement_id}":
                    return 200, {"statement_id": statement_id, "status": "finished"}, None
                if method == "POST" and path == f"{STATEMENTS}/{statement_id}/cancel":
                    return 200, {"statement_id": statement_id, "status": "cancelled"}, None

        scratch_table = self.mode == "all" and SCRATCH_TABLE_PATH.fullmatch(path)
        if method == "GET":
            if scratch_table:
                definition = {"name": path.rsplit("/", 1)[1], "columns": [{"name": "id", "data_type": "int"}]}
                return 200, definition, SCRATCH_GET_ETAG
            if path == DATABASE:
                if self.mode == "readonly":
                    return 403, {"error": {"code": "forbidden", "message": "mock catalog denial"}}, None
                return 200, {"name": "scopedb", "schemas": []}, None
            if path == SCHEMA:
                return 200, {"name": "public", "views": []}, None
            if path == TARGET:
                return 200, TABLE_DEFINITION, TABLE_ETAG
            if path == CATALOG:
                return 200, {"databases": []}, None
            if path in {"/v1/databases", "/v1/databases/scopedb/schemas", LEGACY}:
                return 200, [], None
        if method in {"PUT", "DELETE"} and path.startswith(f"{SCHEMA}/"):
            etag = '"mock-mut"'
            if scratch_table and method == "PUT" and request.query.get("dry_run") == ["true"]:
                etag = SCRATCH_PREVIEW_ETAG
            return 200, {"before": None, "after": None, "destructive": False}, etag
        if method == "POST" and path in APPEND_PATHS:
            return 200, {"status": "committed", "num_rows_inserted": len(request.rows())}, None
        if (method, path) == ("POST", "/v1/ingest"):
            return 200, {"num_rows_inserted": 1}, None
        return 404, {"error": {"message": f"unexpected request: {method} {path}"}}, None

    def run_script(self):
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def handle_request(self):
                url = urlsplit(self.path)
                request = Request(
                    self.command,
                    url.path,
                    parse_qs(url.query, keep_blank_values=True),
                    self.headers,
                    self.rfile.read(int(self.headers.get("Content-Length", "0"))),
                )
                status, response, etag = mock.respond(request)
                body = json.dumps(response).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                if etag is not None:
                    self.send_header("ETag", etag)
                self.end_headers()
                self.wfile.write(body)

            do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = handle_request

            def log_message(self, *args):
                pass

        with HTTPServer(("127.0.0.1", 0), Handler) as server, tempfile.TemporaryDirectory() as home:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                return subprocess.run(
                    ["./test-permissions.sh", "--test-mode", self.mode, "--pace-ms", "0"],
                    cwd=ROOT,
                    env={
                        "PATH": os.environ.get("PATH", os.defpath),
                        "HOME": home,
                        "CURL_HOME": home,
                        "SCOPEDB_ENDPOINT": f"http://127.0.0.1:{server.server_port}",
                        "SCOPEDB_API_KEY": "local-mock-key",
                    },
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    timeout=30,
                )
            finally:
                server.shutdown()
                thread.join()

    def catalog_mutations(self):
        return [
            r for r in self.requests
            if r.method != "GET" and (r.path == CATALOG or r.path.startswith(f"{CATALOG}/"))
        ]


class CurlPermissionModesTest(unittest.TestCase):
    def test_readonly_polls_and_continues_after_statement_and_http_failures(self):
        mock = MockScopeDB("readonly")
        result = mock.run_script()
        output = result.stdout
        self.assertEqual(result.returncode, 1, output)
        failures = [line for line in output.splitlines() if line.startswith("[FAIL]")]
        self.assertEqual(len(failures), 2, output)
        self.assertRegex(failures[0], r"\b200\b.*(mock_statement_error|mock statement failure)")
        self.assertRegex(failures[1], r"\b403\b")
        self.assertIn("[PASS]", output[output.rindex("[FAIL]"):])
        self.assertRegex(output, r"(?m)^\[SKIP\].*view")
        self.assertFalse(any("/views/" in r.path for r in mock.requests))

        first_id = next(iter(mock.statements))
        polls = [r for r in mock.requests if r.method == "GET" and r.path == f"{STATEMENTS}/{first_id}"]
        self.assertTrue(polls, mock.requests)
        for request in [*mock.statements.values(), *polls]:
            self.assertEqual(request.query.get("format"), ["json"], request)
            if request.method == "POST":
                self.assertEqual(request.headers.get_content_type(), "application/json")
                self.assertIsNone(request.headers.get("Content-Encoding"))
                self.assertTrue(request.json()["statement"])

        dry_runs = mock.catalog_mutations()
        self.assertCountEqual([(r.method, r.path) for r in dry_runs], [("PUT", TARGET), ("DELETE", TARGET)])
        for request in dry_runs:
            self.assertEqual(request.query.get("dry_run"), ["true"], request)
            if request.method == "PUT":
                self.assertEqual(request.headers.get("If-Match"), TABLE_ETAG)
                self.assertEqual(request.json(), TABLE_DEFINITION)

    def test_writeonly_appends_cancels_and_limits_ddl_and_catalog_writes_to_scratch(self):
        mock = MockScopeDB("writeonly")
        result = mock.run_script()
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("[PASS]", result.stdout)
        self.assertNotIn("[FAIL]", result.stdout)

        appends = [r for r in mock.requests if r.method == "POST" and r.path in APPEND_PATHS]
        self.assertCountEqual(
            [(r.path, len(r.rows())) for r in appends],
            [(CATALOG_APPEND, 1), (CATALOG_APPEND, 2), (LEGACY_APPEND, 1)],
        )
        for request in appends:
            self.assertEqual(request.headers.get_content_type(), "application/x-ndjson", request)
            for row in request.rows():
                self.assertIsInstance(row, dict)
                self.assertTrue({"time", "service", "name", "message", "var"} <= row.keys(), row)
        self.assertIn(("POST", "/v1/ingest"), [(r.method, r.path) for r in mock.requests])

        cancel, = [r for r in mock.requests if r.method == "POST" and r.path.endswith("/cancel")]
        cancel_id = cancel.path.removeprefix(f"{STATEMENTS}/").removesuffix("/cancel")
        latest_submission = next(
            r for r in reversed(mock.requests[:mock.requests.index(cancel)])
            if (r.method, r.path) == ("POST", STATEMENTS)
        )
        self.assertIn(cancel_id, mock.statements)
        self.assertIs(mock.statements[cancel_id], latest_submission)
        self.assertIn("INSERT INTO", latest_submission.json()["statement"].upper())

        ddl = []
        for request in mock.statements.values():
            statement = request.json()["statement"].replace("`", "").replace('"', "")
            match = re.match(r"^(CREATE|DROP) TABLE (?:IF (?:NOT )?EXISTS )?([^ (;]+)", statement, re.I)
            if match:
                ddl.append((match[1].upper(), match[2]))
        self.assertCountEqual([operation for operation, _ in ddl], ["CREATE", "DROP"])
        ddl_ident = ddl[0][1]
        self.assertRegex(ddl_ident, rf"^scopedb\.public\.{SCRATCH_NAME}_ddl$")
        self.assertEqual(ddl[1][1], ddl_ident)

        mutations = [r for r in mock.catalog_mutations() if r.path != CATALOG_APPEND]
        scratch_table, = [r.path for r in mutations if r.method == "PUT" and SCRATCH_TABLE_PATH.fullmatch(r.path)]
        scratch = scratch_table.rsplit("/", 1)[1]
        resources = [scratch_table, f"{SCHEMA}/views/{scratch}_view"]
        self.assertCountEqual(
            [(r.method, r.path) for r in mutations],
            [(method, path) for method in ("PUT", "DELETE") for path in resources],
        )
        for request in mutations:
            self.assertNotIn("true", request.query.get("dry_run", []), request)
            if request.method == "PUT":
                self.assertEqual(request.json()["name"], request.path.rsplit("/", 1)[1])

    def test_all_reads_and_inserts_and_commits_only_to_catalog_scratch_after_failed_drop(self):
        mock = MockScopeDB("all")
        result = mock.run_script()
        self.assertEqual(result.returncode, 1, result.stdout)
        failures = [line for line in result.stdout.splitlines() if line.startswith("[FAIL]")]
        self.assertEqual(len(failures), 1, result.stdout)
        self.assertRegex(failures[0], r"DDL drop scratch table.*mock_statement_error")

        sql = [r.json()["statement"].replace("`", "").replace('"', "") for r in mock.statements.values()]
        target = r"scopedb\.public\.events\b"
        read_insert = rf"\bFROM {target}.*\bSELECT\b.*\bINSERT INTO {target}"
        self.assertEqual(sum(bool(re.search(read_insert, statement, re.I | re.S)) for statement in sql), 1, sql)

        drop, = [r for r in mock.statements.values() if r.json()["statement"].upper().startswith("DROP TABLE ")]
        scratch_requests = [r for r in mock.requests if SCRATCH_TABLE_PATH.fullmatch(r.path)]
        self.assertEqual([r.method for r in scratch_requests], ["PUT", "GET", "PUT", "PUT", "DELETE"])
        create, get, preview, commit, _ = scratch_requests
        self.assertTrue(all(r.path == get.path for r in scratch_requests), scratch_requests)
        self.assertLess(mock.requests.index(drop), mock.requests.index(create))
        self.assertNotIn("true", create.query.get("dry_run", []))
        self.assertEqual(preview.query.get("dry_run"), ["true"])
        self.assertEqual(preview.headers.get("If-Match"), SCRATCH_GET_ETAG)
        self.assertNotIn("true", commit.query.get("dry_run", []))
        self.assertEqual(commit.headers.get("If-Match"), SCRATCH_PREVIEW_ETAG)
        self.assertEqual(commit.json(), preview.json())
        self.assertFalse([
            r for r in mock.catalog_mutations()
            if r.path == TARGET and r.query.get("dry_run") != ["true"]
        ])


if __name__ == "__main__":
    unittest.main()
