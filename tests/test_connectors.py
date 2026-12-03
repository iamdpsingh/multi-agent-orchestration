import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from platform_agents.builtins import event_tool, inference_agent, model_tool, publication_agent
from platform_agents.runtime import PolicyError, RetryableError


def test_real_http_connector_auth_resource_scope_retry_and_no_redirect(tmp_path):
    key = tmp_path / "api.key"
    key.write_text("x" * 43)
    key.chmod(0o600)
    received = []
    status = [200]
    payload = [b'{"outputs":[{"value":7}],"name":"signal"}']

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(
                {
                    "path": self.path,
                    "authorization": self.headers.get("Authorization"),
                    "body": json.loads(self.rfile.read(int(self.headers["Content-Length"]))),
                }
            )
            self.send_response(status[0])
            if status[0] == 302:
                self.send_header("Location", "https://example.com/not-authorized")
            self.send_header("Content-Length", str(len(payload[0])))
            self.end_headers()
            self.wfile.write(payload[0])

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    context = {
        "operation_key": "a" * 64,
        "config": {
            "base_url": f"http://127.0.0.1:{server.server_port}",
            "token_file": str(key),
            "allowed_models": ["signal"],
        },
    }
    args = {"name": "signal", "rows": [{"x": 3.0}]}
    try:
        assert model_tool(args, context)["outputs"] == [{"value": 7}]
        assert (
            received[0]["authorization"] == "Bearer " + "x" * 43
            and received[0]["body"]["request_id"] == "a" * 64
        )
        with pytest.raises(PolicyError):
            model_tool({**args, "name": "not-granted"}, context)
        status[0] = 503
        with pytest.raises(RetryableError):
            model_tool(args, context)
        status[0] = 401
        with pytest.raises(PolicyError):
            model_tool(args, context)
        status[0] = 302
        with pytest.raises(PolicyError):
            model_tool(args, context)
        status[0] = 200
        payload[0] = b"x" * 65_537
        with pytest.raises(PolicyError):
            model_tool(args, context)
        key.chmod(0o644)
        with pytest.raises(PolicyError):
            model_tool(args, context)
        key.chmod(0o600)
        key.write_text("short")
        with pytest.raises(PolicyError):
            model_tool(args, context)
        for url in [
            "file:///tmp/private",
            "http://example.com",
            "https://user:password@example.com",
            "https://example.com/?token=x",
        ]:
            changed = {**context, "config": {**context["config"], "base_url": url}}
            with pytest.raises(PolicyError):
                model_tool(args, changed)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
    # A refused local connection is retryable, with no request body/credentials in the error.
    key.write_text("x" * 43)
    with pytest.raises(RetryableError):
        model_tool(args, context)


def test_event_connector_uses_fixed_executable_and_stable_operation_file(tmp_path):
    executable = tmp_path / "broker-fixture"
    executable.write_text("""#!/usr/bin/env python3
import json,sys
from pathlib import Path
p=Path(sys.argv[sys.argv.index('--file')+1]);event=json.loads(p.read_text())[0]
marker=p.parent/'fixture-event.json';duplicate=marker.exists()
if duplicate: assert json.loads(marker.read_text())==event
else: marker.write_text(json.dumps(event))
print(json.dumps([{'partition':0,'offset':0,'duplicate':duplicate}]))
""")
    executable.chmod(0o700)
    context = {
        "workspace": str(tmp_path),
        "run_id": "b" * 32,
        "operation_key": "c" * 64,
        "config": {
            "executable": str(executable),
            "database": str(tmp_path / "broker.db"),
            "allowed_topics": ["predictions"],
        },
    }
    arguments = {
        "topic": "predictions",
        "occurred_at": "2026-01-01T00:00:00Z",
        "key": "signal",
        "data": {"outputs": [{"value": 7}]},
    }
    assert not event_tool(arguments, context)[0]["duplicate"]
    assert event_tool(arguments, context)[0]["duplicate"]
    event = json.loads((tmp_path / "fixture-event.json").read_text())
    assert event["id"] == "c" * 64 and event["source"] == "urn:finplatform:orchestration"
    with pytest.raises(PolicyError):
        event_tool({**arguments, "topic": "orders-not-granted"}, context)
    with pytest.raises(PolicyError):
        event_tool(
            arguments,
            {**context, "config": {**context["config"], "executable": "relative-command"}},
        )
    (tmp_path / ("c" * 64 + ".json")).write_text("forged")
    with pytest.raises(PolicyError):
        event_tool(arguments, context)
    (tmp_path / ("c" * 64 + ".json")).unlink()
    executable.write_text("#!/usr/bin/env python3\nraise SystemExit(2)\n")
    with pytest.raises(RetryableError):
        event_tool(arguments, context)


def test_agent_proposals_are_structured_and_dependency_outputs_are_data():
    plan = inference_agent({"input": {"name": "signal", "rows": [{"x": 3}]}}, {})
    assert plan["calls"][0]["tool"] == "models.predict"
    result = {"name": "signal", "outputs": [{"value": 7}]}
    published = publication_agent(
        {
            "input": {"topic": "predictions", "occurred_at": "2026-01-01T00:00:00Z"},
            "dependencies": {"score": {"results": [{"tool": "models.predict", "value": result}]}},
        },
        {},
    )
    assert published["calls"][0]["arguments"]["data"] == result
