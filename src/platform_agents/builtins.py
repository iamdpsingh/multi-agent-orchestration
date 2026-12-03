"""Trusted example agents and narrowly scoped model/broker connectors; no eval or shell tool."""

import ipaddress
import json
import os
import subprocess
from pathlib import Path
from typing import Annotated
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

from .common import canonical, stamp
from .runtime import Agent, Policy, PolicyError, RetryableError, Runtime, Tool

Name = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]
Number = Annotated[float, Field(strict=True, allow_inf_nan=False, ge=-1e12, le=1e12)]


class EchoArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    value: dict


class PredictArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: Name
    rows: list[dict[str, Number]] = Field(min_length=1, max_length=1000)


class PublishArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    topic: Name
    occurred_at: str
    key: str = Field(min_length=1, max_length=256)
    data: dict

    @field_validator("occurred_at", mode="before")
    @classmethod
    def timestamp(cls, value):
        return stamp(value)


def echo_tool(arguments, context):
    return arguments["value"]


def echo_agent(value, context):
    return {"calls": [{"tool": "echo", "arguments": {"value": value["input"]}}], "output": {}}


def inference_agent(value, context):
    task = value["input"]
    return {
        "calls": [
            {"tool": "models.predict", "arguments": {"name": task["name"], "rows": task["rows"]}}
        ],
        "output": {},
    }


def publication_agent(value, context):
    prediction = value["dependencies"][value["input"].get("prediction_node", "score")]["results"][
        0
    ]["value"]
    return {
        "calls": [
            {
                "tool": "events.publish",
                "arguments": {
                    "topic": value["input"]["topic"],
                    "occurred_at": value["input"]["occurred_at"],
                    "key": prediction["name"],
                    "data": prediction,
                },
            }
        ],
        "output": {},
    }


def model_tool(arguments, context):
    config = context["config"]
    if arguments["name"] not in config["allowed_models"]:
        raise PolicyError("Model resource is not granted")
    parsed = urlsplit(config["base_url"])
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
        or parsed.path not in {"", "/"}
    ):
        raise PolicyError("Invalid model connector URL")
    if parsed.scheme == "http":
        try:
            if not ipaddress.ip_address(parsed.hostname).is_loopback:
                raise ValueError
        except ValueError as exc:
            raise PolicyError("Plain HTTP connector must be loopback") from exc
    path = Path(config["token_file"])
    if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
        raise PolicyError("Private token reference required")
    token = path.read_text().strip()
    if len(token) != 43 or not token.isascii():
        raise PolicyError("Invalid token reference")

    class NoRedirect(HTTPRedirectHandler):
        def redirect_request(self, *args):
            return None

    opener = build_opener(ProxyHandler({}), NoRedirect())
    payload = {
        "request_id": context["operation_key"],
        "rows": arguments["rows"],
        "timeout_ms": 1000,
    }
    req = Request(  # noqa: S310 — scheme/host validated operator connector, no redirects
        config["base_url"].rstrip("/") + "/v1/predict/" + arguments["name"],
        data=canonical(payload).encode(),
        headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
    )
    try:
        with opener.open(req, timeout=2) as response:  # noqa: S310 — fixed operator connector with private bearer reference
            body = response.read(65_537)
            if len(body) > 65_536:
                raise PolicyError("Model output exceeds limit")
            return json.loads(body)
    except HTTPError as exc:
        if exc.code in {429, 500, 502, 503, 504}:
            raise RetryableError("Model temporarily unavailable") from exc
        raise PolicyError("Model operation rejected") from exc
    except URLError as exc:
        raise RetryableError("Model connection unavailable") from exc


def event_tool(arguments, context):
    config = context["config"]
    if arguments["topic"] not in config["allowed_topics"]:
        raise PolicyError("Event topic is not granted")
    executable = Path(config["executable"])
    if not executable.is_absolute() or not executable.is_file():
        raise PolicyError("Trusted broker executable is unavailable")
    event = {
        "specversion": "1.0",
        "id": context["operation_key"],
        "source": "urn:finplatform:orchestration",
        "type": "finplatform.inference.completed.v1",
        "time": arguments["occurred_at"],
        "partitionkey": arguments["key"],
        "subject": context["run_id"],
        "data": arguments["data"],
    }
    path = Path(context["workspace"]) / (context["operation_key"] + ".json")
    body = canonical([event])
    if path.exists():
        if path.is_symlink() or path.read_text() != body:
            raise PolicyError("Conflicting event retry file")
    else:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w") as handle:
            handle.write(body)
    result = subprocess.run(  # noqa: S603 — operator-configured fixed executable, no shell or task-controlled command
        [str(executable), "publish", "--topic", arguments["topic"], "--file", str(path)],
        env={**os.environ, "EVENT_DATABASE": config["database"]},
        capture_output=True,
        text=True,
        timeout=2,
    )
    if result.returncode != 0:
        raise RetryableError("Broker operation was not acknowledged")
    if len(result.stdout) > 65_536:
        raise PolicyError("Broker receipt exceeds limit")
    return json.loads(result.stdout)


def configured(root=".local/agents"):
    runtime = Runtime(root)
    runtime.register_tool("echo", Tool(echo_tool, EchoArgs))
    runtime.register_tool(
        "models.predict",
        Tool(
            model_tool,
            PredictArgs,
            cost=2,
            config={
                "base_url": os.environ.get("AGENT_MODEL_URL", "http://127.0.0.1:8073"),
                "token_file": os.environ.get("AGENT_MODEL_TOKEN_FILE", ".local/models/api.key"),
                "allowed_models": os.environ.get("AGENT_ALLOWED_MODELS", "signal").split(","),
            },
        ),
    )
    runtime.register_tool(
        "events.publish",
        Tool(
            event_tool,
            PublishArgs,
            config={
                "executable": os.environ.get("AGENT_EVENT_EXECUTABLE", ""),
                "database": os.environ.get("AGENT_EVENT_DATABASE", ".local/events.db"),
                "allowed_topics": os.environ.get("AGENT_ALLOWED_TOPICS", "predictions").split(","),
            },
        ),
    )
    runtime.register_agent("echo", Agent(echo_agent, Policy(allowed_tools=["echo"])))
    runtime.register_agent(
        "inference", Agent(inference_agent, Policy(allowed_tools=["models.predict"]))
    )
    runtime.register_agent(
        "publication", Agent(publication_agent, Policy(allowed_tools=["events.publish"]))
    )
    return runtime
