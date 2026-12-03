"""Durable DAG scheduler with capability-gated process-isolated trusted handlers."""

import json
import multiprocessing
import os
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from .common import ComponentError, Database, canonical, sha

Identifier = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_.-]{0,63}$")]
SCHEMA = """
CREATE TABLE runs(id TEXT PRIMARY KEY,budget INTEGER,spent INTEGER,cancelled INTEGER,definition_digest TEXT);
CREATE TABLE nodes(run_id TEXT,id TEXT,agent TEXT,policy TEXT,input TEXT,deps TEXT,state TEXT,attempts INTEGER,calls INTEGER,cost INTEGER,token TEXT,worker TEXT,expires REAL,retry_at REAL,output TEXT,error TEXT,PRIMARY KEY(run_id,id));
CREATE TABLE effects(run_id TEXT,node_id TEXT,step INTEGER,digest TEXT,operation_key TEXT,state TEXT,result TEXT,attempts INTEGER,PRIMARY KEY(run_id,node_id,step));
CREATE TABLE history(id INTEGER PRIMARY KEY,run_id TEXT,node_id TEXT,action TEXT,detail TEXT);
"""


class RetryableError(ComponentError):
    pass


class PolicyError(ComponentError):
    pass


class LeaseLost(ComponentError):
    pass


class ExecutionTimeout(RetryableError):
    pass


def bounded(value, limit=65_536):
    try:
        body = canonical(value).encode()
    except (ValueError, TypeError, RecursionError) as exc:
        raise PolicyError("Unsupported bounded JSON") from exc
    if len(body) > limit:
        raise PolicyError("JSON exceeds operation limit")
    return json.loads(body)


class Call(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tool: Identifier
    arguments: dict = Field(default_factory=dict)


class Plan(BaseModel):
    model_config = ConfigDict(extra="forbid")
    calls: list[Call] = Field(default_factory=list, max_length=100)
    output: dict = Field(default_factory=dict)


class Node(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: Identifier
    agent: Identifier
    input: dict = Field(default_factory=dict)
    depends_on: list[Identifier] = Field(default_factory=list, max_length=100)


class Policy(BaseModel):
    model_config = ConfigDict(extra="forbid")
    allowed_tools: list[Identifier] = Field(default_factory=list, max_length=100)
    max_calls: int = Field(default=10, ge=0, le=100, strict=True)
    cost_budget: int = Field(default=20, ge=0, le=10_000, strict=True)
    timeout_seconds: float = Field(default=30, ge=0.05, le=60, allow_inf_nan=False)
    max_attempts: int = Field(default=3, ge=1, le=5, strict=True)

    @model_validator(mode="after")
    def unique(self):
        if len(set(self.allowed_tools)) != len(self.allowed_tools):
            raise ValueError("Duplicate capability")
        return self


@dataclass
class Tool:
    handler: object
    arguments_model: object
    version: str = "v1"
    cost: int = 1
    timeout_seconds: float = 5
    config: dict = field(default_factory=dict)

    def descriptor(self):
        if "<" in self.handler.__qualname__:
            raise PolicyError("Importable module-level tool handler required")
        if (
            type(self.cost) is not int
            or not 0 <= self.cost <= 1000
            or not 0.01 <= self.timeout_seconds <= 60
        ):
            raise PolicyError("Invalid tool budget")
        if any(
            key.lower() in {"token", "password", "api_key", "secret", "authorization"}
            for key in self.config
        ):
            raise PolicyError("Use private credential references, not credential values")
        return bounded(
            {
                "handler": self.handler.__module__ + ":" + self.handler.__qualname__,
                "version": self.version,
                "schema": self.arguments_model.model_json_schema(),
                "cost": self.cost,
                "timeout_seconds": self.timeout_seconds,
                "config": self.config,
            }
        )


@dataclass
class Agent:
    planner: object
    policy: Policy
    version: str = "v1"


def _child(handler, value, context, connection):
    # JSON bytes on the result channel avoid accepting arbitrary result pickle objects.
    with open(os.devnull, "w") as sink:
        from contextlib import redirect_stderr, redirect_stdout

        with redirect_stdout(sink), redirect_stderr(sink):
            try:
                result = {"ok": True, "value": bounded(handler(value, context))}
            except RetryableError:
                result = {"ok": False, "retryable": True}
            except BaseException:
                result = {"ok": False, "retryable": False}
            connection.send_bytes(canonical(result).encode())
            connection.close()


def invoke(handler, value, context, timeout):
    if timeout <= 0:
        raise ExecutionTimeout("Task deadline exceeded")
    spawn = multiprocessing.get_context("spawn")
    receiver, sender = spawn.Pipe(duplex=False)
    process = spawn.Process(
        target=_child,
        args=(handler, bounded(value, 131_072), bounded(context, 131_072), sender),
        daemon=True,
    )
    process.start()
    sender.close()
    try:
        if not receiver.poll(timeout):
            raise ExecutionTimeout("Handler process exceeded timeout")
        try:
            response = json.loads(receiver.recv_bytes(65_536 + 1024))
        except EOFError as exc:
            raise RetryableError("Handler process exited without a response") from exc
        except (OSError, ValueError) as exc:
            raise PolicyError("Invalid handler response") from exc
        if not response["ok"]:
            if response["retryable"]:
                raise RetryableError("Handler requested retry")
            raise PolicyError("Handler failed or returned invalid output")
        return bounded(response["value"])
    finally:
        receiver.close()
        process.join(timeout=0.05)
        if process.is_alive():
            process.terminate()
        process.join(timeout=1)
        if process.is_alive():
            process.kill()
            process.join(timeout=1)
        process.close()


class Runtime:
    def __init__(self, root=".local/agents", *, clock=time.time):
        self.root = Path(root)
        self.db = Database(self.root / "runtime.db", 74, SCHEMA)
        self.clock = clock
        self.agents = {}
        self.tools = {}
        (self.root / "workspaces").mkdir(mode=0o700, exist_ok=True)

    def register_tool(self, name, tool):
        Call(tool=name)
        tool.descriptor()
        if name in self.tools:
            raise PolicyError("Tool already registered")
        self.tools[name] = tool

    def register_agent(self, name, agent):
        Node(id="validation", agent=name)
        agent.policy = Policy.model_validate(
            agent.policy.model_dump() if isinstance(agent.policy, Policy) else agent.policy
        )
        if name in self.agents or not set(agent.policy.allowed_tools).issubset(self.tools):
            raise PolicyError("Invalid agent capabilities")
        self.agents[name] = agent

    def _descriptor(self, name):
        if name not in self.agents:
            raise PolicyError("Agent not registered")
        agent = self.agents[name]
        if "<" in agent.planner.__qualname__:
            raise PolicyError("Importable module-level planner required")
        return bounded(
            {
                "agent": name,
                "version": agent.version,
                "planner": agent.planner.__module__ + ":" + agent.planner.__qualname__,
                "policy": agent.policy.model_dump(),
                "tools": {n: self.tools[n].descriptor() for n in agent.policy.allowed_tools},
            }
        )

    def submit(self, nodes, *, budget=100, run_id=None):
        if (
            not isinstance(nodes, list)
            or not 1 <= len(nodes) <= 100
            or type(budget) is not int
            or not 0 <= budget <= 100_000
        ):
            raise PolicyError("Invalid bounded workflow")
        parsed = [Node.model_validate(n) for n in nodes]
        ids = {n.id for n in parsed}
        for node in parsed:
            bounded(node.input)
        if len(ids) != len(parsed) or any(
            len(set(n.depends_on)) != len(n.depends_on)
            or not set(n.depends_on) <= ids
            or n.id in n.depends_on
            for n in parsed
        ):
            raise PolicyError("Invalid DAG references")
        resolved = set()
        while len(resolved) < len(parsed):
            ready = {n.id for n in parsed if n.id not in resolved and set(n.depends_on) <= resolved}
            if not ready:
                raise PolicyError("Workflow graph contains a cycle")
            resolved.update(ready)
        definition = [
            {"node": n.model_dump(), "descriptor": self._descriptor(n.agent)} for n in parsed
        ]
        bounded(definition, 512_000)
        run_id = run_id or secrets.token_hex(16)
        if len(run_id) != 32 or any(c not in "0123456789abcdef" for c in run_id):
            raise PolicyError("Invalid run identity")
        with self.db.transaction() as db:
            existing = db.execute(
                "SELECT budget,definition_digest FROM runs WHERE id=?", (run_id,)
            ).fetchone()
            definition_digest = sha({"definition": definition, "budget": budget})
            if existing:
                if (
                    existing["budget"] != budget
                    or existing["definition_digest"] != definition_digest
                ):
                    raise PolicyError("Run identity conflicts with an earlier submission")
                return run_id
            db.execute("INSERT INTO runs VALUES (?,?,0,0,?)", (run_id, budget, definition_digest))
            for item in definition:
                n = item["node"]
                db.execute(
                    "INSERT INTO nodes VALUES (?,?,?,?,?,?,'pending',0,0,0,NULL,NULL,0,0,NULL,NULL)",
                    (
                        run_id,
                        n["id"],
                        n["agent"],
                        canonical(item["descriptor"]),
                        canonical(n["input"]),
                        canonical(n["depends_on"]),
                    ),
                )
        return run_id

    def _history(self, db, run, node, action, detail):
        db.execute(
            "INSERT INTO history(run_id,node_id,action,detail) VALUES (?,?,?,?)",
            (run, node, action, detail),
        )

    def _propagate(self, db, run):
        changed = True
        while changed:
            changed = False
            states = {
                r["id"]: r["state"]
                for r in db.execute("SELECT id,state FROM nodes WHERE run_id=?", (run,))
            }
            for row in db.execute(
                "SELECT * FROM nodes WHERE run_id=? AND state IN ('pending','retry_wait')", (run,)
            ).fetchall():
                if any(
                    states[n] in {"failed", "blocked", "cancelled"} for n in json.loads(row["deps"])
                ):
                    db.execute(
                        "UPDATE nodes SET state='blocked',error='dependency_failed' WHERE run_id=? AND id=?",
                        (run, row["id"]),
                    )
                    changed = True

    def claim(self, run, worker="local-worker"):
        now = self.clock()
        with self.db.transaction() as db:
            workflow = db.execute("SELECT * FROM runs WHERE id=?", (run,)).fetchone()
            if not workflow:
                raise PolicyError("Run not found")
            if workflow["cancelled"]:
                return None
            for row in db.execute(
                "SELECT * FROM nodes WHERE run_id=? AND state='running' AND expires<=?", (run, now)
            ).fetchall():
                maximum = json.loads(row["policy"])["policy"]["max_attempts"]
                state = "failed" if row["attempts"] >= maximum else "retry_wait"
                db.execute(
                    "UPDATE nodes SET state=?,token=NULL,worker=NULL,retry_at=?,error=? WHERE run_id=? AND id=?",
                    (state, now, "lease_expired", run, row["id"]),
                )
            self._propagate(db, run)
            states = {
                r["id"]: r["state"]
                for r in db.execute("SELECT id,state FROM nodes WHERE run_id=?", (run,))
            }
            for row in db.execute(
                "SELECT * FROM nodes WHERE run_id=? AND state IN ('pending','retry_wait') AND retry_at<=? ORDER BY id",
                (run, now),
            ).fetchall():
                if not all(states[n] == "succeeded" for n in json.loads(row["deps"])):
                    continue
                descriptor = json.loads(row["policy"])
                if descriptor != self._descriptor(row["agent"]):
                    raise PolicyError("Worker capabilities differ from submitted snapshot")
                token = secrets.token_hex(16)
                expires = now + descriptor["policy"]["timeout_seconds"] + 5
                db.execute(
                    "UPDATE nodes SET state='running',attempts=attempts+1,token=?,worker=?,expires=? WHERE run_id=? AND id=?",
                    (token, worker, expires, run, row["id"]),
                )
                self._history(db, run, row["id"], "claimed", "worker_lease")
                return {
                    "run_id": run,
                    "node_id": row["id"],
                    "token": token,
                    "worker": worker,
                    "expires": expires,
                }
            return None

    def _lease(self, db, receipt):
        row = db.execute(
            "SELECT n.*,r.cancelled FROM nodes n JOIN runs r ON n.run_id=r.id WHERE n.run_id=? AND n.id=?",
            (receipt["run_id"], receipt["node_id"]),
        ).fetchone()
        if (
            not row
            or row["cancelled"]
            or row["state"] != "running"
            or row["token"] != receipt["token"]
            or row["worker"] != receipt["worker"]
            or row["expires"] <= self.clock()
        ):
            raise LeaseLost("Worker lease is stale")
        return row

    def _tool(self, receipt, index, call, context, deadline):
        tool = self.tools[call.tool]
        arguments = tool.arguments_model.model_validate(call.arguments).model_dump(mode="json")
        bounded(arguments)
        digest = sha({"tool": call.tool, "arguments": arguments, "descriptor": tool.descriptor()})
        operation_key = sha([receipt["run_id"], receipt["node_id"], index])
        with self.db.transaction() as db:
            node = self._lease(db, receipt)
            policy = json.loads(node["policy"])["policy"]
            workflow = db.execute("SELECT * FROM runs WHERE id=?", (receipt["run_id"],)).fetchone()
            prior = db.execute(
                "SELECT * FROM effects WHERE run_id=? AND node_id=? AND step=?",
                (receipt["run_id"], receipt["node_id"], index),
            ).fetchone()
            if prior:
                if prior["digest"] != digest:
                    raise PolicyError("Retry changed a tool operation")
                if prior["state"] == "completed":
                    return json.loads(prior["result"])
            if (
                node["calls"] >= policy["max_calls"]
                or node["cost"] + tool.cost > policy["cost_budget"]
                or workflow["spent"] + tool.cost > workflow["budget"]
            ):
                raise PolicyError("Persistent tool/cost budget exhausted")
            db.execute(
                "UPDATE nodes SET calls=calls+1,cost=cost+? WHERE run_id=? AND id=?",
                (tool.cost, receipt["run_id"], receipt["node_id"]),
            )
            db.execute("UPDATE runs SET spent=spent+? WHERE id=?", (tool.cost, receipt["run_id"]))
            db.execute(
                "INSERT INTO effects VALUES (?,?,?,?,?,'reserved',NULL,1) ON CONFLICT(run_id,node_id,step) DO UPDATE SET attempts=attempts+1",
                (receipt["run_id"], receipt["node_id"], index, digest, operation_key),
            )
            self._history(db, receipt["run_id"], receipt["node_id"], "tool_reserved", call.tool)
        result = invoke(
            tool.handler,
            arguments,
            {**context, "operation_key": operation_key, "config": tool.config},
            min(tool.timeout_seconds, deadline - time.monotonic()),
        )
        with self.db.transaction() as db:
            self._lease(db, receipt)
            db.execute(
                "UPDATE effects SET state='completed',result=? WHERE run_id=? AND node_id=? AND step=?",
                (canonical(result), receipt["run_id"], receipt["node_id"], index),
            )
        return result

    def execute(self, receipt):
        with self.db.transaction() as db:
            node = self._lease(db, receipt)
            descriptor = json.loads(node["policy"])
            if descriptor != self._descriptor(node["agent"]):
                raise PolicyError("Worker capability snapshot changed")
            inputs = {
                "input": json.loads(node["input"]),
                "dependencies": {
                    dep: json.loads(
                        db.execute(
                            "SELECT output FROM nodes WHERE run_id=? AND id=?",
                            (receipt["run_id"], dep),
                        ).fetchone()[0]
                    )
                    for dep in json.loads(node["deps"])
                },
            }
        policy = descriptor["policy"]
        deadline = time.monotonic() + policy["timeout_seconds"]
        workspace = self.root / "workspaces" / receipt["run_id"] / receipt["node_id"]
        workspace.mkdir(parents=True, mode=0o700, exist_ok=True)
        context = {
            "run_id": receipt["run_id"],
            "node_id": receipt["node_id"],
            "workspace": str(workspace.resolve()),
        }
        try:
            plan = Plan.model_validate(
                invoke(
                    self.agents[node["agent"]].planner, inputs, context, deadline - time.monotonic()
                )
            )
            if (
                len(plan.calls) > policy["max_calls"]
                or sum(self.tools[c.tool].cost for c in plan.calls if c.tool in self.tools)
                > policy["cost_budget"]
            ):
                raise PolicyError("Plan exceeds declared budget")
            # Preflight every action before executing any tool, including later denied actions.
            for call in plan.calls:
                if call.tool not in policy["allowed_tools"] or call.tool not in self.tools:
                    raise PolicyError("Tool permission denied")
                self.tools[call.tool].arguments_model.model_validate(call.arguments)
            results = [
                {"tool": call.tool, "value": self._tool(receipt, i, call, context, deadline)}
                for i, call in enumerate(plan.calls)
            ]
            output = bounded({"results": results, "output": plan.output})
            with self.db.transaction() as db:
                self._lease(db, receipt)
                db.execute(
                    "UPDATE nodes SET state='succeeded',output=?,token=NULL,worker=NULL,error=NULL WHERE run_id=? AND id=?",
                    (canonical(output), receipt["run_id"], receipt["node_id"]),
                )
                self._history(db, receipt["run_id"], receipt["node_id"], "succeeded", "completed")
            return {"state": "succeeded", "output": output}
        except LeaseLost:
            raise
        except (ValueError, TypeError, KeyError, RetryableError, ExecutionTimeout) as exc:
            retryable = isinstance(exc, RetryableError)
            with self.db.transaction() as db:
                row = self._lease(db, receipt)
                retry = retryable and row["attempts"] < policy["max_attempts"]
                state = "retry_wait" if retry else "failed"
                code = "retryable_handler" if retryable else "policy_or_handler_rejected"
                db.execute(
                    "UPDATE nodes SET state=?,retry_at=?,token=NULL,worker=NULL,error=? WHERE run_id=? AND id=?",
                    (
                        state,
                        self.clock() + min(30, 0.1 * 2 ** (row["attempts"] - 1)),
                        code,
                        receipt["run_id"],
                        receipt["node_id"],
                    ),
                )
                self._history(db, receipt["run_id"], receipt["node_id"], state, code)
                self._propagate(db, receipt["run_id"])
            return {"state": state, "error": code}

    def work(self, run, *, worker="local-worker", max_tasks=100):
        if not 1 <= max_tasks <= 100:
            raise PolicyError("Invalid worker batch")
        for _ in range(max_tasks):
            receipt = self.claim(run, worker)
            if receipt is None:
                break
            self.execute(receipt)
        return self.status(run)

    def cancel(self, run):
        with self.db.transaction() as db:
            if not db.execute("SELECT 1 FROM runs WHERE id=?", (run,)).fetchone():
                raise PolicyError("Run not found")
            active = db.execute(
                "SELECT id FROM nodes WHERE run_id=? AND state IN ('running','pending','retry_wait')",
                (run,),
            ).fetchall()
            if not active:
                return
            db.execute("UPDATE runs SET cancelled=1 WHERE id=?", (run,))
            for row in active:
                self._history(db, run, row[0], "cancelled", "operator_request")
            db.execute(
                "UPDATE nodes SET state='cancelled',token=NULL,worker=NULL,error='cancelled' WHERE run_id=? AND state IN ('running','pending','retry_wait')",
                (run,),
            )

    def status(self, run):
        with self.db.transaction() as db:
            workflow = db.execute("SELECT * FROM runs WHERE id=?", (run,)).fetchone()
            if not workflow:
                raise PolicyError("Run not found")
            nodes = [
                {
                    k: row[k]
                    for k in [
                        "id",
                        "agent",
                        "state",
                        "attempts",
                        "calls",
                        "cost",
                        "output",
                        "error",
                    ]
                }
                for row in db.execute("SELECT * FROM nodes WHERE run_id=? ORDER BY id", (run,))
            ]
            for row in nodes:
                if row["output"] is not None:
                    row["output"] = json.loads(row["output"])
            states = {row["state"] for row in nodes}
            state = (
                "cancelled"
                if workflow["cancelled"]
                else "succeeded"
                if states == {"succeeded"}
                else "failed"
                if states <= {"succeeded", "failed", "blocked", "cancelled"}
                else "running"
                if "running" in states
                else "pending"
            )
            return {
                "run_id": run,
                "state": state,
                "budget": workflow["budget"],
                "spent": workflow["spent"],
                "nodes": nodes,
            }

    def history(self, run):
        with self.db.transaction() as db:
            return [
                dict(r)
                for r in db.execute("SELECT * FROM history WHERE run_id=? ORDER BY id", (run,))
            ]
