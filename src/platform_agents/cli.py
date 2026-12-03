import argparse
import os
import sqlite3

from .builtins import configured
from .common import canonical, read_json


def main():
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["submit", "work", "status", "cancel", "history"])
    p.add_argument("--file")
    p.add_argument("--run")
    p.add_argument("--budget", type=int, default=100)
    p.add_argument("--max-tasks", type=int, default=100)
    p.add_argument("--worker", default="local-worker")
    a = p.parse_args()
    try:
        runtime = configured(os.environ.get("AGENT_ROOT", ".local/agents"))
        if a.command == "submit":
            result = {"run_id": runtime.submit(read_json(a.file), budget=a.budget, run_id=a.run)}
        elif a.command == "work":
            result = runtime.work(a.run, worker=a.worker, max_tasks=a.max_tasks)
        elif a.command == "cancel":
            runtime.cancel(a.run)
            result = {"cancelled": runtime.status(a.run)["state"] == "cancelled"}
        else:
            result = getattr(runtime, a.command)(a.run)
        print(canonical(result))
    except (ValueError, TypeError, KeyError, OSError, sqlite3.Error, RecursionError):
        p.exit(2, '{"error":"Invalid workflow, worker policy mismatch or runtime unavailable"}\n')
