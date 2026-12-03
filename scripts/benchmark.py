import json
import platform
import tempfile
import time
from pathlib import Path

from platform_agents.builtins import configured


def main():
    with tempfile.TemporaryDirectory(prefix="agents-benchmark-") as d:
        runtime = configured(Path(d) / "runtime")
        run = runtime.submit(
            [
                {
                    "id": f"node-{i}",
                    "agent": "echo",
                    "input": {"synthetic": i},
                    "depends_on": [f"node-{i - 1}"] if i else [],
                }
                for i in range(5)
            ],
            budget=5,
        )
        start = time.perf_counter()
        result = runtime.work(run)
        elapsed = (time.perf_counter() - start) * 1000
        assert result["state"] == "succeeded" and result["spent"] == 5
    report = {
        "component_id": 74,
        "workload": "five sequential DAG nodes using ten actual spawned planner/tool processes and durable receipts",
        "operations": 5,
        "elapsed_ms": round(elapsed, 3),
        "budget_ms": 20_000,
        "passed": elapsed < 20_000,
        "environment": {
            "python": platform.python_version(),
            "system": platform.system(),
            "architecture": platform.machine(),
        },
    }
    print(json.dumps(report, indent=2))
    if not report["passed"]:
        raise SystemExit("Local budget exceeded")


if __name__ == "__main__":
    main()
