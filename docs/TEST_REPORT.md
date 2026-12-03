# Local v0.1 verification — 2026-12-03

Tested source: `e0f9275b6d5ca8e340d6cc379976d3f13ce7452b`. Subsequent evidence/CI configuration commits do not change implementation code.

- 23 tests passed; statement coverage 93.42% (required minimum 90%). [Raw suite output](test-results.txt).
- Ruff lint and format checks passed.
- [Actual CLI smoke](smoke-results.txt) passed, with temporary synthetic state.
- [Benchmark](benchmark.json): 985.98 ms for five sequential DAG nodes using ten actual spawned planner/tool processes and durable receipts; local budget 20000 ms. This is a single-machine regression budget, not a production throughput promise.
- [Dependency audit](dependency-audit.json): no known vulnerabilities reported for the resolved environment at verification time. It is not a guarantee against unknown issues.
- [Build](build-results.txt): wheel and source archive built successfully with MIT metadata and owner attribution.

GitHub Actions runs locked Python 3.12/3.13 lint, coverage, actual CLI smoke, dependency audit and packaging. Consult the repository's Actions page for commit-specific remote results.

[Actual ten-component integration](integration-results.txt) passed. It also invokes the existing seven-component IAM/audit/data workflow, then exercises captured data → quality → Parquet → as-of feature → leased event → restarted DAG → fitted model over authenticated HTTP → result event, signed lineage and telemetry. Deliberate input redelivery verifies a stable workflow ID, one successful inference and one published result. Connector unit fixtures test protocol errors; this integration separately tests the actual sibling implementations. Pinned sibling revisions are listed in integration-versions.json.

Reproduce with all nine sibling repositories checked out at their recorded revisions in one workspace:

```sh
uv run python scripts/integration_foundation.py --workspace ..
```
