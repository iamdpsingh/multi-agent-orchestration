# Multi-Agent Orchestration: local v0.1 contract

A workflow contains at most 100 uniquely named DAG nodes with agent, input and depends_on. Operators register trusted importable Python planners and tools. Structured plans are checked in full for allowed tool names, Pydantic argument schemas and budgets before any tool executes. Input text remains data and cannot grant tools. Built-in echo, inference and publication agents are deterministic; no LLM provider is bundled.

Policies and tool descriptors are snapshotted with each workflow. Restarted workers must match these descriptors. Node claims have expiring fenced leases, bounded attempts and persistent backoff. Failed dependencies block downstream nodes. Cancellation fences future commits but cannot undo an external effect. work is bounded and does not wait through retry backoff; invoke it again after the delay.

Every physical tool invocation consumes persistent declared cost units and call budget, including retries. Units are not money or provider token usage. Completed steps reuse saved outputs; in-flight uncertain steps retry with the same operation key. Changed arguments at a retried step fail. External tools must honor operation-key idempotency. An optional 32-character lowercase hex run ID deduplicates an exact workflow plus budget; conflicting reuse fails.

AGENT_ROOT selects private state. CLI submit --file workflow.json --run ID --budget 3, work --run ID --worker worker-1, status, history and cancel operate on durable workflows. Configure AGENT_MODEL_URL, AGENT_MODEL_TOKEN_FILE and AGENT_ALLOWED_MODELS for model calls; configure AGENT_EVENT_EXECUTABLE (absolute installed broker CLI), AGENT_EVENT_DATABASE and AGENT_ALLOWED_TOPICS for event calls. Tokens are read from private files, not planner arguments. Network URLs and executables are operator configuration, never model-generated commands. No shell evaluation is used.

Planner/tool handlers execute in spawned processes with bounded JSON responses and termination deadlines. Registered Python is trusted: multiprocessing is not an OS sandbox, does not impose a memory quota and does not guarantee termination of arbitrary child process trees. Operators must register bounded tools. There is no arbitrary Python execution from input, autonomous LLM provider, production supervisor or distributed scheduler. The real integration exercises worker restart and source redelivery without duplicate inference/publication.

## Design reference

[Primary reference](https://docs.python.org/3/library/multiprocessing.html). This implementation uses only the subset described above; it does not claim full protocol or production-platform compliance.
