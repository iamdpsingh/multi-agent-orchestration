# Security boundaries

Run only on a trusted local host/account. SQLite state and artifacts are private local files, not encrypted storage or a multi-tenant service. Keep runtime databases, tokens, raw data and keys out of Git. Treat saved outputs and receipts as sensitive. Filesystem owners and registered Python handlers are trusted; checksums do not protect against a host owner rewriting all state.

Inputs are bounded and validated; SQL values are parameterized. Error output avoids raw payloads and credentials. See the specification for delivery, timeout and capability limitations. Tests cover malformed input, corruption, retries and the relevant trust boundary; passing tests is not a security certification.

Report vulnerabilities privately to the maintainer through the owner profile before public disclosure. Do not include credentials or private datasets in public issues.
