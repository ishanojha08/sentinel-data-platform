# Security policy and limits

**Sentinel is an educational single-node control-plane prototype, not an internet-facing production platform.** Do not deploy with the documented demo key or expose localhost services publicly. Development API keys are passed by header over HTTP, so use TLS, OIDC, audited access and scoped service accounts for external deployments. API-key hashes should be managed using a secrets service; static keys in environment variables are demonstrator-only.

The runtime intentionally forbids arbitrary user code, user-supplied container images, shell snippets and path traversal. Pipeline/tenant identifiers are regex constrained. Outputs are segregated by team and stored under a configured trusted root; the web API does not offer raw file retrieval. Run records retain a versioned copy of the validated configuration, not sensitive access tokens. CSV exports prefix Excel-formula-like strings before writing.

Potential gaps for production: SQLite is single-node only, the 512MB input limit is not a complete resource quota, data-file permissions depend on the host volume, the metrics endpoint and UI landing page are unauthenticated, cross-node fencing is unsupported, no centralized RBAC, OIDC, mTLS, automated secret rotation, encrypted data at rest, or external audit-log tamper resistance. Apply network restrictions and limit Prometheus access.

Report vulnerabilities privately through the repository maintainer's responsible disclosure channel. Never post real keys, customer records or confidential screenshots.
