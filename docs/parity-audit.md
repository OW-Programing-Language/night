# Night 1.0 parity audit

Scope: [issue #3](https://github.com/OW-Programing-Language/night/issues/3),
checked against Night main at `fbecc8e`. This is OW-native capability parity.
It is not Java API compatibility, and does not imply parity with every
Spring ecosystem project. See the [ecosystem catalog](spring-ecosystem.md)
for those broader goals and [release gates](release-gates.md) for the
evidence required before making a production claim. The referenced main commit's
[platform CI](https://github.com/OW-Programing-Language/night/actions/runs/47573815432)
and [broker partition CI](https://github.com/OW-Programing-Language/night/actions/runs/47573815453)
passed. CI is not production certification.

## Work already merged since the issue was last updated

| Capability | Evidence | Still not established |
|---|---|---|
| Kafka and RabbitMQ live partition and healing | [PR #24](https://github.com/OW-Programing-Language/night/pull/24), [test topology](live-network-partitions.md) | Cross-host/asymmetric faults and prolonged production-like load |
| Opt-in component discovery and starter auto-configuration | [PR #25](https://github.com/OW-Programing-Language/night/pull/25), [PR #26](https://github.com/OW-Programing-Language/night/pull/26), [configuration contract](auto-configuration.md) | Full Spring Boot-style application lifecycle and environment/property binding |
| Controllers, services and typed injection | [PR #27](https://github.com/OW-Programing-Language/night/pull/27), [component contract](annotated-components.md) | Method authorization, full binding and the wider IoC scope model |
| Mapped controllers and declarative transactions | [PR #28](https://github.com/OW-Programing-Language/night/pull/28), [transaction contract](mapped-transactions.md) | Additional propagation modes and fault/load evidence; the current JDBC contract is REQUIRED for annotated controller and service methods |
| Generated repositories | [PR #29](https://github.com/OW-Programing-Language/night/pull/29), [repository contract](repositories.md) | Full typed entity and relation mapping, generalized sort policy and schema validation; implemented CRUD uses explicit table/column metadata |

## Remaining implementation and evidence by issue #3 gate

None of the parent gates below is closed merely because one of its subtasks is
implemented. “Not shown” means no corresponding acceptance evidence was
found in the checked-in contracts, workflows or cited changes.

| Gate | Implementation still missing or partial | Evidence still needed |
|---|---|---|
| Resource-server OAuth2 | RS256 and issuer/audience checks exist; settle rotation, outage and claim policies | Real IdP interoperability, rotation/outage rehearsal and security review |
| Browser OIDC/session | Authorization code + PKCE, secure cookie sessions, refresh, logout and CSRF | Browser flows against a real provider, invalid/replayed callbacks and session revocation |
| Password/reset | Anti-enumerating reset request and delivery, abuse controls, audit and session invalidation | Delivery and failure-path tests |
| Authorization/tenancy | Method/service policy enforcement, fine-grained ABAC and tenant isolation | Multi-tenant tests across data, cache and messages |
| Quotas/proxy/TLS | Distributed quotas and secret-rotation workflow; per-process proxy-aware quotas already exist | Proxy/TLS deployment, failover and secret-rotation acceptance |
| Security trail | Tamper-resistant audit storage, retention and review | Independent penetration test, remediation and retest |
| Repository generation | Extend generated CRUD with typed entity mapping and schema checks | Real migration/driver compatibility coverage for the extended contract |
| Relationships/locking | Relationships and generalized sort policy; optimistic updates exist | Association, ordering and concurrency acceptance |
| Transactions | Extend declarative JDBC support beyond REQUIRED; verify structured cleanup semantics | Failure and isolation behavior under representative concurrent load |
| PostgreSQL recovery | Versioned runbooks and a logical backup drill exist | Production-like migration rollback, PITR and failover rehearsal |
| Redis cache | TLS, namespaces, TTL and shared key eviction exist | Production ACL/TLS, failover, invalidation and tenant isolation |
| MongoDB/search | New adapters, typed capability negotiation | Real service integration including indexes, auth/TLS and failure cases |
| Outbox | Multi-broker routing and end-to-end idempotency contract | Production failover and soak |
| Broker connectors | RabbitMQ native dead-letter-exchange integration as a supported contract; local partitions are already tested | Cross-host TLS/SASL, asymmetric networks, prolonged failover and load SLOs |
| SMTP | Async retries and operator reconciliation; templates and TLS sender exist | Live TLS, bounce and delivery failure handling |
| Scheduling | Cron/calendars, supervised workers and safe OW callbacks | Failure, lease expiry and stale-worker fencing |
| Realtime | Authenticated WebSocket/SSE, bounded buffering and disconnect handling | Slow-client, authorization and shutdown tests |
| GraphQL/OpenAPI/binding | GraphQL, automatic route/schema introspection, typed request/response binding; explicit metadata and validation exist | End-to-end schema and binding tests |
| Outbound HTTP | Controlled egress/DNS, structured retry policy and tracing beyond existing allowlisted HTTPS client | Live approved-target and egress rejection tests |
| Upload/download | Bounded multipart storage and streaming, scanning integration | Size, cancellation, partial-upload cleanup and scanner failure tests |
| Batch | Persisted checkpoints, restart and idempotent chunk processing | Crash/restart and duplicate-work tests |
| HTTP runtime | Multi-worker or async OW runtime, cancellation and graceful drain | Concurrent request isolation and shutdown under load |
| HTTPS deployments | End-to-end proxy behavior, timeouts, quotas, CORS and hardening beyond templates | Representative reverse-proxy failure, recovery and rollback |
| Observability | OpenTelemetry propagation, log correlation and exporter integration; bounded latency histogram in this change | Real Prometheus/OTel deployment and load validation |
| Deployment | Compose/Kubernetes/systemd templates already exist | End-to-end deployments with dependency loss and rollback for each supported target |
| Load/resilience | Turn the short HTTP smoke into sustained and repeatable stress/soak suites | SLOs and crash/restart/cancellation evidence |
| Supply chain | Vulnerability/secret scanning, enforceable dependency pins, signing and reproducibility beyond SBOM/Dependabot | Artifact provenance and reproducibility verification |
| DR/upgrade | Finish the disaster recovery runbook and upgrade/rollback drills | Production-scale PITR, failover, measured RPO/RTO |
| Final acceptance | Enforce coverage thresholds and maintain release checklist | Independent external sign-off and documented acceptance |

Suggested dependency order: first stabilize HTTP lifecycle and observability;
then browser authentication, authorization and request binding; then durable
data and worker features. Run operational drills and independent review
against a pinned release candidate, not an earlier green pull request.
