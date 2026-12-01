# Architecture Overview: go-duck-hybrid-test

## Storage & Persistence
- **Relational Store**: PostgreSQL (GORM) is the primary persistence engine.
- **Multitenancy**: Enabled (Database-per-tenant, via X-Tenant-ID header)

## Real-time & Eventing
- **MQTT**: Enabled
- **NATS**: Disabled
- **Redis Caching**: Enabled

## Universal Storage Mesh
- **Active**: No

## Authorization
- **DuckGuard ACL (Federated Access Matrix)**: Enabled. `middleware/access_policy.go` is registered globally, ahead of the route groups, so it governs root-level public routes as well as authenticated ones.
- **Rule Store**: the matrix (`endpoint x method x realm role x user identity`) lives in the master registry's `access_policies` table (see `migrations/sql/00002_init_access_policy.sql`), so one rule set covers every silo. Cached in-process for 10s and administered via `/management/access-policy`.
- **Default**: An endpoint that no rule mentions is ALLOWED — the engine is purely additive until an operator writes a rule.

## Observability
- **Elasticsearch Sync**: Disabled
- **OpenTelemetry**: Disabled

## Deployment (Kubernetes)
- **Network Isolation**: Strict per-service isolated namespaces (e.g., `[shortName]-[service]-k8s`).
- **Internal Routing**: Services communicate via explicit Fully Qualified Domain Names (FQDN).
- **External Exposure**: Infrastructure services are exposed via explicit NodePort mappings (Range: 30000+).
- **Self-Contained Manifests**: All manifests inject their own `kind: Namespace` block for auto-provisioning.
- **Cloud-Native Config**: Application configurations and secrets are injected directly into Kubernetes `ConfigMap` and `Secret` volumes.
- **Autoscaling (HPA)**: The application deployment natively targets a `HorizontalPodAutoscaler` based on CPU/Memory requests and limits.
