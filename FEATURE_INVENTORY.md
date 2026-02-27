# OpenSearch Migration Assistant - Feature Inventory

This document captures a repository-wide feature inventory for the official `opensearch-migrations` toolchain, organized by capability area and implementation module.

## 1) End-to-end migration workflow features

- Guided migration workflow that combines metadata migration, bulk data migration, live traffic replay, and traffic cutover utilities.
- Supports both **upgrade** and **migration** scenarios across Elasticsearch and OpenSearch major versions.
- Supports **skip-level migrations** (multi-major jumps) and documented downgrade scenarios.
- Zero/low-downtime migration patterns by replaying real production traffic and switching client routing.
- Rollback-friendly migration approach by validating target behavior before full traffic swing.

## 2) Compatibility and migration-path features

- Declared source compatibility includes Elasticsearch 1.x-8.x and OpenSearch 1.x-3.x (with target-version matrix constraints).
- Declared target support across OpenSearch major versions with platform flexibility:
  - self-managed cloud
  - self-managed on-premises
  - managed offerings (including Amazon OpenSearch Service)
- Explicitly documented performance envelopes and throughput reference numbers for RFS and traffic replay.

## 3) Metadata Migration features (`MetadataMigration`)

### Core commands and lifecycle
- `evaluate` mode to inspect source metadata and produce migration candidate lists.
- `migrate` mode to apply selected metadata to target cluster.
- Lifecycle model: Evaluate -> Configure -> Migrate -> Verify.

### Metadata object coverage
- Index templates and component templates migration.
- Index and alias migration.
- Cluster metadata inspection from either source cluster APIs or snapshots.

### Safety and operability
- Idempotent behavior for re-runs (already-migrated objects are not recreated).
- Issue detection/reporting before migration execution.
- Filtering and transformation-aware previews so users can validate scope before writes.

### Compatibility handling
- Built-in handling for mapping type deprecation/removal between older Elasticsearch and newer OpenSearch.
- Breaking-change-aware transformation flow during migration planning.

### Output and integration
- Structured console output for candidates, migrated items, and detected issues.
- Native integration into Migration Console command surface.

## 4) Reindex-From-Snapshot (RFS) and document migration features (`RFS`, `DocumentsFromSnapshotMigration`, `CreateSnapshot`)

### Snapshot creation (`CreateSnapshot`)
- Creates source snapshots compatible with RFS expectations (including global metadata).
- Supports snapshot repositories on:
  - S3
  - shared/on-disk file system repositories
- Supports source authentication modes including basic auth and AWS SigV4 contexts.
- Supports configurable snapshot creation throttling rate (`max-snapshot-rate-mb-per-node`).

### Document migration runtime (`DocumentsFromSnapshotMigration` + RFS core)
- Migrates index documents from source snapshots to target clusters.
- Handles migration from snapshot repositories in S3 and filesystem modes.
- Includes configurable disk-space controls for local working sets.
- Includes coordinator retry behavior and conflict-handling options.

### RFS execution model (`RFS/docs/DESIGN.md`)
- Multi-phase worker lifecycle:
  - container startup
  - snapshot creation
  - cluster metadata migration
  - index migration
  - document migration
- Coordination via a **Coordinating Metadata Store (CMS)**.
- Work lease system with one-lease-at-a-time ownership and backoff behavior.
- Idempotent successor-item creation patterns to support resilient retries.
- Horizontal worker scaling model via distributed work leasing.

### Data correctness behaviors
- Design notes explicitly describe not mutating pre-existing templates/indices unexpectedly.
- Document writes are overwrite-by-ID compatible with replay/migration semantics.

## 5) Traffic Capture and Replay features (`TrafficCapture`)

### Capture Proxy (`trafficCaptureProxyServer`)
- Intercepts live request traffic between clients and source cluster.
- Captures request/response payload metadata and emits records for downstream replay.
- Supports TLS-aware/proxy-aware deployment patterns.
- Includes documented failure-mode behavior.

### Kafka-based buffering and offload
- Kafka-backed transport of captured traffic records.
- Offloader utilities for persisting Kafka topics/log streams outside the live pipeline.
- Migration Console utilities for exporting captured Kafka traffic (local or S3 gzip outputs).

### Traffic Replayer (`trafficReplayer`)
- Replays captured HTTP traffic against target clusters.
- Netty-based transformation pipeline with request handlers and transformation stages.
- Supports authorization-header handling strategies for replay requests.
- Supports replay timing controls, throttling, horizontal scaling, and result output.

### Replay analytics and verification
- Output model includes request/response comparisons and replay metadata for validation.
- Intended to verify functional parity and operational readiness before cutover.

## 6) Client traffic cutover / swing features (`docs/ClientTrafficSwinging.md`)

- Application Load Balancer (ALB) based weighted traffic routing architecture.
- Controlled traffic movement from source to target during migration stages.
- Supports gradual rollout and risk-managed cutover strategies.

## 7) Transformation framework features (`transformation` + plugin modules)

### Plugin architecture
- Pluggable transformation system with interface + loader modules.
- Standard JS transform package for custom user-defined transformations.

### JSON transformation plugins
- JMESPath-based JSON message transformations.
- JavaScript-based JSON transformations.
- Jolt-based JSON transformations.

### Type mapping sanitization
- Dedicated transformer for legacy multi-type index compatibility.
- Supports static and regex-driven source-index/type -> target-index routing.
- Supports split, merge, and drop behaviors for type migration scenarios.
- Designed to bridge pre-ES6 typed mappings into modern single-type conventions.

## 8) Dashboards and saved-object migration features (`dashboardsSanitizer`, `DashboardsMigration/docs`)

### Dashboard Sanitizer utility
- Sanitizes Kibana exported NDJSON for better OpenSearch Dashboards compatibility.
- Adjusts version metadata and removes unsupported object patterns.
- Supports object categories including dashboard, visualization, search, index-pattern, url, and query.

### Dashboard migration design integration
- Designed for migration console command integration.
- Includes workflow concepts for upload, upgrade, and process management.

## 9) Migration Console and operator UX features (`migrationConsole`, `docs/migration-console.md`)

### Unified operator interface
- Command-line-driven control plane for migration stages.
- Integrates metadata migration, traffic replay workflows, and supporting operations.

### Extensible tool framework
- Cluster tools framework auto-discovers scripts in `tools` directory.
- New tools can be added with standardized argument-definition and execution entrypoints.

### Environment and configuration model
- `services.yaml`-driven environment configuration.
- Middleware/model abstractions for CLI and other interfaces.
- Architecture includes deployment environment, source/target clusters, Kafka, replay services, and shared logs/metrics.

## 10) Deployment and packaging features (`deployment`, `buildImages`, `orchestrationSpecs`, `frontend`)

- Local containerized deployment path (Docker solution).
- AWS deployment path, including CDK-based deployment artifacts and solution packaging.
- Kubernetes deployment assets/charts and environment-specific overlays.
- Argo/workflow orchestration specs for migration automation workflows.
- Docker image build orchestration for frontend and migration services.
- Frontend UI application (Next.js + TypeScript) packaged as a container and integrated in Gradle build.

## 11) Test and validation features (`test`, `jenkinsTests`, per-module tests)

- Extensive module-level unit/integration/long-running tests across migration components.
- Gradle test segmentation (`test`, `slowTest`, `isolatedTest`, `fullTest`) for CI flexibility.
- Test striping support for distributed CI execution buckets.
- Dedicated test fixtures/helpers for reproducible integration scenarios.
- Coverage and code quality integrations (JaCoCo, Spotless, CI pipelines).

## 12) Supporting utilities and libraries (`awsUtilities`, `coreUtilities`, `libraries/*`, `DataGenerator`, `kiro-cli`)

- AWS utility modules for cloud-integrated operations.
- Core shared utility libraries for cross-module functionality.
- Kafka utility libraries and command-line formatter helpers.
- Data generator utility with benchmark-like workloads (`HTTP_LOGS`, `GEONAMES`, `NESTED`, `NYC_TAXIS`) for test clusters.
- Kiro CLI packaging/configuration for migration-assistant prompt workflows and operator assistance.

## 13) Build/engineering platform features (root Gradle + repo conventions)

- Multi-project Gradle build with dynamic inclusion of transformation plugin subprojects.
- Standardized formatting/linting and Java toolchain configuration.
- Docker image build aggregation tasks for major runnable components.
- Weekly release/CI posture with GitHub Actions + Jenkins references.

## Practical recommendation for your internship use case (Elasticsearch -> OpenSearch data migration)

For your stated goal (migrating all data from Elasticsearch to OpenSearch), the core feature stack to prioritize is:

1. Metadata preflight + migration (`console metadata evaluate`, then `migrate`).
2. Snapshot creation (`CreateSnapshot`) and data movement with `DocumentsFromSnapshotMigration`/RFS.
3. Type mapping sanitization transformer when migrating legacy typed indices.
4. Traffic capture + replay for production-like validation.
5. Controlled traffic swing/cutover once correctness and performance checks pass.

