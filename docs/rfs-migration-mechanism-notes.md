# Notes: How OpenSearch Migration Assistant uses Snapshot and RFS

This short note summarizes the migration mechanics already documented in this repository:

1. **Snapshot creation** uses the `CreateSnapshot` tool, which can register either:
   - an **S3 repository** (`--s3-repo-uri`, `--s3-region`, optional endpoint/role)
   - or a **filesystem repository** (`--file-system-repo-path`)
2. **Metadata migration** is treated as a separate stage from document movement.
3. **RFS document migration** then reads the snapshot shard-by-shard and reindexes docs to target.
4. **Coordination state** for distributed workers is stored on the target cluster in `.migrations_working_state`.

For detailed behavior, refer to:
- `RFS/docs/DESIGN.md`
- `RFS/docs/SNAPSHOT_READING.md`
- `CreateSnapshot/README.md`
- `DocumentsFromSnapshotMigration/README.md`
- workflow templates under `orchestrationSpecs/packages/migration-workflow-templates/src/workflowTemplates/`
