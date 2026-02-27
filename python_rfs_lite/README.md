# python_rfs_lite

Lightweight Python entrypoints for migration, based on this repository's RFS design.

## What to use

- `hybrid_migrator.py` (**recommended**): orchestration in Python, heavy logic in official Java tools.
- `rfs_lite.py`: minimal pure-Python control-plane prototype.

If you want behavior closest to the official project while staying lightweight, use `hybrid_migrator.py`.

## Why `hybrid_migrator.py` is practical

It reuses these official tools from this repository:
- `CreateSnapshot`
- `MetadataMigration`
- `DocumentsFromSnapshotMigration`

So you keep the same migration logic (including Lucene snapshot parsing implemented by Java modules), but the operator UX is simplified to one Python config + one command.

## Quick start

1) Copy config template:

```bash
cp python_rfs_lite/config.example.json /tmp/migration.config.json
```

2) Edit credentials/hosts/S3 values in `/tmp/migration.config.json`.

3) Run full pipeline:

```bash
python3 python_rfs_lite/hybrid_migrator.py \
  --config /tmp/migration.config.json \
  --repo-root /workspace/opensearch-migrations
```

## Phases

Run all phases:
- snapshot (optional via `snapshot.create_if_missing`)
- metadata migration
- documents migration loop (until no work left)

Or run one phase:

```bash
python3 python_rfs_lite/hybrid_migrator.py --config /tmp/migration.config.json --phase snapshot
python3 python_rfs_lite/hybrid_migrator.py --config /tmp/migration.config.json --phase metadata
python3 python_rfs_lite/hybrid_migrator.py --config /tmp/migration.config.json --phase documents
```

## Dry run

```bash
python3 python_rfs_lite/hybrid_migrator.py --config /tmp/migration.config.json --dry-run
```

## Notes

- No Kafka/live replay in this tool.
- For S3 access, either:
  - put AWS creds in the config (`access_key_id`, `secret_access_key`, `session_token`), or
  - leave null and rely on environment/instance profile.
- Document migration loops until Java tool exits with code `3` (no work left).
