#!/usr/bin/env python3
"""
Hybrid lightweight migration orchestrator.

This tool keeps orchestration lightweight in Python while delegating the most
complex logic (snapshot parsing + Lucene extraction + metadata transforms) to
existing Java tools from this repository.

Pipeline (no Kafka / no live replay):
1) Create snapshot (optional)
2) Migrate metadata
3) Migrate documents shard-by-shard until no work left
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import shlex
import subprocess
import sys
from pathlib import Path
from typing import Dict, List, Optional


NO_WORK_LEFT_EXIT_CODE = 3  # DocumentsFromSnapshotMigration uses this to indicate completion


@dataclasses.dataclass
class AuthConfig:
    username: Optional[str] = None
    password: Optional[str] = None
    aws_region: Optional[str] = None
    aws_service_signing_name: Optional[str] = None
    insecure: bool = False


@dataclasses.dataclass
class ClusterConfig:
    host: str
    auth: AuthConfig


@dataclasses.dataclass
class S3Config:
    repo_uri: str
    region: str
    local_dir: str
    endpoint: Optional[str] = None
    role_arn: Optional[str] = None
    access_key_id: Optional[str] = None
    secret_access_key: Optional[str] = None
    session_token: Optional[str] = None


@dataclasses.dataclass
class SnapshotConfig:
    name: str
    repo_name: str
    use_s3: bool
    filesystem_repo_path: Optional[str] = None
    s3: Optional[S3Config] = None
    create_if_missing: bool = True
    include_global_state: bool = True
    compression_enabled: bool = False
    index_allowlist: Optional[List[str]] = None
    max_snapshot_rate_mb_per_node: Optional[int] = None


@dataclasses.dataclass
class WorkspaceConfig:
    lucene_dir: str


@dataclasses.dataclass
class MigrationConfig:
    source: ClusterConfig
    target: ClusterConfig
    snapshot: SnapshotConfig
    workspace: WorkspaceConfig


class ConfigError(RuntimeError):
    pass


def _required(d: Dict, key: str):
    if key not in d:
        raise ConfigError(f"Missing required key: {key}")
    return d[key]


def load_config(path: Path) -> MigrationConfig:
    with path.open("r", encoding="utf-8") as f:
        raw = json.load(f)

    source_raw = _required(raw, "source")
    target_raw = _required(raw, "target")
    snapshot_raw = _required(raw, "snapshot")
    workspace_raw = _required(raw, "workspace")

    def parse_auth(obj: Dict) -> AuthConfig:
        auth_obj = obj.get("auth", {})
        return AuthConfig(
            username=auth_obj.get("username"),
            password=auth_obj.get("password"),
            aws_region=auth_obj.get("aws_region"),
            aws_service_signing_name=auth_obj.get("aws_service_signing_name"),
            insecure=bool(auth_obj.get("insecure", False)),
        )

    source = ClusterConfig(host=_required(source_raw, "host"), auth=parse_auth(source_raw))
    target = ClusterConfig(host=_required(target_raw, "host"), auth=parse_auth(target_raw))

    use_s3 = bool(snapshot_raw.get("use_s3", True))
    s3_cfg = None
    if use_s3:
        s3_raw = _required(snapshot_raw, "s3")
        s3_cfg = S3Config(
            repo_uri=_required(s3_raw, "repo_uri"),
            region=_required(s3_raw, "region"),
            local_dir=_required(s3_raw, "local_dir"),
            endpoint=s3_raw.get("endpoint"),
            role_arn=s3_raw.get("role_arn"),
            access_key_id=s3_raw.get("access_key_id"),
            secret_access_key=s3_raw.get("secret_access_key"),
            session_token=s3_raw.get("session_token"),
        )

    snapshot = SnapshotConfig(
        name=_required(snapshot_raw, "name"),
        repo_name=_required(snapshot_raw, "repo_name"),
        use_s3=use_s3,
        filesystem_repo_path=snapshot_raw.get("filesystem_repo_path"),
        s3=s3_cfg,
        create_if_missing=bool(snapshot_raw.get("create_if_missing", True)),
        include_global_state=bool(snapshot_raw.get("include_global_state", True)),
        compression_enabled=bool(snapshot_raw.get("compression_enabled", False)),
        index_allowlist=snapshot_raw.get("index_allowlist"),
        max_snapshot_rate_mb_per_node=snapshot_raw.get("max_snapshot_rate_mb_per_node"),
    )

    if not snapshot.use_s3 and not snapshot.filesystem_repo_path:
        raise ConfigError("snapshot.filesystem_repo_path is required when snapshot.use_s3=false")

    workspace = WorkspaceConfig(lucene_dir=_required(workspace_raw, "lucene_dir"))
    return MigrationConfig(source=source, target=target, snapshot=snapshot, workspace=workspace)


class JavaToolRunner:
    def __init__(self, repo_root: Path, dry_run: bool = False):
        self.repo_root = repo_root
        self.dry_run = dry_run

    def _run(self, module_task: str, args: List[str], env: Optional[Dict[str, str]] = None, allow_exit_codes=None) -> int:
        allow_exit_codes = allow_exit_codes or {0}
        cmd = ["./gradlew", module_task, f"--args={shlex.join(args)}"]
        print("\n$", " ".join(cmd))
        if self.dry_run:
            return 0

        run_env = os.environ.copy()
        if env:
            run_env.update(env)
        proc = subprocess.run(cmd, cwd=self.repo_root, env=run_env)
        if proc.returncode not in allow_exit_codes:
            raise RuntimeError(f"Command failed with exit code {proc.returncode}: {' '.join(cmd)}")
        return proc.returncode

    def create_snapshot(self, cfg: MigrationConfig) -> None:
        args = [
            "--snapshot-name", cfg.snapshot.name,
            "--snapshot-repo-name", cfg.snapshot.repo_name,
            "--source-host", cfg.source.host,
        ]
        args.extend(_cluster_auth_args("source", cfg.source.auth))

        if cfg.snapshot.include_global_state:
            args.extend(["--include-global-state", "true"])
        if cfg.snapshot.compression_enabled:
            args.append("--compression-enabled")
        if cfg.snapshot.index_allowlist:
            args.extend(["--index-allowlist", ",".join(cfg.snapshot.index_allowlist)])
        if cfg.snapshot.max_snapshot_rate_mb_per_node is not None:
            args.extend(["--max-snapshot-rate-mb-per-node", str(cfg.snapshot.max_snapshot_rate_mb_per_node)])

        if cfg.snapshot.use_s3:
            s3 = cfg.snapshot.s3
            assert s3
            args.extend(["--s3-repo-uri", s3.repo_uri, "--s3-region", s3.region])
            if s3.endpoint:
                args.extend(["--s3-endpoint", s3.endpoint])
            if s3.role_arn:
                args.extend(["--s3-role-arn", s3.role_arn])
            self._run("CreateSnapshot:run", args, env=_aws_env(s3))
        else:
            args.extend(["--file-system-repo-path", cfg.snapshot.filesystem_repo_path])
            self._run("CreateSnapshot:run", args)

    def migrate_metadata(self, cfg: MigrationConfig) -> None:
        args = [
            "migrate",
            "--snapshot-name", cfg.snapshot.name,
            "--target-host", cfg.target.host,
        ]
        args.extend(_cluster_auth_args("target", cfg.target.auth))

        if cfg.snapshot.use_s3:
            s3 = cfg.snapshot.s3
            assert s3
            args.extend([
                "--s3-local-dir", s3.local_dir,
                "--s3-repo-uri", s3.repo_uri,
                "--s3-region", s3.region,
            ])
            if s3.endpoint:
                args.extend(["--s3-endpoint", s3.endpoint])
            self._run("MetadataMigration:run", args, env=_aws_env(s3))
        else:
            args.extend(["--file-system-repo-path", cfg.snapshot.filesystem_repo_path])
            self._run("MetadataMigration:run", args)

    def migrate_documents_until_complete(self, cfg: MigrationConfig) -> None:
        args = [
            "--snapshot-name", cfg.snapshot.name,
            "--lucene-dir", cfg.workspace.lucene_dir,
            "--target-host", cfg.target.host,
        ]
        args.extend(_cluster_auth_args("target", cfg.target.auth))

        env = None
        if cfg.snapshot.use_s3:
            s3 = cfg.snapshot.s3
            assert s3
            args.extend([
                "--s3-local-dir", s3.local_dir,
                "--s3-repo-uri", s3.repo_uri,
                "--s3-region", s3.region,
            ])
            env = _aws_env(s3)
        else:
            args.extend(["--snapshot-local-dir", cfg.snapshot.filesystem_repo_path])

        iteration = 0
        while True:
            iteration += 1
            print(f"\n--- Documents migration iteration {iteration} ---")
            code = self._run(
                "DocumentsFromSnapshotMigration:run",
                args,
                env=env,
                allow_exit_codes={0, NO_WORK_LEFT_EXIT_CODE},
            )
            if code == NO_WORK_LEFT_EXIT_CODE:
                print("No work left. Document migration is complete.")
                break


def _cluster_auth_args(prefix: str, auth: AuthConfig) -> List[str]:
    args: List[str] = []
    if auth.username:
        args.extend([f"--{prefix}-username", auth.username])
    if auth.password:
        args.extend([f"--{prefix}-password", auth.password])
    if auth.aws_region:
        args.extend([f"--{prefix}-aws-region", auth.aws_region])
    if auth.aws_service_signing_name:
        args.extend([f"--{prefix}-aws-service-signing-name", auth.aws_service_signing_name])
    if auth.insecure:
        args.append(f"--{prefix}-insecure")
    return args


def _aws_env(s3: S3Config) -> Dict[str, str]:
    env = {}
    if s3.access_key_id:
        env["AWS_ACCESS_KEY_ID"] = s3.access_key_id
    if s3.secret_access_key:
        env["AWS_SECRET_ACCESS_KEY"] = s3.secret_access_key
    if s3.session_token:
        env["AWS_SESSION_TOKEN"] = s3.session_token
    return env


def ensure_dirs(cfg: MigrationConfig) -> None:
    Path(cfg.workspace.lucene_dir).mkdir(parents=True, exist_ok=True)
    if cfg.snapshot.use_s3 and cfg.snapshot.s3:
        Path(cfg.snapshot.s3.local_dir).mkdir(parents=True, exist_ok=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Python lightweight orchestrator for Java RFS tools")
    parser.add_argument("--config", required=True, help="Path to migration config JSON")
    parser.add_argument("--repo-root", default=".", help="Path to opensearch-migrations repository root")
    parser.add_argument("--dry-run", action="store_true", help="Print commands without running them")

    parser.add_argument(
        "--phase",
        choices=["all", "snapshot", "metadata", "documents"],
        default="all",
        help="Run specific phase only",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    cfg = load_config(Path(args.config))
    ensure_dirs(cfg)
    runner = JavaToolRunner(repo_root=Path(args.repo_root), dry_run=args.dry_run)

    if args.phase in ("all", "snapshot") and cfg.snapshot.create_if_missing:
        runner.create_snapshot(cfg)

    if args.phase in ("all", "metadata"):
        runner.migrate_metadata(cfg)

    if args.phase in ("all", "documents"):
        runner.migrate_documents_until_complete(cfg)

    print("\nMigration pipeline finished.")


if __name__ == "__main__":
    main()
