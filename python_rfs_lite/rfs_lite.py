#!/usr/bin/env python3
"""
Lightweight Python migration helper inspired by OpenSearch Migration Assistant RFS flow.

Goals:
- No Kafka / no live replay
- Snapshot repository registration (S3 or filesystem)
- Snapshot creation and status polling
- Worker coordination index naming aligned with `.migrations_working_state`

Note:
This intentionally does not implement Lucene segment extraction from snapshots. The original
repository does this in Java with Lucene internals. In Python, this file provides a practical
control-plane scaffold and a plug-in point (`extract_docs_from_shard`) for your chosen extractor.
"""

from __future__ import annotations

import argparse
import base64
import dataclasses
import json
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Dict, Iterable, List, Optional


COORDINATOR_INDEX_BASENAME = ".migrations_working_state"


@dataclasses.dataclass
class ClusterAuth:
    username: Optional[str] = None
    password: Optional[str] = None


@dataclasses.dataclass
class ClusterConfig:
    endpoint: str
    insecure: bool = False
    auth: ClusterAuth = dataclasses.field(default_factory=ClusterAuth)


class OpenSearchHttpClient:
    def __init__(self, config: ClusterConfig):
        self.config = config
        self._ssl_context = None
        if config.endpoint.startswith("https") and config.insecure:
            self._ssl_context = ssl._create_unverified_context()

    def _request(self, method: str, path: str, body: Optional[dict] = None) -> dict:
        url = urllib.parse.urljoin(self.config.endpoint.rstrip("/") + "/", path.lstrip("/"))
        data = None
        headers = {"Content-Type": "application/json"}

        if self.config.auth.username and self.config.auth.password:
            token = base64.b64encode(
                f"{self.config.auth.username}:{self.config.auth.password}".encode("utf-8")
            ).decode("ascii")
            headers["Authorization"] = f"Basic {token}"

        if body is not None:
            data = json.dumps(body).encode("utf-8")

        req = urllib.request.Request(url=url, method=method, headers=headers, data=data)
        try:
            with urllib.request.urlopen(req, context=self._ssl_context, timeout=60) as resp:
                raw = resp.read().decode("utf-8")
                if not raw:
                    return {}
                return json.loads(raw)
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", errors="ignore")
            raise RuntimeError(f"HTTP {e.code} for {method} {url}: {detail}") from e
        except urllib.error.URLError as e:
            raise RuntimeError(f"Connection error for {method} {url}: {e}") from e

    def put(self, path: str, body: Optional[dict] = None) -> dict:
        return self._request("PUT", path, body)

    def get(self, path: str) -> dict:
        return self._request("GET", path)

    def post(self, path: str, body: Optional[dict] = None) -> dict:
        return self._request("POST", path, body)


@dataclasses.dataclass
class SnapshotConfig:
    snapshot_name: str
    snapshot_repo_name: str
    include_global_state: bool = True
    index_allowlist: Optional[List[str]] = None
    compression_enabled: bool = False


class SnapshotCreator:
    def __init__(self, client: OpenSearchHttpClient, cfg: SnapshotConfig):
        self.client = client
        self.cfg = cfg

    def register_repo(self, repo_body: dict) -> dict:
        return self.client.put(f"/_snapshot/{self.cfg.snapshot_repo_name}", repo_body)

    def create_snapshot(self) -> dict:
        indices = "_all" if not self.cfg.index_allowlist else ",".join(self.cfg.index_allowlist)
        body = {
            "indices": indices,
            "ignore_unavailable": True,
            "include_global_state": self.cfg.include_global_state,
        }
        return self.client.put(f"/_snapshot/{self.cfg.snapshot_repo_name}/{self.cfg.snapshot_name}", body)

    def get_snapshot_status(self) -> str:
        response = self.client.get(f"/_snapshot/{self.cfg.snapshot_repo_name}/{self.cfg.snapshot_name}")
        snapshots = response.get("snapshots", [])
        if not snapshots:
            raise RuntimeError(f"Snapshot {self.cfg.snapshot_name} not found")
        return snapshots[0].get("state", "UNKNOWN")

    def wait_for_completion(self, poll_seconds: int = 2) -> None:
        while True:
            state = self.get_snapshot_status()
            if state == "SUCCESS":
                return
            if state not in ("IN_PROGRESS", "STARTED"):
                raise RuntimeError(f"Snapshot failed/unknown state: {state}")
            time.sleep(poll_seconds)


class S3SnapshotCreator(SnapshotCreator):
    def __init__(
        self,
        client: OpenSearchHttpClient,
        cfg: SnapshotConfig,
        s3_repo_uri: str,
        s3_region: str,
        s3_endpoint: Optional[str] = None,
        s3_role_arn: Optional[str] = None,
        max_snapshot_rate_mb_per_node: Optional[int] = None,
    ):
        super().__init__(client, cfg)
        self.s3_repo_uri = s3_repo_uri
        self.s3_region = s3_region
        self.s3_endpoint = s3_endpoint
        self.s3_role_arn = s3_role_arn
        self.max_snapshot_rate_mb_per_node = max_snapshot_rate_mb_per_node

    @property
    def bucket_name(self) -> str:
        return self.s3_repo_uri.split("/")[2]

    @property
    def base_path(self) -> Optional[str]:
        third_slash = self.s3_repo_uri.find("/", 5)
        if third_slash == -1:
            return None
        raw = self.s3_repo_uri[third_slash + 1 :]
        return raw[:-1] if raw.endswith("/") else raw

    def register(self) -> dict:
        settings: Dict[str, object] = {
            "bucket": self.bucket_name,
            "region": self.s3_region,
            "compress": self.cfg.compression_enabled,
        }
        if self.base_path:
            settings["base_path"] = self.base_path
        if self.s3_role_arn:
            settings["role_arn"] = self.s3_role_arn
        if self.s3_endpoint:
            settings["endpoint"] = self.s3_endpoint
        if self.max_snapshot_rate_mb_per_node is not None:
            settings["max_snapshot_bytes_per_sec"] = f"{self.max_snapshot_rate_mb_per_node}mb"

        body = {"type": "s3", "settings": settings}
        return self.register_repo(body)


class FileSystemSnapshotCreator(SnapshotCreator):
    def __init__(self, client: OpenSearchHttpClient, cfg: SnapshotConfig, repo_path: str):
        super().__init__(client, cfg)
        self.repo_path = repo_path

    def register(self) -> dict:
        body = {
            "type": "fs",
            "settings": {
                "location": self.repo_path,
                "compress": self.cfg.compression_enabled,
            },
        }
        return self.register_repo(body)


class RfsLiteWorker:
    """
    Lightweight worker scaffold.

    The Java RFS implementation extracts documents from snapshot shard lucene files and reindexes
    them to target. This class preserves the orchestration shape while leaving extraction as a plug-in.
    """

    def __init__(self, target_client: OpenSearchHttpClient, coordinator_suffix: str = ""):
        self.target_client = target_client
        self.coordinator_index = COORDINATOR_INDEX_BASENAME + (f"_{coordinator_suffix}" if coordinator_suffix else "")

    def ensure_coordination_index(self) -> None:
        # Minimal create-if-missing behavior; mapping can be enhanced per your workload.
        body = {
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {"dynamic": True},
        }
        try:
            self.target_client.put(f"/{self.coordinator_index}", body)
        except RuntimeError as e:
            if "resource_already_exists_exception" not in str(e):
                raise

    def extract_docs_from_shard(self, shard_ref: dict) -> Iterable[dict]:
        """
        Plug-in point.

        Implement this function with your extraction strategy:
        - If you keep Java Lucene readers, call them via subprocess.
        - Or produce ndjson docs from your own extractor and stream here.
        """
        raise NotImplementedError("Implement shard extraction for your environment")

    def bulk_index_docs(self, index_name: str, docs: Iterable[dict], chunk_size: int = 500) -> None:
        # Uses /_bulk with explicit _id (idempotent overwrite behavior by id)
        batch: List[dict] = []
        for doc in docs:
            batch.append(doc)
            if len(batch) >= chunk_size:
                self._send_bulk(index_name, batch)
                batch.clear()
        if batch:
            self._send_bulk(index_name, batch)

    def _send_bulk(self, index_name: str, docs: List[dict]) -> None:
        lines = []
        for d in docs:
            doc_id = d.get("_id")
            source = d.get("_source", d)
            lines.append(json.dumps({"index": {"_index": index_name, "_id": doc_id}}))
            lines.append(json.dumps(source))
        body = "\n".join(lines) + "\n"

        # Manual bulk call because /_bulk accepts NDJSON
        url = urllib.parse.urljoin(self.target_client.config.endpoint.rstrip("/") + "/", "_bulk")
        headers = {"Content-Type": "application/x-ndjson"}
        if self.target_client.config.auth.username and self.target_client.config.auth.password:
            token = base64.b64encode(
                f"{self.target_client.config.auth.username}:{self.target_client.config.auth.password}".encode("utf-8")
            ).decode("ascii")
            headers["Authorization"] = f"Basic {token}"

        req = urllib.request.Request(url=url, method="POST", headers=headers, data=body.encode("utf-8"))
        with urllib.request.urlopen(req, context=self.target_client._ssl_context, timeout=120) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            if payload.get("errors"):
                raise RuntimeError(f"Bulk indexing had errors: {json.dumps(payload)[:2000]}")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="RFS-lite snapshot helper")
    sub = p.add_subparsers(dest="cmd", required=True)

    snapshot = sub.add_parser("create-snapshot", help="Register repo and create snapshot")
    snapshot.add_argument("--source-endpoint", required=True)
    snapshot.add_argument("--source-username")
    snapshot.add_argument("--source-password")
    snapshot.add_argument("--source-insecure", action="store_true")

    snapshot.add_argument("--snapshot-name", required=True)
    snapshot.add_argument("--snapshot-repo-name", required=True)
    snapshot.add_argument("--include-global-state", action="store_true", default=True)
    snapshot.add_argument("--compression-enabled", action="store_true", default=False)
    snapshot.add_argument("--index-allowlist", nargs="*")
    snapshot.add_argument("--no-wait", action="store_true")

    mode = snapshot.add_mutually_exclusive_group(required=True)
    mode.add_argument("--s3-repo-uri")
    mode.add_argument("--file-system-repo-path")

    snapshot.add_argument("--s3-region")
    snapshot.add_argument("--s3-endpoint")
    snapshot.add_argument("--s3-role-arn")
    snapshot.add_argument("--max-snapshot-rate-mb-per-node", type=int)

    return p


def run_create_snapshot(args: argparse.Namespace) -> None:
    source = OpenSearchHttpClient(
        ClusterConfig(
            endpoint=args.source_endpoint,
            insecure=args.source_insecure,
            auth=ClusterAuth(username=args.source_username, password=args.source_password),
        )
    )
    base_cfg = SnapshotConfig(
        snapshot_name=args.snapshot_name,
        snapshot_repo_name=args.snapshot_repo_name,
        include_global_state=args.include_global_state,
        index_allowlist=args.index_allowlist,
        compression_enabled=args.compression_enabled,
    )

    if args.s3_repo_uri:
        if not args.s3_region:
            raise SystemExit("--s3-region is required when --s3-repo-uri is used")
        creator = S3SnapshotCreator(
            source,
            base_cfg,
            s3_repo_uri=args.s3_repo_uri,
            s3_region=args.s3_region,
            s3_endpoint=args.s3_endpoint,
            s3_role_arn=args.s3_role_arn,
            max_snapshot_rate_mb_per_node=args.max_snapshot_rate_mb_per_node,
        )
    else:
        creator = FileSystemSnapshotCreator(source, base_cfg, repo_path=args.file_system_repo_path)

    print("Registering snapshot repo...")
    creator.register()
    print("Creating snapshot...")
    creator.create_snapshot()

    if not args.no_wait:
        print("Waiting for snapshot completion...")
        creator.wait_for_completion()
        print("Snapshot completed successfully")
    else:
        print("Snapshot request submitted (no wait)")


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    if args.cmd == "create-snapshot":
        run_create_snapshot(args)
    else:
        raise SystemExit(f"Unknown command: {args.cmd}")


if __name__ == "__main__":
    main()
