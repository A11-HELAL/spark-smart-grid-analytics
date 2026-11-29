"""Small helpers to move files into storage (HDFS or a local folder) and measure sizes."""

import os
import shutil
import subprocess
from typing import Iterable


def _local_path(uri: str) -> str:
    return uri[len("file://"):] if uri.startswith("file://") else uri


def stage_files(local_files: Iterable[str], dest_uri_dir: str) -> None:
    """Copy local files into dest_uri_dir (hdfs://... or file://...)."""
    local_files = list(local_files)
    if dest_uri_dir.startswith("hdfs://"):
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", dest_uri_dir], check=True)
        subprocess.run(["hdfs", "dfs", "-put", "-f", *local_files, dest_uri_dir], check=True)
    else:
        dest = _local_path(dest_uri_dir)
        os.makedirs(dest, exist_ok=True)
        for f in local_files:
            shutil.copy(f, dest)


def dir_size_bytes(uri: str) -> int:
    """Total size in bytes of a file/folder on HDFS or the local filesystem."""
    if uri.startswith("hdfs://"):
        out = subprocess.run(["hdfs", "dfs", "-du", "-s", uri], capture_output=True, text=True, check=True).stdout
        return int(out.split()[0])
    path = _local_path(uri)
    if os.path.isfile(path):
        return os.path.getsize(path)
    return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(path) for f in fs)
