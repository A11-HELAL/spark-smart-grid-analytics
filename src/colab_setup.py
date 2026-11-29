"""Shared one-time environment setup for Google Colab (Java + Hadoop HDFS + PySpark).

Every notebook calls `setup_environment()` instead of repeating the install cells.
The function is idempotent: running it twice (or after a Colab restart of the
cell, not the runtime) skips whatever is already installed/running.

Usage (first cell of any notebook, after cloning the repo):

    from src.colab_setup import setup_environment
    setup_environment()

Local mode: if the env var SMARTGRID_BASE is set (e.g. file:///tmp/smartgrid),
nothing is installed and notebooks read/write that folder instead of HDFS.
"""

import os
import subprocess
import time

HADOOP_VERSION = "3.4.1"
HADOOP_HOME = "/usr/local/hadoop"
# Hadoop 3.4.1 daemons/CLI run on Java 11 (set inside hadoop-env.sh).
JAVA_HOME = "/usr/lib/jvm/java-11-openjdk-amd64"
# PySpark (4.x on Colab's Python 3.13) needs Java 17+, so Spark gets its own JAVA_HOME.
SPARK_JAVA_CANDIDATES = ("/usr/lib/jvm/java-21-openjdk-amd64", "/usr/lib/jvm/java-17-openjdk-amd64")
HDFS_DIRS = ("/raw", "/cleaned", "/analytics")


def _sh(cmd: str, check: bool = True, quiet: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        shell=True,
        check=check,
        executable="/bin/bash",
        stdout=subprocess.DEVNULL if quiet else None,
        stderr=subprocess.STDOUT if quiet else None,
    )


def _spark_java_home() -> str:
    """Java 17+/21 for PySpark; installs OpenJDK 17 if none is present."""
    for cand in SPARK_JAVA_CANDIDATES:
        if os.path.isdir(cand):
            return cand
    print("[setup] Installing OpenJDK 17 for PySpark ...")
    _sh("apt-get update -qq && apt-get install -y -qq openjdk-17-jdk-headless")
    return SPARK_JAVA_CANDIDATES[1]


def _set_env() -> None:
    os.environ["JAVA_HOME"] = JAVA_HOME  # used while installing/starting Hadoop
    os.environ["HADOOP_HOME"] = HADOOP_HOME
    os.environ["HADOOP_CONF_DIR"] = f"{HADOOP_HOME}/etc/hadoop"
    for var in ("HDFS_NAMENODE_USER", "HDFS_DATANODE_USER", "HDFS_SECONDARYNAMENODE_USER"):
        os.environ[var] = "root"
    for extra in (f"{HADOOP_HOME}/bin", f"{HADOOP_HOME}/sbin"):
        if extra not in os.environ["PATH"]:
            os.environ["PATH"] += f":{extra}"


def _install_java_and_hadoop() -> None:
    if not os.path.isdir(JAVA_HOME):
        print("[setup] Installing OpenJDK 11 ...")
        _sh("apt-get update -qq && apt-get install -y -qq openjdk-11-jdk-headless")
    if not os.path.isdir(HADOOP_HOME):
        print(f"[setup] Downloading Hadoop {HADOOP_VERSION} ...")
        url = f"https://archive.apache.org/dist/hadoop/common/hadoop-{HADOOP_VERSION}/hadoop-{HADOOP_VERSION}.tar.gz"
        _sh(f"wget -q -nc {url} -O /tmp/hadoop.tgz")
        _sh(f"tar -xzf /tmp/hadoop.tgz -C /usr/local/ && mv /usr/local/hadoop-{HADOOP_VERSION} {HADOOP_HOME}")


def _write_hadoop_config() -> None:
    conf_dir = f"{HADOOP_HOME}/etc/hadoop"
    with open(f"{conf_dir}/hadoop-env.sh", "a") as f:
        f.write(f"\nexport JAVA_HOME={JAVA_HOME}\n")
    core_site = """<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://localhost:9000</value></property>
</configuration>"""
    hdfs_site = """<?xml version="1.0"?>
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file:///tmp/hadoop-root/dfs/name</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:///tmp/hadoop-root/dfs/data</value></property>
</configuration>"""
    with open(f"{conf_dir}/core-site.xml", "w") as f:
        f.write(core_site)
    with open(f"{conf_dir}/hdfs-site.xml", "w") as f:
        f.write(hdfs_site)


def _hdfs_running() -> bool:
    out = subprocess.run("jps", shell=True, capture_output=True, text=True).stdout
    return "NameNode" in out and "DataNode" in out


def _start_hdfs() -> None:
    if _hdfs_running():
        print("[setup] HDFS already running.")
        return
    if not os.path.isdir("/tmp/hadoop-root/dfs/name"):
        _write_hadoop_config()
        _sh("hdfs namenode -format -force -nonInteractive")
    _sh("hdfs --daemon start namenode")
    _sh("hdfs --daemon start datanode")
    for _ in range(30):  # wait until HDFS accepts commands (leaves safe mode)
        if _sh("hdfs dfsadmin -safemode wait", check=False).returncode == 0:
            break
        time.sleep(2)
    print("[setup] HDFS started.")


def setup_environment() -> None:
    """Install and start everything the notebooks need (idempotent)."""
    if os.environ.get("SMARTGRID_BASE"):
        print(f"[setup] Local mode -> using {os.environ['SMARTGRID_BASE']} (no Hadoop install).")
        return

    _set_env()
    _install_java_and_hadoop()
    _start_hdfs()
    _sh(f"hdfs dfs -mkdir -p {' '.join(HDFS_DIRS)}")

    try:
        import pyspark  # noqa: F401
    except ImportError:
        print("[setup] Installing pyspark ...")
        _sh("pip install -q pyspark")

    # From here on, new JVMs started from Python (i.e. Spark) use Java 17+.
    # Hadoop CLI commands still use Java 11 because hadoop-env.sh overrides JAVA_HOME.
    os.environ["JAVA_HOME"] = _spark_java_home()
    print("[setup] Ready: HDFS layers", ", ".join(HDFS_DIRS))
