import os
import subprocess

import pytest

pytestmark = [
    pytest.mark.cluster,
    pytest.mark.skipif(os.environ.get("RUN_CLUSTER_TESTS") != "1", reason="precisa do cluster no ar (RUN_CLUSTER_TESTS=1)"),
]


def compose_exec(*cmd):
    return subprocess.run(["docker", "compose", "exec", "-T", *cmd], capture_output=True, text=True, timeout=600)


def test_yarn_runs_pyspark_job():
    r = compose_exec("spark-client", "spark-submit", "--master", "yarn", "--num-executors", "2", "/app/tests/fixtures/yarn_smoke.py")
    assert r.returncode == 0, r.stderr[-2000:]
    assert "SMOKE_OK 1000" in r.stdout


def test_hdfs_has_two_live_datanodes():
    r = compose_exec("namenode", "hdfs", "dfsadmin", "-report")
    assert "Live datanodes (2)" in r.stdout
