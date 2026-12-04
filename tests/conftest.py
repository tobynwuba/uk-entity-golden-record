"""Shared pytest fixtures."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

# Point Spark's Python workers at this same interpreter. That way local pytest
# still works if the virtualenv is not activated or another python3 is first on PATH.
os.environ["PYSPARK_PYTHON"] = sys.executable

# Ensure Spark workers can import `utilities` when UDFs run (PYTHONPATH, not only
# pytest's pythonpath for the driver process).
_PIPELINES_ROOT = str(Path(__file__).resolve().parents[1] / "src" / "pipelines")
if _PIPELINES_ROOT not in sys.path:
    sys.path.insert(0, _PIPELINES_ROOT)
_existing = os.environ.get("PYTHONPATH", "")
if _PIPELINES_ROOT not in _existing.split(os.pathsep):
    os.environ["PYTHONPATH"] = (
        _PIPELINES_ROOT if not _existing else f"{_PIPELINES_ROOT}{os.pathsep}{_existing}"
    )


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    """Local SparkSession for DataFrame transform tests (needs Java on the machine)."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("uk-entity-golden-record-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.executorEnv.PYTHONPATH", os.environ["PYTHONPATH"])
        .config("spark.driver.extraJavaOptions", "-Djava.security.manager=allow")
        .getOrCreate()
    )
    yield session
    session.stop()
