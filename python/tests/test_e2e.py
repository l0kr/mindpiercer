"""
End-to-end tests: PySpark generates real physical plans → mp-plan Rust binary analyzes them.

Requires:
  - PySpark (pip install pyspark)
  - Java runtime
  - mp-plan binary built (cargo build -p mp-plan)

Run:
  cargo build -p mp-plan
  cd python && uv run --extra e2e pytest tests/test_e2e.py -v
"""
from __future__ import annotations

import json
import subprocess
import tempfile
from pathlib import Path

import pytest

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

REPO_ROOT = Path(__file__).parent.parent.parent
MP_PLAN_BIN_CANDIDATES = [
    REPO_ROOT / "target" / "release" / "mp-plan",
    REPO_ROOT / "target" / "debug" / "mp-plan",
]


def find_mp_plan_binary() -> str:
    for candidate in MP_PLAN_BIN_CANDIDATES:
        if candidate.exists():
            return str(candidate)
    pytest.skip("mp-plan binary not found — run `cargo build -p mp-plan` first")


def run_mp_plan(args: list[str], stdin: str) -> subprocess.CompletedProcess:
    binary = find_mp_plan_binary()
    return subprocess.run(
        [binary, *args],
        input=stdin,
        capture_output=True,
        text=True,
    )


def get_physical_plan_text(df) -> str:
    """Capture the physical plan text from a PySpark DataFrame."""
    import io
    from contextlib import redirect_stdout

    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="simple")
    return buf.getvalue()


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def spark():
    """Create a local SparkSession for the test module."""
    pyspark = pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("mp-plan-e2e")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.driver.memory", "512m")
        .getOrCreate()
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# E2E Tests
# ---------------------------------------------------------------------------

class TestSortMergeJoin:
    """Force a SortMergeJoin and verify mp-plan detects it."""

    def test_smj_detected(self, spark):
        # Disable broadcast to force SortMergeJoin
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.enabled", "false")

        left = spark.createDataFrame([(i, f"name_{i}") for i in range(100)], ["id", "name"])
        right = spark.createDataFrame([(i, float(i) * 1.5) for i in range(100)], ["id", "value"])
        joined = left.join(right, on="id")

        plan_text = get_physical_plan_text(joined)

        # Parse
        parse_result = run_mp_plan(["parse"], plan_text)
        assert parse_result.returncode == 0, f"parse failed: {parse_result.stderr}"
        tree = json.loads(parse_result.stdout)
        assert tree["operator"], "root operator should be present"

        # Analyze
        analyze_result = run_mp_plan(["analyze", "--json"], plan_text)
        assert analyze_result.returncode == 0, f"analyze failed: {analyze_result.stderr}"
        findings = json.loads(analyze_result.stdout)

        # Should detect SortMergeJoin
        smj_findings = [f for f in findings if f["category"] == "JoinStrategy"]
        assert len(smj_findings) > 0, (
            f"expected SortMergeJoin finding in plan:\n{plan_text}\nfindings: {findings}"
        )

        # Reset
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))


class TestBroadcastHashJoin:
    """BroadcastHashJoin should produce no JoinStrategy warnings."""

    def test_bhj_clean(self, spark):
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
        spark.conf.set("spark.sql.adaptive.enabled", "false")

        big = spark.createDataFrame([(i, f"v_{i}") for i in range(100)], ["id", "val"])
        small = spark.createDataFrame([(i, f"n_{i}") for i in range(10)], ["id", "name"])
        joined = big.join(small.hint("broadcast"), on="id")

        plan_text = get_physical_plan_text(joined)

        analyze_result = run_mp_plan(["analyze", "--json"], plan_text)
        assert analyze_result.returncode == 0
        findings = json.loads(analyze_result.stdout)

        smj_findings = [f for f in findings if f["category"] == "JoinStrategy"]
        assert len(smj_findings) == 0, (
            f"BroadcastHashJoin should not trigger JoinStrategy warning:\n{plan_text}"
        )


class TestFileScanAttributes:
    """Verify mp-plan extracts FileScan attributes from real Spark plans."""

    def test_scan_parsed(self, spark):
        # Use a temp view to get a plan with a scan node
        spark.createDataFrame([(1, "a"), (2, "b")], ["id", "name"]).createOrReplaceTempView(
            "scan_test"
        )
        read_df = spark.sql("SELECT * FROM scan_test WHERE id > 0")
        plan_text = get_physical_plan_text(read_df)

        parse_result = run_mp_plan(["parse"], plan_text)
        assert parse_result.returncode == 0, f"parse failed: {parse_result.stderr}"
        tree = json.loads(parse_result.stdout)

        # Should have a non-empty operator tree
        assert tree["operator"], f"root operator should be present in:\n{plan_text}"
        assert tree["children"] is not None


class TestCartesianProduct:
    """Cross join should produce a CartesianProduct or BroadcastNestedLoopJoin finding."""

    def test_cross_join_critical(self, spark):
        spark.conf.set("spark.sql.adaptive.enabled", "false")

        left = spark.createDataFrame([(1,), (2,)], ["a"])
        right = spark.createDataFrame([(10,), (20,)], ["b"])
        crossed = left.crossJoin(right)

        plan_text = get_physical_plan_text(crossed)

        analyze_result = run_mp_plan(["analyze", "--json"], plan_text)
        assert analyze_result.returncode == 0
        findings = json.loads(analyze_result.stdout)

        critical = [f for f in findings if f["severity"] == "Critical"]
        assert len(critical) > 0, (
            f"cross join should produce critical finding:\n{plan_text}\nfindings: {findings}"
        )


class TestCaptureAndAnalyze:
    """Test the full capture.py → mp-plan roundtrip."""

    def test_capture_save_analyze(self, spark, tmp_path):
        from mp_spark.capture import capture_dataframe_plan

        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.enabled", "false")

        left = spark.createDataFrame([(i,) for i in range(50)], ["id"])
        right = spark.createDataFrame([(i, float(i)) for i in range(50)], ["id", "val"])
        df = left.join(right, on="id")

        plan = capture_dataframe_plan(df, query_name="e2e_test")

        # Save and reload
        plan_path = tmp_path / "plan.json"
        plan.save(plan_path)
        assert plan_path.exists()

        loaded = json.loads(plan_path.read_text())
        assert loaded["query_name"] == "e2e_test"
        assert "physical_plan" in loaded
        assert len(loaded["physical_plan"]) > 0

        # Feed the physical plan text directly to mp-plan
        analyze_result = run_mp_plan(
            ["analyze", "--json"],
            loaded["physical_plan"],
        )
        assert analyze_result.returncode == 0
        findings = json.loads(analyze_result.stdout)
        assert isinstance(findings, list)

        # Reset
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))


class TestCaptureSqlPlan:
    """Test capture_sql_plan with a real SQL query."""

    def test_sql_plan_capture(self, spark):
        from mp_spark.capture import capture_sql_plan

        spark.createDataFrame(
            [(1, "alice", 100), (2, "bob", 200)], ["id", "name", "score"]
        ).createOrReplaceTempView("users")

        plan = capture_sql_plan(
            spark,
            "SELECT name, score FROM users WHERE score > 150",
            query_name="high_scorers",
        )

        assert plan.query_name == "high_scorers"
        assert len(plan.physical_plan) > 0
        assert "FileScan" in plan.physical_plan or "Scan" in plan.physical_plan

        # Verify it parses
        parse_result = run_mp_plan(["parse"], plan.physical_plan)
        assert parse_result.returncode == 0


class TestHumanOutput:
    """Verify the human-readable CLI output on real Spark plans."""

    def test_human_output_format(self, spark):
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.enabled", "false")

        left = spark.createDataFrame([(i,) for i in range(50)], ["id"])
        right = spark.createDataFrame([(i,) for i in range(50)], ["id"])
        df = left.join(right, on="id")

        plan_text = get_physical_plan_text(df)

        result = run_mp_plan(["analyze"], plan_text)
        assert result.returncode == 0
        # Human output should contain severity icons and summary line
        assert "Summary:" in result.stdout

        # Reset
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))


# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------

def find_node(tree: dict, predicate) -> dict | None:
    """DFS search for a node matching the predicate."""
    if predicate(tree):
        return tree
    for child in tree.get("children", []):
        result = find_node(child, predicate)
        if result is not None:
            return result
    return None
