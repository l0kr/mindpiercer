"""
Spark physical plan capture utilities.

Captures the post-Catalyst physical execution plan from Spark DataFrames
and SQL queries, outputting them in a format suitable for analysis by mp-plan.
"""
from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Optional


@dataclass
class CapturedPlan:
    """A captured Spark physical execution plan."""
    query_name: str
    physical_plan: str
    extended_plan: Optional[str] = None
    cost_plan: Optional[str] = None
    # Spark config at capture time
    spark_config: dict = field(default_factory=dict)
    # Duration in milliseconds if available
    duration_ms: Optional[float] = None

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    def save(self, path: str | Path) -> None:
        Path(path).write_text(self.to_json())

    @classmethod
    def from_json(cls, data: str) -> "CapturedPlan":
        return cls(**json.loads(data))

    @classmethod
    def load(cls, path: str | Path) -> "CapturedPlan":
        return cls.from_json(Path(path).read_text())


def capture_dataframe_plan(
    df,
    query_name: str = "unnamed",
    include_extended: bool = False,
    include_cost: bool = False,
) -> CapturedPlan:
    """
    Capture the physical plan from a PySpark DataFrame.

    Args:
        df: A PySpark DataFrame (not yet executed — plan is captured lazily)
        query_name: A human-readable name for this query
        include_extended: Also capture the extended plan (parsed, analyzed, optimized, physical)
        include_cost: Also capture the cost plan with statistics

    Returns:
        CapturedPlan with the physical plan text
    """
    import io
    from contextlib import redirect_stdout

    # Capture physical plan
    buf = io.StringIO()
    with redirect_stdout(buf):
        df.explain(mode="simple")
    physical_plan = buf.getvalue()

    extended_plan = None
    if include_extended:
        buf = io.StringIO()
        with redirect_stdout(buf):
            df.explain(mode="extended")
        extended_plan = buf.getvalue()

    cost_plan = None
    if include_cost:
        buf = io.StringIO()
        with redirect_stdout(buf):
            df.explain(mode="cost")
        cost_plan = buf.getvalue()

    # Capture relevant Spark config
    spark = df.sparkSession
    config_keys = [
        "spark.sql.autoBroadcastJoinThreshold",
        "spark.sql.adaptive.enabled",
        "spark.sql.adaptive.coalescePartitions.enabled",
        "spark.sql.adaptive.skewJoin.enabled",
        "spark.sql.join.preferSortMergeJoin",
        "spark.sql.shuffle.partitions",
    ]
    spark_config = {}
    for key in config_keys:
        try:
            spark_config[key] = spark.conf.get(key)
        except Exception:
            pass

    return CapturedPlan(
        query_name=query_name,
        physical_plan=physical_plan,
        extended_plan=extended_plan,
        cost_plan=cost_plan,
        spark_config=spark_config,
    )


def capture_sql_plan(
    spark,
    sql: str,
    query_name: str = "unnamed",
    include_extended: bool = False,
    include_cost: bool = False,
) -> CapturedPlan:
    """
    Capture the physical plan for a SQL query without executing it.

    Args:
        spark: SparkSession
        sql: SQL query string
        query_name: A human-readable name for this query

    Returns:
        CapturedPlan with the physical plan text
    """
    df = spark.sql(sql)
    return capture_dataframe_plan(
        df,
        query_name=query_name,
        include_extended=include_extended,
        include_cost=include_cost,
    )


def capture_plans_from_script(
    script_path: str | Path,
    spark_master: str = "local[*]",
) -> list[CapturedPlan]:
    """
    Run a PySpark script with plan capture instrumentation.

    This wraps a PySpark script, intercepting DataFrame actions to capture
    physical plans before execution.

    Note: This is a basic implementation. For production use, consider
    using SparkListener or QueryExecutionListener for non-intrusive capture.
    """
    # This is a placeholder — real implementation would use
    # QueryExecutionListener via spark.sql.queryExecutionListeners
    raise NotImplementedError(
        "Script-level capture requires QueryExecutionListener integration. "
        "Use capture_dataframe_plan() or capture_sql_plan() directly for now."
    )


def analyze_plan_file(plan_path: str | Path, analyzer_binary: Optional[str] = None) -> dict:
    """
    Send a captured plan to the mp-plan Rust analyzer.

    Args:
        plan_path: Path to a saved CapturedPlan JSON file
        analyzer_binary: Path to the mp-plan CLI binary (auto-detected if None)

    Returns:
        Analysis results as a dict with findings
    """
    if analyzer_binary is None:
        # Try to find the binary in common locations
        candidates = [
            Path(__file__).parent.parent.parent / "target" / "release" / "mp-plan",
            Path(__file__).parent.parent.parent / "target" / "debug" / "mp-plan",
        ]
        for candidate in candidates:
            if candidate.exists():
                analyzer_binary = str(candidate)
                break
        else:
            raise FileNotFoundError(
                "mp-plan binary not found. Build it with: cargo build -p mp-plan"
            )

    plan = CapturedPlan.load(plan_path)
    result = subprocess.run(
        [analyzer_binary, "analyze", "--json"],
        input=plan.physical_plan,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"mp-plan failed: {result.stderr}")
    return json.loads(result.stdout)
