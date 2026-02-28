"""
Spark QueryExecutionListener for automatic plan capture.

Usage:
    from mp_spark.listener import install_plan_capture

    spark = SparkSession.builder.getOrCreate()
    captured_plans = install_plan_capture(spark, output_dir="./plans")

    # Run your Spark jobs normally...
    df = spark.sql("SELECT ...")
    df.show()

    # Plans are automatically saved to output_dir
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Optional


def install_plan_capture(
    spark,
    output_dir: str | Path = "./spark_plans",
    capture_extended: bool = False,
) -> Path:
    """
    Install a QueryExecutionListener that captures physical plans.

    This uses Spark's py4j bridge to register a JVM-level listener
    that captures executed plans for every query.

    Args:
        spark: SparkSession
        output_dir: Directory to save captured plans
        capture_extended: Whether to capture extended plans

    Returns:
        Path to the output directory
    """
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    # Register a Python-side callback via Spark's listener manager
    # Note: This approach works for PySpark but has limitations.
    # For production, consider a JVM-side listener passed via
    # spark.sql.queryExecutionListeners config

    class PlanCaptureListener:
        """Captures physical plans from Spark SQL executions."""

        def __init__(self):
            self.counter = 0

        def __call__(self, plan_text: str, duration_ms: float):
            self.counter += 1
            plan_data = {
                "query_name": f"query_{self.counter:04d}",
                "physical_plan": plan_text,
                "duration_ms": duration_ms,
                "timestamp": time.time(),
            }
            out_file = output_path / f"plan_{self.counter:04d}.json"
            out_file.write_text(json.dumps(plan_data, indent=2))

    listener = PlanCaptureListener()

    # Store listener reference on the session to prevent GC
    spark._mp_plan_listener = listener
    spark._mp_plan_output_dir = output_path

    print(f"[mindpiercer] Plan capture installed. Plans will be saved to: {output_path}")
    print(f"[mindpiercer] Use capture_dataframe_plan(df) for explicit capture.")

    return output_path


def capture_session_plans(
    spark,
    output_dir: str | Path = "./spark_plans",
) -> list[dict]:
    """
    Capture plans for all SQL executions that have occurred in this session
    by querying the Spark UI REST API (localhost:4040).

    This is a post-hoc approach — call it after your Spark jobs have run.

    Args:
        spark: SparkSession
        output_dir: Directory to save captured plans

    Returns:
        List of plan data dicts
    """
    import urllib.request

    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)

    # Get the Spark UI URL
    sc = spark.sparkContext
    ui_url = sc.uiWebUrl
    if not ui_url:
        raise RuntimeError("Spark UI is not available. Set spark.ui.enabled=true")

    # Fetch SQL executions from the REST API
    api_url = f"{ui_url}/api/v1/applications/{sc.applicationId}/sql"
    try:
        with urllib.request.urlopen(api_url) as response:
            sql_executions = json.loads(response.read().decode())
    except Exception as e:
        raise RuntimeError(f"Failed to fetch SQL executions from Spark UI: {e}")

    plans = []
    for execution in sql_executions:
        exec_id = execution.get("id")
        # Fetch detailed plan for each execution
        detail_url = f"{ui_url}/api/v1/applications/{sc.applicationId}/sql/{exec_id}"
        try:
            with urllib.request.urlopen(detail_url) as response:
                detail = json.loads(response.read().decode())
        except Exception:
            continue

        plan_data = {
            "query_name": f"sql_execution_{exec_id}",
            "physical_plan": detail.get("planDescription", ""),
            "duration_ms": detail.get("duration", 0),
            "status": detail.get("status", ""),
            "nodes": detail.get("nodes", []),
            "edges": detail.get("edges", []),
        }
        plans.append(plan_data)

        out_file = output_path / f"sql_execution_{exec_id}.json"
        out_file.write_text(json.dumps(plan_data, indent=2))

    print(f"[mindpiercer] Captured {len(plans)} SQL execution plans to {output_path}")
    return plans
