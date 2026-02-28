"""
Capture Spark physical plans from Databricks SQL Warehouses.

Uses the Databricks SQL Statement Execution API to run EXPLAIN queries
remotely — no PySpark or JVM required.

Two modes:
  1. With databricks-sdk (recommended): uses WorkspaceClient
  2. Without SDK: raw HTTP via urllib (just needs host + token)

Usage:
    from mp_spark.databricks import capture_databricks_plan

    # With databricks-sdk (reads auth from env/profile automatically)
    plan = capture_databricks_plan(
        sql="SELECT * FROM sales JOIN items USING (item_id)",
        warehouse_id="abc123def456",
    )

    # With explicit credentials (no SDK needed)
    plan = capture_databricks_plan(
        sql="SELECT * FROM sales JOIN items USING (item_id)",
        warehouse_id="abc123def456",
        host="https://my-workspace.cloud.databricks.com",
        token="dapi...",
    )

    # Pipe to mp-plan
    plan.save("plan.json")
    # $ mp-plan analyze < <(python -c "...")
"""
from __future__ import annotations

import json
import urllib.request
import urllib.error
from typing import Optional

from mp_spark.capture import CapturedPlan


def capture_databricks_plan(
    sql: str,
    warehouse_id: str,
    query_name: str = "unnamed",
    host: Optional[str] = None,
    token: Optional[str] = None,
    catalog: Optional[str] = None,
    schema: Optional[str] = None,
    include_extended: bool = False,
    include_cost: bool = False,
) -> CapturedPlan:
    """
    Capture a Spark physical plan from a Databricks SQL Warehouse.

    Runs ``EXPLAIN <sql>`` via the Statement Execution API and returns
    the physical plan text wrapped in a CapturedPlan.

    Args:
        sql: The SQL query to explain (do NOT include EXPLAIN prefix).
        warehouse_id: Databricks SQL Warehouse ID.
        query_name: Human-readable name for this query.
        host: Databricks workspace URL. If None, uses databricks-sdk auto-config.
        token: Databricks personal access token. If None, uses databricks-sdk auto-config.
        catalog: Default catalog for the query.
        schema: Default schema for the query.
        include_extended: Also capture EXPLAIN EXTENDED output.
        include_cost: Also capture EXPLAIN COST output.

    Returns:
        CapturedPlan with the physical plan text.
    """
    physical_plan = _run_explain(
        f"EXPLAIN {sql}",
        warehouse_id=warehouse_id,
        host=host,
        token=token,
        catalog=catalog,
        schema=schema,
    )

    extended_plan = None
    if include_extended:
        extended_plan = _run_explain(
            f"EXPLAIN EXTENDED {sql}",
            warehouse_id=warehouse_id,
            host=host,
            token=token,
            catalog=catalog,
            schema=schema,
        )

    cost_plan = None
    if include_cost:
        cost_plan = _run_explain(
            f"EXPLAIN COST {sql}",
            warehouse_id=warehouse_id,
            host=host,
            token=token,
            catalog=catalog,
            schema=schema,
        )

    return CapturedPlan(
        query_name=query_name,
        physical_plan=physical_plan,
        extended_plan=extended_plan,
        cost_plan=cost_plan,
        spark_config={"source": "databricks", "warehouse_id": warehouse_id},
    )


def _run_explain(
    statement: str,
    warehouse_id: str,
    host: Optional[str],
    token: Optional[str],
    catalog: Optional[str],
    schema: Optional[str],
) -> str:
    """Execute an EXPLAIN statement and return the plan text."""
    if host and token:
        return _run_explain_http(
            statement, warehouse_id, host, token, catalog, schema
        )
    return _run_explain_sdk(statement, warehouse_id, catalog, schema)


def _run_explain_sdk(
    statement: str,
    warehouse_id: str,
    catalog: Optional[str],
    schema: Optional[str],
) -> str:
    """Run EXPLAIN via the databricks-sdk Python package."""
    try:
        from databricks.sdk import WorkspaceClient
    except ImportError:
        raise ImportError(
            "databricks-sdk is required when host/token are not provided. "
            "Install it with: pip install databricks-sdk"
        )

    w = WorkspaceClient()
    response = w.statement_execution.execute_statement(
        statement=statement,
        warehouse_id=warehouse_id,
        catalog=catalog,
        schema=schema,
        wait_timeout="30s",
    )

    if response.status and response.status.state and response.status.state.value == "FAILED":
        error = response.status.error
        msg = error.message if error else "unknown error"
        raise RuntimeError(f"Databricks EXPLAIN failed: {msg}")

    if not response.result or not response.result.data_array:
        raise RuntimeError(
            f"No result from EXPLAIN. Status: {response.status}"
        )

    # EXPLAIN returns a single row with a single column containing the plan text
    return response.result.data_array[0][0]


def _run_explain_http(
    statement: str,
    warehouse_id: str,
    host: str,
    token: str,
    catalog: Optional[str],
    schema: Optional[str],
) -> str:
    """Run EXPLAIN via raw HTTP (no SDK dependency)."""
    host = host.rstrip("/")
    url = f"{host}/api/2.0/sql/statements/"

    body: dict = {
        "statement": statement,
        "warehouse_id": warehouse_id,
        "wait_timeout": "30s",
        "on_wait_timeout": "CANCEL",
    }
    if catalog:
        body["catalog"] = catalog
    if schema:
        body["schema"] = schema

    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(req) as resp:
            data = json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        error_body = e.read().decode() if e.fp else ""
        raise RuntimeError(
            f"Databricks API error {e.code}: {error_body}"
        )

    status = data.get("status", {})
    state = status.get("state", "")

    if state == "FAILED":
        error = status.get("error", {})
        raise RuntimeError(
            f"Databricks EXPLAIN failed: {error.get('message', 'unknown error')}"
        )

    if state != "SUCCEEDED":
        raise RuntimeError(
            f"Unexpected state: {state}. "
            "The query may need more time — try increasing wait_timeout."
        )

    result = data.get("result", {})
    data_array = result.get("data_array", [])
    if not data_array:
        raise RuntimeError(f"No result data from EXPLAIN. Response: {data}")

    # EXPLAIN returns a single row with a single column
    return data_array[0][0]
