"""
Live Databricks job profiler.

Connects to a running Databricks cluster via the Spark UI REST API
(driver proxy) and pulls stage metrics, executor stats, and SQL plans
to detect optimization issues.

Requires: a running cluster (job or all-purpose) with an active SparkContext.

Usage:
    from mp_spark.profiler import profile_cluster

    report = profile_cluster(
        host="https://my-workspace.cloud.databricks.com",
        token="dapi...",
        cluster_id="0123-456789-abcdef",
    )
    report.print_summary()
    report.save("job_profile.json")
"""
from __future__ import annotations

import json
import urllib.request
import urllib.error
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Optional


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class StageProfile:
    stage_id: int
    name: str
    status: str
    num_tasks: int
    duration_ms: int
    input_bytes: int
    output_bytes: int
    shuffle_read_bytes: int
    shuffle_write_bytes: int
    spill_memory_bytes: int
    spill_disk_bytes: int
    # Task duration stats for skew detection
    task_duration_p50_ms: Optional[float] = None
    task_duration_max_ms: Optional[float] = None


@dataclass
class ExecutorProfile:
    executor_id: str
    host: str
    is_active: bool
    total_cores: int
    max_memory_bytes: int
    total_duration_ms: int
    total_gc_time_ms: int
    total_input_bytes: int
    total_shuffle_read_bytes: int
    total_shuffle_write_bytes: int
    failed_tasks: int


@dataclass
class SqlQueryProfile:
    execution_id: int
    description: str
    duration_ms: int
    physical_plan: Optional[str] = None


@dataclass
class JobFinding:
    severity: str  # "critical", "warning", "info"
    category: str
    title: str
    detail: str


@dataclass
class ProfileReport:
    cluster_id: str
    app_id: str
    app_name: str
    spark_config: dict = field(default_factory=dict)
    stages: list[StageProfile] = field(default_factory=list)
    executors: list[ExecutorProfile] = field(default_factory=list)
    sql_queries: list[SqlQueryProfile] = field(default_factory=list)
    findings: list[JobFinding] = field(default_factory=list)

    def save(self, path: str | Path) -> None:
        Path(path).write_text(json.dumps(asdict(self), indent=2))

    @classmethod
    def load(cls, path: str | Path) -> "ProfileReport":
        return cls(**json.loads(Path(path).read_text()))

    def print_summary(self) -> None:
        icons = {"critical": "🔴", "warning": "🟡", "info": "🔵"}
        print(f"Job profile: {self.app_name} ({self.app_id})")
        print(f"  Stages: {len(self.stages)}, Executors: {len(self.executors)}, SQL queries: {len(self.sql_queries)}")
        print()

        if not self.findings:
            print("✅ No issues found.")
            return

        for f in self.findings:
            icon = icons.get(f.severity, "❓")
            print(f"{icon} [{f.category}] {f.title}")
            print(f"   {f.detail}")
            print()

        counts = {}
        for f in self.findings:
            counts[f.severity] = counts.get(f.severity, 0) + 1
        parts = [f"{counts.get(s, 0)} {s}" for s in ("critical", "warning", "info") if counts.get(s)]
        print(f"Summary: {', '.join(parts)} ({len(self.findings)} total)")


# ---------------------------------------------------------------------------
# Spark UI REST API client
# ---------------------------------------------------------------------------

class SparkUIClient:
    """Client for the Spark UI REST API via Databricks driver proxy."""

    def __init__(self, host: str, token: str, cluster_id: str, port: int = 40001):
        self.base_url = f"{host.rstrip('/')}/driver-proxy-api/o/0/{cluster_id}/{port}/api/v1"
        self.token = token

    def _get(self, path: str) -> dict | list:
        url = f"{self.base_url}/{path}"
        req = urllib.request.Request(
            url,
            headers={"Authorization": f"Bearer {self.token}"},
        )
        try:
            with urllib.request.urlopen(req) as resp:
                return json.loads(resp.read().decode())
        except urllib.error.HTTPError as e:
            body = e.read().decode() if e.fp else ""
            raise RuntimeError(
                f"Spark UI API error {e.code} on {path}: {body}"
            )

    def get_applications(self) -> list[dict]:
        return self._get("applications")

    def get_app_id(self) -> str:
        apps = self.get_applications()
        if not apps:
            raise RuntimeError("No Spark applications found on this cluster")
        return apps[0]["id"]

    def get_environment(self, app_id: str) -> dict:
        return self._get(f"applications/{app_id}/environment")

    def get_stages(self, app_id: str) -> list[dict]:
        return self._get(f"applications/{app_id}/stages")

    def get_executors(self, app_id: str) -> list[dict]:
        return self._get(f"applications/{app_id}/allexecutors")

    def get_sql_queries(self, app_id: str) -> list[dict]:
        return self._get(f"applications/{app_id}/sql?details=true&planDescription=true")

    def get_stage_tasks(self, app_id: str, stage_id: int, attempt: int = 0) -> list[dict]:
        return self._get(
            f"applications/{app_id}/stages/{stage_id}/{attempt}?details=true"
        )


# ---------------------------------------------------------------------------
# Data collection
# ---------------------------------------------------------------------------

def _collect_stages(client: SparkUIClient, app_id: str) -> list[StageProfile]:
    raw_stages = client.get_stages(app_id)
    profiles = []
    for s in raw_stages:
        if s.get("status") == "SKIPPED":
            continue
        # Try to get task-level stats for skew detection
        task_p50 = None
        task_max = None
        summary = s.get("taskSummary")
        if summary:
            durations = summary.get("executorRunTime", [])
            if len(durations) >= 3:
                task_p50 = durations[len(durations) // 2]
                task_max = durations[-1]

        profiles.append(StageProfile(
            stage_id=s.get("stageId", 0),
            name=s.get("name", ""),
            status=s.get("status", ""),
            num_tasks=s.get("numTasks", 0),
            duration_ms=s.get("executorRunTime", 0),
            input_bytes=s.get("inputBytes", 0),
            output_bytes=s.get("outputBytes", 0),
            shuffle_read_bytes=s.get("shuffleReadBytes", 0),
            shuffle_write_bytes=s.get("shuffleWriteBytes", 0),
            spill_memory_bytes=s.get("memoryBytesSpilled", 0),
            spill_disk_bytes=s.get("diskBytesSpilled", 0),
            task_duration_p50_ms=task_p50,
            task_duration_max_ms=task_max,
        ))
    return profiles


def _collect_executors(client: SparkUIClient, app_id: str) -> list[ExecutorProfile]:
    raw = client.get_executors(app_id)
    profiles = []
    for e in raw:
        profiles.append(ExecutorProfile(
            executor_id=str(e.get("id", "")),
            host=e.get("hostPort", ""),
            is_active=e.get("isActive", False),
            total_cores=e.get("totalCores", 0),
            max_memory_bytes=e.get("maxMemory", 0),
            total_duration_ms=e.get("totalDuration", 0),
            total_gc_time_ms=e.get("totalGCTime", 0),
            total_input_bytes=e.get("totalInputBytes", 0),
            total_shuffle_read_bytes=e.get("totalShuffleRead", 0),
            total_shuffle_write_bytes=e.get("totalShuffleWrite", 0),
            failed_tasks=e.get("failedTasks", 0),
        ))
    return profiles


def _collect_sql(client: SparkUIClient, app_id: str) -> list[SqlQueryProfile]:
    try:
        raw = client.get_sql_queries(app_id)
    except RuntimeError:
        return []

    profiles = []
    for q in raw:
        profiles.append(SqlQueryProfile(
            execution_id=q.get("id", 0),
            description=q.get("description", "")[:200],
            duration_ms=q.get("duration", 0),
            physical_plan=q.get("planDescription"),
        ))
    return profiles


def _collect_spark_config(client: SparkUIClient, app_id: str) -> dict:
    try:
        env = client.get_environment(app_id)
    except RuntimeError:
        return {}

    config = {}
    for pair in env.get("sparkProperties", []):
        if len(pair) >= 2:
            config[pair[0]] = pair[1]
    return config


# ---------------------------------------------------------------------------
# Analysis rules
# ---------------------------------------------------------------------------

def _analyze(report: ProfileReport) -> list[JobFinding]:
    findings = []
    findings.extend(_check_config(report.spark_config))
    findings.extend(_check_spill(report.stages))
    findings.extend(_check_skew(report.stages))
    findings.extend(_check_gc(report.executors))
    findings.extend(_check_executor_imbalance(report.executors))
    findings.extend(_check_shuffle_heavy(report.stages))
    findings.extend(_check_small_tasks(report.stages))
    return findings


def _check_config(config: dict) -> list[JobFinding]:
    findings = []

    # AQE disabled
    aqe = config.get("spark.sql.adaptive.enabled", "").lower()
    if aqe == "false":
        findings.append(JobFinding(
            severity="warning",
            category="config",
            title="Adaptive Query Execution disabled",
            detail="spark.sql.adaptive.enabled=false. AQE can optimize joins, "
                   "coalesce partitions, and handle skew at runtime.",
        ))

    # Broadcast threshold disabled
    bcast = config.get("spark.sql.autoBroadcastJoinThreshold", "")
    if bcast == "-1":
        findings.append(JobFinding(
            severity="warning",
            category="config",
            title="Broadcast join disabled",
            detail="spark.sql.autoBroadcastJoinThreshold=-1. Small tables will use "
                   "SortMergeJoin instead of BroadcastHashJoin.",
        ))

    # Default shuffle partitions on a large cluster
    shuffle_parts = config.get("spark.sql.shuffle.partitions", "200")
    try:
        n = int(shuffle_parts)
        if n == 200:
            findings.append(JobFinding(
                severity="info",
                category="config",
                title="Default shuffle partitions (200)",
                detail="spark.sql.shuffle.partitions=200 (default). Consider tuning based on "
                       "data size and cluster cores, or enable AQE coalescing.",
            ))
    except ValueError:
        pass

    # Speculation
    spec = config.get("spark.speculation", "").lower()
    if spec == "true":
        findings.append(JobFinding(
            severity="info",
            category="config",
            title="Speculative execution enabled",
            detail="spark.speculation=true. This can help with stragglers but doubles "
                   "resource usage for slow tasks.",
        ))

    return findings


def _check_spill(stages: list[StageProfile]) -> list[JobFinding]:
    findings = []
    for s in stages:
        if s.spill_disk_bytes > 0:
            spill_gb = s.spill_disk_bytes / (1024 ** 3)
            findings.append(JobFinding(
                severity="critical" if spill_gb > 1 else "warning",
                category="spill",
                title=f"Disk spill in stage {s.stage_id} ({s.name})",
                detail=f"{spill_gb:.2f} GB spilled to disk. This means executors ran out of "
                       "memory. Increase executor memory, reduce partition size, or "
                       "repartition the data.",
            ))
    return findings


def _check_skew(stages: list[StageProfile]) -> list[JobFinding]:
    findings = []
    for s in stages:
        if s.task_duration_p50_ms and s.task_duration_max_ms:
            if s.task_duration_max_ms > s.task_duration_p50_ms * 5 and s.task_duration_max_ms > 60_000:
                findings.append(JobFinding(
                    severity="warning",
                    category="skew",
                    title=f"Data skew in stage {s.stage_id} ({s.name})",
                    detail=f"Max task duration ({s.task_duration_max_ms / 1000:.1f}s) is "
                           f"{s.task_duration_max_ms / s.task_duration_p50_ms:.0f}x the median "
                           f"({s.task_duration_p50_ms / 1000:.1f}s). "
                           "Consider salting join keys or repartitioning.",
                ))
    return findings


def _check_gc(executors: list[ExecutorProfile]) -> list[JobFinding]:
    findings = []
    for e in executors:
        if e.executor_id == "driver":
            continue
        if e.total_duration_ms > 0:
            gc_ratio = e.total_gc_time_ms / e.total_duration_ms
            if gc_ratio > 0.1:
                findings.append(JobFinding(
                    severity="warning" if gc_ratio < 0.2 else "critical",
                    category="gc",
                    title=f"High GC pressure on executor {e.executor_id}",
                    detail=f"GC time is {gc_ratio * 100:.0f}% of total execution time. "
                           "Increase executor memory or reduce data cached in memory.",
                ))
    return findings


def _check_executor_imbalance(executors: list[ExecutorProfile]) -> list[JobFinding]:
    findings = []
    active = [e for e in executors if e.is_active and e.executor_id != "driver"]
    if len(active) < 2:
        return findings

    durations = [e.total_duration_ms for e in active]
    avg = sum(durations) / len(durations)
    max_dur = max(durations)

    if avg > 0 and max_dur > avg * 3:
        busiest = next(e for e in active if e.total_duration_ms == max_dur)
        findings.append(JobFinding(
            severity="warning",
            category="imbalance",
            title="Executor workload imbalance",
            detail=f"Executor {busiest.executor_id} has {max_dur / 1000:.0f}s total duration "
                   f"vs avg {avg / 1000:.0f}s. Data may be partitioned unevenly.",
        ))
    return findings


def _check_shuffle_heavy(stages: list[StageProfile]) -> list[JobFinding]:
    findings = []
    total_shuffle_read = sum(s.shuffle_read_bytes for s in stages)
    total_input = sum(s.input_bytes for s in stages)

    if total_input > 0 and total_shuffle_read > total_input * 3:
        shuffle_gb = total_shuffle_read / (1024 ** 3)
        input_gb = total_input / (1024 ** 3)
        findings.append(JobFinding(
            severity="warning",
            category="shuffle",
            title="Shuffle-heavy job",
            detail=f"Total shuffle read ({shuffle_gb:.1f} GB) is "
                   f"{total_shuffle_read / total_input:.0f}x the total input ({input_gb:.1f} GB). "
                   "Consider bucketing, broadcast joins, or reducing wide transformations.",
        ))
    return findings


def _check_small_tasks(stages: list[StageProfile]) -> list[JobFinding]:
    findings = []
    for s in stages:
        if s.num_tasks > 0 and s.status == "COMPLETE":
            avg_input = s.input_bytes / s.num_tasks if s.num_tasks > 0 else 0
            # Tasks processing < 1MB each with many tasks = too many partitions
            if avg_input < 1_000_000 and s.num_tasks > 100 and s.input_bytes > 0:
                findings.append(JobFinding(
                    severity="info",
                    category="partitioning",
                    title=f"Too many small tasks in stage {s.stage_id} ({s.name})",
                    detail=f"{s.num_tasks} tasks averaging {avg_input / 1024:.0f} KB each. "
                           "Consider coalescing partitions to reduce scheduling overhead.",
                ))
    return findings


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def profile_cluster(
    host: str,
    token: str,
    cluster_id: str,
    port: int = 40001,
) -> ProfileReport:
    """
    Profile a running Databricks cluster by pulling Spark UI metrics.

    Args:
        host: Databricks workspace URL (e.g. https://my-workspace.cloud.databricks.com)
        token: Databricks personal access token
        cluster_id: The cluster ID to profile
        port: Spark UI port (default 40001)

    Returns:
        ProfileReport with stage metrics, executor stats, and optimization findings
    """
    client = SparkUIClient(host, token, cluster_id, port)

    app_id = client.get_app_id()
    apps = client.get_applications()
    app_name = apps[0].get("name", "") if apps else ""

    config = _collect_spark_config(client, app_id)
    stages = _collect_stages(client, app_id)
    executors = _collect_executors(client, app_id)
    sql_queries = _collect_sql(client, app_id)

    report = ProfileReport(
        cluster_id=cluster_id,
        app_id=app_id,
        app_name=app_name,
        spark_config=config,
        stages=stages,
        executors=executors,
        sql_queries=sql_queries,
    )

    report.findings = _analyze(report)
    return report
