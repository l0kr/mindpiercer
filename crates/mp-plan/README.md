# mp-plan

Spark physical plan parser and inefficiency analyzer. Takes the text output of `df.explain()` and produces structured analysis findings.

## Building

```sh
cargo build -p mp-plan            # debug
cargo build -p mp-plan --release  # release
```

## CLI Usage

mp-plan has two subcommands: `parse` and `analyze`. Both read from **stdin** by default or from a file via `-f`.

### `analyze` — Detect inefficiencies

```sh
# From stdin
cat plan.txt | mp-plan analyze

# From file
mp-plan analyze -f plan.txt

# JSON output (for programmatic consumption)
mp-plan analyze --json < plan.txt
```

Example output:

```
🟡 [0] SortMergeJoin detected
   SortMergeJoin requires both sides to be sorted and shuffled. A BroadcastHashJoin may be more efficient if one side is small.
   💡 Consider using broadcast hint if one side is small: `df.hint('broadcast')`
   📍 SortMergeJoin

🟡 [1] No partition pruning
   FileScan has no partition filters. If the table is partitioned, adding a filter on partition columns can significantly reduce I/O.
   💡 Add a filter on partition columns to enable partition pruning
   📍 SortMergeJoin → Sort → Exchange → FileScan

Summary: 0 critical, 2 warnings, 0 info (2 total)
```

### `parse` — Dump the plan tree as JSON

```sh
cat plan.txt | mp-plan parse
mp-plan parse -f plan.txt
```

Outputs a JSON representation of the parsed `PlanNode` tree, useful for debugging or feeding into other tools.

## Supported Input Formats

mp-plan accepts the text output from:

- `df.explain()` / `df.explain("simple")` — physical plan only
- Plans with `== Physical Plan ==` / `== Final Plan ==` / `== Initial Plan ==` headers (stripped automatically)
- Plans wrapped in `AdaptiveSparkPlan` (wrapper stripped automatically)

Example input:

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=true
+- *(2) SortMergeJoin [id#0], [id#1], Inner
   :- *(1) Sort [id#0 ASC NULLS FIRST], false, 0
   :  +- Exchange hashpartitioning(id#0, 200)
   :     +- FileScan parquet [id#0,name#1] PushedFilters: [], PartitionFilters: []
   +- *(1) Sort [id#1 ASC NULLS FIRST], false, 0
      +- Exchange hashpartitioning(id#1, 200)
         +- FileScan parquet [id#1,value#2] PushedFilters: [], PartitionFilters: []
```

## Parser

The parser (`mp_plan::parser::parse`) converts Spark's text plan into a `PlanNode` tree:

```rust
use mp_plan::parser;

let plan = parser::parse(plan_text)?;
// plan.operator    => "SortMergeJoin"
// plan.children    => [Sort, Sort]
// plan.attributes  => join_type, join_keys, etc.
```

### Preprocessing

1. Strips header lines (`== Physical Plan ==`, etc.)
2. Removes `AdaptiveSparkPlan` wrapper
3. Parses tree-drawing characters (`+-`, `:-`, `|`) to determine node depth

### Extracted Attributes

The parser extracts type-specific attributes from node descriptions:

| Operator | Extracted Attributes |
|----------|---------------------|
| `FileScan` | `format`, `location`, `partition_filters`, `pushed_filters`, `data_filters`, `read_schema` |
| `SortMergeJoin`, `BroadcastHashJoin`, `ShuffledHashJoin`, `BroadcastNestedLoopJoin` | `join_type`, `join_keys`, `build_side` |
| `Exchange`, `BroadcastExchange`, `ShuffleExchange` | `exchange_type`, `num_partitions` |
| `Sort` | `sort_order` |
| `HashAggregate`, `SortAggregate`, `ObjectHashAggregate` | `aggregate_keys`, `aggregate_functions` |

### Codegen Detection

Whole-stage codegen prefixes like `*(3)` are parsed into `codegen_stage: Some(3)` on the node.

## Analyzer

The analyzer (`mp_plan::analyzer::analyze`) walks the parsed tree and checks 6 rules:

| # | Rule | Severity | Category | What it catches |
|---|------|----------|----------|-----------------|
| 1 | SortMergeJoin detection | Warning | JoinStrategy | SortMergeJoin that could be a BroadcastHashJoin if one side is small |
| 2 | Missing partition pruning | Warning | PartitionPruning | `FileScan` with empty `PartitionFilters` — full partition scan |
| 3 | Filter not pushed down | Info | FilterPushdown | `Filter` above a `FileScan` with empty `PushedFilters` — data source reads all rows |
| 4 | Cartesian product | Critical | CartesianProduct | `CartesianProduct` or `BroadcastNestedLoopJoin` — N×M explosion |
| 5 | Excessive shuffles | Warning | Shuffle | More than 3 `Exchange` nodes in the plan |
| 6 | Missing codegen | Info | CodeGen | Operators like `Filter`, `HashAggregate`, `BroadcastHashJoin` running outside `WholeStageCodegen` |

### Finding Structure

Each finding contains:

```json
{
  "severity": "Warning",
  "category": "JoinStrategy",
  "title": "SortMergeJoin detected",
  "description": "SortMergeJoin requires both sides to be sorted and shuffled...",
  "suggestion": "Consider using broadcast hint if one side is small: `df.hint('broadcast')`",
  "location": ["SortMergeJoin"]
}
```

- **severity**: `Critical`, `Warning`, or `Info`
- **location**: path from root to the problematic node (operator names)

## Library Usage

mp-plan is also a library crate:

```rust
use mp_plan::{parser, analyzer};

let plan = parser::parse(plan_text)?;
let findings = analyzer::analyze(&plan);

for f in &findings {
    println!("[{:?}] {}: {}", f.severity, f.title, f.suggestion);
}
```

## Python Integration

The `mp_spark` Python package can capture plans from live Spark sessions and feed them to mp-plan:

```python
from mp_spark.capture import capture_dataframe_plan, analyze_plan_file

# Capture a plan from a DataFrame
plan = capture_dataframe_plan(df, query_name="daily_agg")
plan.save("plan.json")

# Analyze it with the Rust binary
results = analyze_plan_file("plan.json")
```

### Databricks (remote, no PySpark needed)

Capture plans from a Databricks SQL Warehouse via the Statement Execution API:

```python
from mp_spark.databricks import capture_databricks_plan

# With databricks-sdk (reads auth from env/profile)
plan = capture_databricks_plan(
    sql="SELECT * FROM sales JOIN items USING (item_id)",
    warehouse_id="abc123def456",
)

# Or with explicit credentials (no SDK, uses raw HTTP)
plan = capture_databricks_plan(
    sql="SELECT * FROM sales JOIN items USING (item_id)",
    warehouse_id="abc123def456",
    host="https://my-workspace.cloud.databricks.com",
    token="dapi...",
)

plan.save("plan.json")
```

Then analyze:
```sh
cat plan.json | python -c "
import json, sys
plan = json.load(sys.stdin)['physical_plan']
sys.stdout.write(plan)
" | mp-plan analyze
```

Install the optional Databricks dependency with `pip install mp-spark[databricks]`.

### Live Job Profiler (Databricks)

Profile a running Databricks cluster to detect job-level optimization issues — spill, skew, GC pressure, executor imbalance, shuffle overhead, config anti-patterns:

```python
from mp_spark.profiler import profile_cluster

report = profile_cluster(
    host="https://my-workspace.cloud.databricks.com",
    token="dapi...",
    cluster_id="0123-456789-abcdef",
)
report.print_summary()
report.save("job_profile.json")

# SQL plans from the job are also captured — pipe them to mp-plan:
for q in report.sql_queries:
    if q.physical_plan:
        print(q.physical_plan)
```

The profiler connects to the Spark UI REST API via the Databricks driver proxy and checks for:

| Rule | Severity | What it catches |
|------|----------|-----------------|
| AQE disabled | Warning | `spark.sql.adaptive.enabled=false` |
| Broadcast disabled | Warning | `autoBroadcastJoinThreshold=-1` |
| Default shuffle partitions | Info | `shuffle.partitions=200` (untuned) |
| Disk spill | Critical/Warning | Stages spilling to disk (OOM) |
| Data skew | Warning | Max task duration >5x median |
| GC pressure | Warning/Critical | GC time >10% of execution time |
| Executor imbalance | Warning | One executor >3x avg workload |
| Shuffle-heavy | Warning | Shuffle read >3x total input |
| Too many small tasks | Info | Tasks averaging <1MB with 100+ tasks |

**Requires**: cluster must be running (Spark UI is only available while the cluster is alive).
