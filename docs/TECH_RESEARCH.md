# Mindpiercer — Technology Research & Architecture Decision Record

## Vision

An **agentic harness for data pipelines** that can:
- Read through Spark/dbt project repos and understand them
- Generate optimization plans before running pipelines
- Propose optimizations based on execution results
- Route pipelines through different data frameworks (Spark → Polars → DataFusion)
- Analyze PostgreSQL queries, spot expensive ones, and propose/apply fixes
- Serve as a better tool for writing complex dbt pipelines
- Expose a CLI (pi-style) and a web UI (Hono + TypeScript)

---

## 1. Language Decision

### Recommendation: **Rust (core engine) + Python (glue/tools) + TypeScript (UI)**

| Language | LLM/Agent Ecosystem | Data Processing | Performance | Verdict |
|----------|---------------------|-----------------|-------------|---------|
| **Rust** | rig (6.1k★, production-ready, 20+ model providers), llm-chain, MCP Rust SDK | Polars, DataFusion, Arrow, sqlparser-rs — all native Rust | Best-in-class | ✅ **Core engine** |
| **Python** | LangGraph, CrewAI, AutoGen, LlamaIndex — massive ecosystem | PySpark, Pandas, Polars (Python bindings), Ibis, SQLGlot | Adequate | ✅ **Tool scripts & Spark interop** |
| **Scala** | Very limited LLM tooling | Spark native — but only relevant for JVM Spark | Good on JVM | ❌ Skip — Spark interop better via PySpark |
| **Gleam** | No LLM ecosystem whatsoever | No data processing libraries | Good (BEAM) | ❌ Skip — ecosystem too immature for this domain |

### Why Rust as the core:

1. **Native data stack alignment** — Polars, DataFusion, Apache Arrow, and `sqlparser-rs` are all written in Rust. Mindpiercer can directly embed these engines rather than calling them over FFI/IPC.

2. **rig framework** — 6.1k★, 278k+ downloads, 153+ contributors, production-used by St. Jude Research Hospital, Neon, Nethermind. Supports 20+ model providers (OpenAI, Anthropic, Gemini, Cohere, Bedrock), 10+ vector stores, tool calling, RAG pipelines, streaming, and full WASM support.

3. **Performance for long-running agents** — Zero-cost abstractions, no GC pauses, memory safety without garbage collection. Agents that analyze large Spark repos and run optimization loops benefit enormously.

4. **`sqlparser-rs`** — The canonical SQL parser (used by DataFusion, Polars, GreptimeDB, ParadeDB). Enables building SQL analysis/optimization tools natively.

5. **MCP SDK** — Official Rust MCP SDK exists, enabling Mindpiercer to both consume and expose MCP tools.

### Why Python as glue:

- PySpark interop (reading/analyzing Spark projects, submitting jobs)
- dbt CLI interaction (dbt is Python-based)
- SQLGlot (30-dialect SQL transpiler/optimizer with built-in query optimizer)
- Ibis (portable DataFrame API across 20+ backends — the key to engine routing)
- Existing dbt MCP server (Python, 488★) and dbt agent skills

### Why TypeScript for UI:

- Hono is the natural choice (14KB, ultrafast, multi-runtime)
- Type-safe RPC between backend and frontend via Hono client
- Works on Cloudflare Workers, Bun, Deno, Node.js

---

## 2. Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    mindpiercer CLI (pi-style)            │
│                    + Hono Web UI (TypeScript)            │
└────────────────┬────────────────────────────────────────┘
                 │ MCP / gRPC / stdio
┌────────────────▼────────────────────────────────────────┐
│              Agent Orchestrator (Rust / rig)             │
│  ┌──────────┐ ┌──────────┐ ┌───────────┐ ┌──────────┐  │
│  │ Planner  │ │ Analyzer │ │ Optimizer │ │ Executor │  │
│  │  Agent   │ │  Agent   │ │   Agent   │ │  Agent   │  │
│  └──────────┘ └──────────┘ └───────────┘ └──────────┘  │
└────────────────┬────────────────────────────────────────┘
                 │
┌────────────────▼────────────────────────────────────────┐
│                    Tool Layer (MCP Servers)              │
│  ┌─────────┐ ┌────────┐ ┌──────────┐ ┌──────────────┐  │
│  │  Spark  │ │ Polars │ │DataFusion│ │  PostgreSQL  │  │
│  │ Reader  │ │ Runner │ │  Runner  │ │  Analyzer    │  │
│  └─────────┘ └────────┘ └──────────┘ └──────────────┘  │
│  ┌─────────┐ ┌────────┐ ┌──────────┐ ┌──────────────┐  │
│  │   dbt   │ │  SQL   │ │  Repo    │ │   Query      │  │
│  │   MCP   │ │ Parser │ │ Scanner  │ │   Profiler   │  │
│  └─────────┘ └────────┘ └──────────┘ └──────────────┘  │
└─────────────────────────────────────────────────────────┘
```

### Agent Roles:

1. **Planner Agent** — Reads project repos (Spark/dbt), understands DAG structure, generates optimization plan before execution
2. **Analyzer Agent** — Parses SQL queries, detects expensive patterns (full scans, Cartesian joins, missing indexes, N+1 patterns)
3. **Optimizer Agent** — Proposes concrete fixes: query rewrites, materialization changes, engine routing decisions
4. **Executor Agent** — Runs pipelines through the selected engine, collects metrics, feeds results back to the loop

---

## 3. Key Technology Choices

### 3.1 Agent Framework: **rig** (Rust)

```rust
use rig::{completion::Prompt, providers::openai};

let agent = openai::Client::from_env()
    .agent("gpt-4o")
    .preamble("You are a data pipeline optimization agent...")
    .tool(sql_analyzer_tool)
    .tool(spark_reader_tool)
    .tool(polars_runner_tool)
    .build();
```

- Unified interface across 20+ LLM providers
- Native tool calling with typed inputs/outputs
- Streaming support for long-running analysis
- Production-proven

### 3.2 SQL Analysis: **sqlparser-rs** + **SQLGlot**

| Tool | Language | Role |
|------|----------|------|
| `sqlparser-rs` | Rust | Parse SQL into AST, detect patterns, rewrite queries at the syntax level |
| SQLGlot | Python | Transpile between 30 SQL dialects, built-in query optimizer, semantic analysis |

Key capabilities:
- Parse dbt model SQL and detect anti-patterns
- Transpile queries between Postgres/Spark/DuckDB/Trino dialects
- Analyze EXPLAIN plans from PostgreSQL
- Detect: full table scans, missing WHERE clauses, expensive JOINs, unnecessary subqueries

### 3.3 Multi-Engine Routing: **Ibis** + **Substrait**

**Ibis** (6.4k★) is the portable Python DataFrame library:
- Single API across 20+ backends: DuckDB, Polars, DataFusion, PySpark, PostgreSQL, BigQuery, Snowflake
- Compiles expressions to native backend SQL/operations via SQLGlot
- Change backend with one line: `ibis.set_backend("polars")` → `ibis.set_backend("pyspark")`

**Substrait** is the cross-language query plan format:
- Serialize query plans from one engine, execute on another
- DataFusion has native Substrait producer/consumer
- Enables: "compile in DuckDB, execute in Spark" patterns

This combination lets the Optimizer Agent make informed decisions:
- Small dataset? → Route to Polars/DuckDB (single-node, fast)
- Large distributed dataset? → Route to Spark
- Analytical workload? → Route to DataFusion
- Need SQL compatibility? → Route to DuckDB/PostgreSQL

### 3.4 dbt Integration

- **dbt MCP Server** (488★, official from dbt Labs) — exposes dbt CLI, discovery, SQL execution, semantic layer, lineage, codegen as MCP tools
- **dbt Agent Skills** (official) — best practices for AI agents working with dbt projects
- Mindpiercer can consume the dbt MCP server as a tool, giving agents full access to:
  - Model discovery and lineage
  - SQL compilation and execution
  - Test running and validation
  - Source freshness checking
  - Model performance history

### 3.5 Spark Project Analysis

Build a **Repo Scanner** tool that:
1. Walks a Spark project directory (Scala/PySpark)
2. Extracts SQL from `spark.sql()` calls, DataFrame operations, and config
3. Parses with `sqlparser-rs` and/or tree-sitter
4. Builds dependency graph of transformations
5. Identifies optimization opportunities:
   - Broadcast join candidates
   - Partition pruning opportunities
   - Cache/persist recommendations
   - Shuffle reduction strategies
   - Skew detection

### 3.6 PostgreSQL Query Optimization

Build a **Query Profiler** tool that:
1. Connects to PostgreSQL via `pg_stat_statements`
2. Identifies top-N expensive queries by total time/calls
3. Runs `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` on each
4. Parses explain output to detect:
   - Sequential scans on large tables → suggest indexes
   - Nested loops on large result sets → suggest hash joins
   - High buffer hit ratios → suggest materialized views
   - Lock contention patterns
5. Uses LLM to generate human-readable optimization report with concrete SQL fixes

---

## 4. Interface Layer

### 4.1 CLI: Pi-style conversational interface

A terminal-based conversational interface (like `pi` or `aichat`):
```
$ mindpiercer
🧠 mindpiercer v0.1.0

> analyze my spark project at ./etl-pipeline
📂 Scanning project...
Found 47 Spark jobs, 23 SQL queries, 12 DataFrame transformations

🔍 Analysis complete. Key findings:
  1. jobs/daily_aggregation.py: Full table scan on `events` (2.3TB)
     → Recommend partition pruning on `event_date`
  2. jobs/user_metrics.py: Shuffle-heavy join on skewed `user_id`
     → Recommend salted join or broadcast hint
  ...

> optimize query 1
```

Implementation: Rust CLI with `ratatui` or `crossterm` for rich terminal UI.

### 4.2 Web UI: Hono + TypeScript

```typescript
import { Hono } from 'hono'
import { zValidator } from '@hono/zod-validator'

const app = new Hono()
  .basePath('/api/v1')
  .route('/pipelines', pipelineRoutes)   // Pipeline management
  .route('/analysis', analysisRoutes)     // Query analysis
  .route('/optimize', optimizeRoutes)     // Optimization proposals
  .route('/execute', executeRoutes)       // Pipeline execution

export type AppRoutes = typeof app
```

Features:
- Pipeline DAG visualization
- Query analysis dashboard with EXPLAIN plan viewer
- Optimization proposal review/approve workflow
- Execution monitoring with metrics
- dbt model lineage browser

---

## 5. MCP Server Architecture

Mindpiercer should expose its capabilities as MCP tools, making it composable with any MCP-compatible agent:

```json
{
  "tools": [
    {"name": "analyze_spark_project", "description": "Scan and analyze a Spark project directory"},
    {"name": "analyze_sql_query", "description": "Parse and analyze a SQL query for optimization opportunities"},
    {"name": "explain_postgres_query", "description": "Run EXPLAIN ANALYZE on a PostgreSQL query"},
    {"name": "suggest_optimizations", "description": "Generate optimization recommendations"},
    {"name": "transpile_sql", "description": "Convert SQL between dialects (Postgres, Spark, DuckDB, etc.)"},
    {"name": "route_pipeline", "description": "Recommend the best engine for a given workload"},
    {"name": "run_pipeline", "description": "Execute a data pipeline on the selected engine"},
    {"name": "analyze_dbt_project", "description": "Analyze dbt models for performance issues"}
  ]
}
```

---

## 6. Project Structure (Proposed)

```
mindpiercer/
├── crates/
│   ├── mp-core/           # Agent orchestrator, planning loop
│   ├── mp-sql/            # SQL parsing, analysis, optimization (sqlparser-rs)
│   ├── mp-spark/          # Spark project scanner & analyzer
│   ├── mp-engines/        # Engine adapters (Polars, DataFusion, DuckDB)
│   ├── mp-postgres/       # PostgreSQL profiler & optimizer
│   ├── mp-mcp/            # MCP server implementation
│   └── mp-cli/            # Terminal UI (pi-style)
├── python/
│   ├── mp_dbt/            # dbt integration tools
│   ├── mp_ibis/           # Ibis-based engine routing
│   ├── mp_sqlglot/        # SQLGlot transpilation & optimization
│   └── mp_pyspark/        # PySpark job submission & analysis
├── ui/                    # Hono + TypeScript web UI
│   ├── src/
│   │   ├── api/           # API routes
│   │   ├── components/    # UI components
│   │   └── lib/           # Shared utilities
│   └── package.json
├── Cargo.toml             # Workspace root
└── README.md
```

---

## 7. Key Dependencies

### Rust Crates
| Crate | Purpose |
|-------|---------|
| `rig-core` | Agent framework (LLM, tools, RAG) |
| `sqlparser` | SQL parsing and AST manipulation |
| `polars` | High-performance DataFrame engine |
| `datafusion` | SQL query engine (Apache Arrow based) |
| `arrow` | Columnar memory format |
| `tokio` | Async runtime |
| `rmcp` | MCP server/client SDK |
| `clap` | CLI argument parsing |
| `ratatui` | Terminal UI |
| `serde` / `serde_json` | Serialization |
| `tree-sitter` | Code parsing (for Spark/Python/Scala repos) |

### Python Packages
| Package | Purpose |
|---------|---------|
| `ibis-framework` | Portable DataFrame API (engine routing) |
| `sqlglot` | SQL transpilation & optimization |
| `pyspark` | Spark interop |
| `dbt-core` | dbt CLI integration |
| `psycopg` | PostgreSQL connection |

### TypeScript / Node
| Package | Purpose |
|---------|---------|
| `hono` | Web framework |
| `@hono/zod-validator` | Request validation |
| `zod` | Schema validation |
| `drizzle-orm` | Database ORM (if needed for state) |

---

## 8. Development Phases

### Phase 1: Foundation
- [ ] Rust workspace setup with `mp-core` and `mp-sql`
- [ ] Basic agent loop with rig (connect to LLM, tool calling)
- [ ] SQL parser integration (sqlparser-rs)
- [ ] Simple CLI interface

### Phase 2: SQL Analysis
- [ ] PostgreSQL query profiler (pg_stat_statements + EXPLAIN)
- [ ] SQL anti-pattern detection engine
- [ ] Query optimization suggestion generator
- [ ] SQLGlot integration for transpilation

### Phase 3: Spark & dbt
- [ ] Spark project scanner (tree-sitter based)
- [ ] dbt MCP server integration
- [ ] dbt model analysis and optimization
- [ ] Pipeline DAG reconstruction

### Phase 4: Multi-Engine Routing
- [ ] Ibis integration for backend-agnostic pipelines
- [ ] Engine selection heuristics (size, complexity, available resources)
- [ ] Polars and DataFusion direct integration
- [ ] Substrait plan portability experiments

### Phase 5: UI & Polish
- [ ] Hono web UI with pipeline visualization
- [ ] MCP server exposure (make mindpiercer a tool for other agents)
- [ ] Optimization proposal review workflow
- [ ] Execution monitoring dashboard
