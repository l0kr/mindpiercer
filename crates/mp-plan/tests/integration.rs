//! End-to-end integration tests: raw plan text → parse → analyze → JSON output,
//! plus CLI binary smoke tests.

use std::process::{Command, Output, Stdio};

use mp_plan::analyzer::{self, Category, Severity};
use mp_plan::parser;

// ---------------------------------------------------------------------------
// Realistic Spark plans used across tests
// ---------------------------------------------------------------------------

/// A TPC-H-style plan with SortMergeJoin, multiple exchanges, and no partition pruning.
const TPCH_STYLE_PLAN: &str = "\
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=true
+- *(5) HashAggregate(keys=[nation#20], functions=[sum(volume#30)])
   +- Exchange hashpartitioning(nation#20, 200), ENSURE_REQUIREMENTS, [plan_id=100]
      +- *(4) HashAggregate(keys=[nation#20], functions=[partial_sum(volume#30)])
         +- *(4) Project [nation#20, volume#30]
            +- *(4) SortMergeJoin [custkey#10], [custkey#40], Inner
               :- *(2) Sort [custkey#10 ASC NULLS FIRST], false, 0
               :  +- Exchange hashpartitioning(custkey#10, 200), ENSURE_REQUIREMENTS, [plan_id=80]
               :     +- *(1) Filter isnotnull(custkey#10)
               :        +- *(1) FileScan parquet [custkey#10,nation#20] Batched: true, DataFilters: [isnotnull(custkey#10)], Format: Parquet, Location: InMemoryFileIndex[file:/data/customer], PartitionFilters: [], PushedFilters: [IsNotNull(custkey)], ReadSchema: struct<custkey:int,nation:string>
               +- *(3) Sort [custkey#40 ASC NULLS FIRST], false, 0
                  +- Exchange hashpartitioning(custkey#40, 200), ENSURE_REQUIREMENTS, [plan_id=90]
                     +- *(3) FileScan parquet [custkey#40,volume#30] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex[file:/data/orders], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<custkey:int,volume:double>";

/// A plan with a CartesianProduct — critical issue.
const CARTESIAN_PLAN: &str = "\
CartesianProduct
:- FileScan parquet [a#0] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex[file:/data/left], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<a:int>
+- FileScan parquet [b#1] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex[file:/data/right], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<b:int>";

/// A well-optimized plan with BroadcastHashJoin and partition pruning — should be clean.
const CLEAN_PLAN: &str = "\
*(2) BroadcastHashJoin [id#0], [id#1], Inner, BuildRight, false
:- *(2) FileScan parquet [id#0,val#2] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex[file:/data/facts], PartitionFilters: [dt#3 = 2024-01-01], PushedFilters: [], ReadSchema: struct<id:int,val:double>
+- BroadcastExchange HashedRelationBroadcastMode(List(input[0, int, false]),false), [plan_id=5]
   +- *(1) FileScan parquet [id#1,name#4] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex[file:/data/dims], PartitionFilters: [region#5 = US], PushedFilters: [], ReadSchema: struct<id:int,name:string>";

/// A plan with Filter above FileScan that has empty PushedFilters — should flag missing pushdown.
const NO_PUSHDOWN_PLAN: &str = "\
*(1) Filter isnotnull(status#5)
+- *(1) FileScan parquet [id#0,status#5] Batched: true, DataFilters: [], Format: Parquet, Location: InMemoryFileIndex[file:/data/events], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<id:int,status:string>";

// ---------------------------------------------------------------------------
// Library integration tests: parse → analyze round-trip
// ---------------------------------------------------------------------------

#[test]
fn tpch_plan_parse_and_analyze() {
    let plan = parser::parse(TPCH_STYLE_PLAN).unwrap();

    // Verify tree structure
    assert_eq!(plan.operator, "HashAggregate");
    assert_eq!(plan.codegen_stage, Some(5));

    // Walk down to the SortMergeJoin
    let exchange = &plan.children[0];
    assert_eq!(exchange.operator, "Exchange");
    let agg2 = &exchange.children[0];
    let project = &agg2.children[0];
    let smj = &project.children[0];
    assert_eq!(smj.operator, "SortMergeJoin");
    assert_eq!(smj.attributes.join_type.as_deref(), Some("Inner"));
    assert_eq!(smj.children.len(), 2);

    // Analyze
    let findings = analyzer::analyze(&plan);

    // Must detect SortMergeJoin
    assert!(
        findings
            .iter()
            .any(|f| f.category == Category::JoinStrategy && f.title.contains("SortMergeJoin")),
        "should flag SortMergeJoin: {findings:?}"
    );

    // Must detect missing partition pruning on both FileScan nodes
    let pruning: Vec<_> = findings
        .iter()
        .filter(|f| f.category == Category::PartitionPruning)
        .collect();
    assert_eq!(pruning.len(), 2, "both scans have empty PartitionFilters");

    // 3 Exchanges total — should NOT trigger excessive shuffle (threshold >3)
    assert!(
        !findings.iter().any(|f| f.category == Category::Shuffle),
        "3 exchanges should not trigger excessive shuffle warning"
    );
}

#[test]
fn cartesian_plan_critical_finding() {
    let plan = parser::parse(CARTESIAN_PLAN).unwrap();
    assert_eq!(plan.operator, "CartesianProduct");
    assert_eq!(plan.children.len(), 2);

    let findings = analyzer::analyze(&plan);

    let critical: Vec<_> = findings
        .iter()
        .filter(|f| f.severity == Severity::Critical)
        .collect();
    assert_eq!(critical.len(), 1);
    assert_eq!(critical[0].category, Category::CartesianProduct);
    assert!(critical[0].title.contains("CartesianProduct"));
}

#[test]
fn clean_plan_minimal_findings() {
    let plan = parser::parse(CLEAN_PLAN).unwrap();
    assert_eq!(plan.operator, "BroadcastHashJoin");

    // Both scans have partition filters, so no partition pruning warnings
    let left = &plan.children[0];
    assert!(
        left.attributes
            .partition_filters
            .as_ref()
            .unwrap()
            .len()
            > 0
    );

    let findings = analyzer::analyze(&plan);

    // Should have no critical or warning-level findings
    let serious: Vec<_> = findings
        .iter()
        .filter(|f| f.severity == Severity::Critical || f.severity == Severity::Warning)
        .collect();
    assert!(
        serious.is_empty(),
        "clean plan should have no critical/warning findings, got: {serious:?}"
    );
}

#[test]
fn no_pushdown_detected() {
    let plan = parser::parse(NO_PUSHDOWN_PLAN).unwrap();
    assert_eq!(plan.operator, "Filter");

    let findings = analyzer::analyze(&plan);
    assert!(
        findings
            .iter()
            .any(|f| f.category == Category::FilterPushdown),
        "should detect filter not pushed down: {findings:?}"
    );
}

#[test]
fn findings_serialize_deserialize_roundtrip() {
    let plan = parser::parse(TPCH_STYLE_PLAN).unwrap();
    let findings = analyzer::analyze(&plan);
    assert!(!findings.is_empty());

    // Serialize to JSON and back
    let json = serde_json::to_string(&findings).unwrap();
    let deserialized: Vec<analyzer::Finding> = serde_json::from_str(&json).unwrap();
    assert_eq!(findings.len(), deserialized.len());

    for (orig, deser) in findings.iter().zip(deserialized.iter()) {
        assert_eq!(orig.title, deser.title);
        assert_eq!(orig.severity, deser.severity);
        assert_eq!(orig.category, deser.category);
        assert_eq!(orig.location, deser.location);
    }
}

#[test]
fn plan_node_serialize_deserialize_roundtrip() {
    let plan = parser::parse(TPCH_STYLE_PLAN).unwrap();

    let json = serde_json::to_string_pretty(&plan).unwrap();
    let deserialized: mp_plan::model::PlanNode = serde_json::from_str(&json).unwrap();

    assert_eq!(plan.operator, deserialized.operator);
    assert_eq!(plan.codegen_stage, deserialized.codegen_stage);
    assert_eq!(plan.children.len(), deserialized.children.len());
}

// ---------------------------------------------------------------------------
// CLI binary integration tests
// ---------------------------------------------------------------------------

/// Run the mp-plan binary with the given args, piping `stdin_data` to stdin.
fn run_mp_plan(args: &[&str], stdin_data: &str) -> Output {
    use std::io::Write;

    let mut child = Command::new(env!("CARGO_BIN_EXE_mp-plan"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("failed to spawn mp-plan");

    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin_data.as_bytes())
        .unwrap();

    child.wait_with_output().expect("failed to wait on mp-plan")
}

#[test]
fn cli_analyze_human_output() {
    let output = run_mp_plan(&["analyze"], TPCH_STYLE_PLAN);

    assert!(output.status.success(), "exit code should be 0");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("SortMergeJoin detected"), "stdout: {stdout}");
    assert!(stdout.contains("No partition pruning"), "stdout: {stdout}");
    assert!(stdout.contains("Summary:"), "stdout: {stdout}");
}

#[test]
fn cli_analyze_json_output() {
    let output = run_mp_plan(&["analyze", "--json"], TPCH_STYLE_PLAN);

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    let findings: Vec<serde_json::Value> =
        serde_json::from_str(&stdout).expect("output should be valid JSON");
    assert!(!findings.is_empty());

    // Every finding must have the expected keys
    for f in &findings {
        assert!(f.get("severity").is_some());
        assert!(f.get("category").is_some());
        assert!(f.get("title").is_some());
        assert!(f.get("description").is_some());
        assert!(f.get("suggestion").is_some());
        assert!(f.get("location").is_some());
    }
}

#[test]
fn cli_parse_json_output() {
    let output = run_mp_plan(&["parse"], CLEAN_PLAN);

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    let node: serde_json::Value =
        serde_json::from_str(&stdout).expect("parse output should be valid JSON");
    assert_eq!(node["operator"], "BroadcastHashJoin");
    assert!(node["children"].as_array().unwrap().len() == 2);
}

#[test]
fn cli_analyze_clean_plan_no_warnings() {
    let output = run_mp_plan(&["analyze"], CLEAN_PLAN);

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    // No critical or warning icons
    assert!(!stdout.contains("🔴"), "should have no critical: {stdout}");
    assert!(!stdout.contains("🟡"), "should have no warnings: {stdout}");
}

#[test]
fn cli_analyze_cartesian_shows_critical() {
    let output = run_mp_plan(&["analyze", "--json"], CARTESIAN_PLAN);

    assert!(output.status.success());

    let stdout = String::from_utf8_lossy(&output.stdout);
    let findings: Vec<serde_json::Value> = serde_json::from_str(&stdout).unwrap();

    let critical: Vec<_> = findings
        .iter()
        .filter(|f| f["severity"] == "Critical")
        .collect();
    assert_eq!(critical.len(), 1);
    assert_eq!(critical[0]["category"], "CartesianProduct");
}

#[test]
fn cli_empty_input_fails() {
    let output = run_mp_plan(&["analyze"], "");

    assert!(!output.status.success(), "empty input should fail");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("empty"), "stderr: {stderr}");
}

#[test]
fn cli_parse_then_analyze_roundtrip() {
    // Parse to JSON, then verify the JSON can be deserialized back and analyzed
    let parse_output = run_mp_plan(&["parse"], TPCH_STYLE_PLAN);

    assert!(parse_output.status.success());

    let json = String::from_utf8_lossy(&parse_output.stdout);
    let plan: mp_plan::model::PlanNode = serde_json::from_str(&json).unwrap();
    let findings = analyzer::analyze(&plan);

    // Same findings as direct parse → analyze
    let direct_plan = parser::parse(TPCH_STYLE_PLAN).unwrap();
    let direct_findings = analyzer::analyze(&direct_plan);

    assert_eq!(findings.len(), direct_findings.len());
    for (a, b) in findings.iter().zip(direct_findings.iter()) {
        assert_eq!(a.title, b.title);
        assert_eq!(a.severity, b.severity);
    }
}
