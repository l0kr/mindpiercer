use crate::analyzer::{analyze, Category, Severity};
use crate::model::{NodeAttributes, PlanNode};

fn leaf(operator: &str, codegen: Option<u32>, attrs: NodeAttributes) -> PlanNode {
    PlanNode {
        operator: operator.to_string(),
        description: operator.to_string(),
        codegen_stage: codegen,
        children: Vec::new(),
        attributes: attrs,
    }
}

fn node(
    operator: &str,
    codegen: Option<u32>,
    attrs: NodeAttributes,
    children: Vec<PlanNode>,
) -> PlanNode {
    PlanNode {
        operator: operator.to_string(),
        description: operator.to_string(),
        codegen_stage: codegen,
        children,
        attributes: attrs,
    }
}

#[test]
fn detect_sort_merge_join() {
    let plan = node(
        "SortMergeJoin",
        Some(1),
        NodeAttributes::default(),
        vec![
            leaf("FileScan", Some(1), NodeAttributes::default()),
            leaf("FileScan", Some(1), NodeAttributes::default()),
        ],
    );
    let findings = analyze(&plan);
    assert!(
        findings.iter().any(|f| f.category == Category::JoinStrategy),
        "should detect SortMergeJoin"
    );
}

#[test]
fn detect_missing_partition_pruning() {
    let scan = leaf(
        "FileScan",
        Some(1),
        NodeAttributes {
            partition_filters: Some(Vec::new()),
            pushed_filters: Some(vec!["IsNotNull(id)".to_string()]),
            ..Default::default()
        },
    );
    let plan = node("Project", Some(1), NodeAttributes::default(), vec![scan]);
    let findings = analyze(&plan);
    assert!(
        findings
            .iter()
            .any(|f| f.category == Category::PartitionPruning),
        "should flag empty partition filters"
    );
}

#[test]
fn detect_cartesian_product() {
    let plan = node(
        "CartesianProduct",
        None,
        NodeAttributes::default(),
        vec![
            leaf("FileScan", Some(1), NodeAttributes::default()),
            leaf("FileScan", Some(1), NodeAttributes::default()),
        ],
    );
    let findings = analyze(&plan);
    let critical = findings
        .iter()
        .find(|f| f.category == Category::CartesianProduct);
    assert!(critical.is_some(), "should detect CartesianProduct");
    assert_eq!(critical.unwrap().severity, Severity::Critical);
}

#[test]
fn detect_broadcast_nested_loop_join() {
    let plan = node(
        "BroadcastNestedLoopJoin",
        None,
        NodeAttributes::default(),
        vec![
            leaf("FileScan", Some(1), NodeAttributes::default()),
            leaf("FileScan", Some(1), NodeAttributes::default()),
        ],
    );
    let findings = analyze(&plan);
    assert!(
        findings
            .iter()
            .any(|f| f.category == Category::CartesianProduct),
        "should detect BroadcastNestedLoopJoin as cartesian"
    );
}

#[test]
fn detect_excessive_shuffles() {
    // Build a plan with 4 exchanges
    let scan = leaf("FileScan", Some(1), NodeAttributes::default());
    let ex1 = node("Exchange", None, NodeAttributes::default(), vec![scan]);
    let ex2 = node("Exchange", None, NodeAttributes::default(), vec![ex1]);
    let ex3 = node("Exchange", None, NodeAttributes::default(), vec![ex2]);
    let ex4 = node("Exchange", None, NodeAttributes::default(), vec![ex3]);

    let findings = analyze(&ex4);
    assert!(
        findings.iter().any(|f| f.category == Category::Shuffle),
        "should flag >3 exchanges"
    );
}

#[test]
fn no_excessive_shuffle_for_few_exchanges() {
    let scan = leaf("FileScan", Some(1), NodeAttributes::default());
    let ex1 = node("Exchange", None, NodeAttributes::default(), vec![scan]);
    let findings = analyze(&ex1);
    assert!(
        !findings.iter().any(|f| f.category == Category::Shuffle),
        "should not flag 1 exchange"
    );
}

#[test]
fn detect_missing_codegen() {
    let plan = node(
        "Filter",
        None, // no codegen stage
        NodeAttributes::default(),
        vec![leaf("FileScan", Some(1), NodeAttributes::default())],
    );
    let findings = analyze(&plan);
    assert!(
        findings.iter().any(|f| f.category == Category::CodeGen),
        "should flag Filter outside codegen"
    );
}

#[test]
fn no_codegen_warning_when_present() {
    let plan = node(
        "Filter",
        Some(1), // has codegen
        NodeAttributes::default(),
        vec![leaf("FileScan", Some(1), NodeAttributes::default())],
    );
    let findings = analyze(&plan);
    assert!(
        !findings.iter().any(|f| f.category == Category::CodeGen),
        "should not flag Filter with codegen"
    );
}

#[test]
fn detect_no_filter_pushdown() {
    let scan = leaf(
        "FileScan",
        Some(1),
        NodeAttributes {
            pushed_filters: Some(Vec::new()),
            ..Default::default()
        },
    );
    let plan = node("Filter", Some(1), NodeAttributes::default(), vec![scan]);
    let findings = analyze(&plan);
    assert!(
        findings
            .iter()
            .any(|f| f.category == Category::FilterPushdown),
        "should flag filter not pushed down"
    );
}

#[test]
fn no_pushdown_warning_when_pushed() {
    let scan = leaf(
        "FileScan",
        Some(1),
        NodeAttributes {
            pushed_filters: Some(vec!["IsNotNull(id)".to_string()]),
            ..Default::default()
        },
    );
    let plan = node("Filter", Some(1), NodeAttributes::default(), vec![scan]);
    let findings = analyze(&plan);
    assert!(
        !findings
            .iter()
            .any(|f| f.category == Category::FilterPushdown),
        "should not flag when filters are pushed"
    );
}

#[test]
fn analyze_example_plan() {
    let plan_text = "\
*(3) HashAggregate(keys=[product_id#10], functions=[sum(quantity#12), count(1)])
+- Exchange hashpartitioning(product_id#10, 200), ENSURE_REQUIREMENTS, [plan_id=45]
   +- *(2) HashAggregate(keys=[product_id#10], functions=[partial_sum(quantity#12), partial_count(1)])
      +- *(2) Project [product_id#10, quantity#12]
         +- *(2) BroadcastHashJoin [product_id#10], [id#0], Inner, BuildRight, false
            :- *(2) Filter isnotnull(product_id#10)
            :  +- *(2) FileScan parquet [product_id#10,quantity#12] Batched: true, DataFilters: [isnotnull(product_id#10)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/data/orders], PartitionFilters: [], PushedFilters: [IsNotNull(product_id)], ReadSchema: struct<product_id:int,quantity:int>
            +- BroadcastExchange HashedRelationBroadcastMode(List(cast(input[0, int, false] as bigint)),false), [plan_id=38]
               +- *(1) Filter isnotnull(id#0)
                  +- *(1) FileScan parquet [id#0,name#1] Batched: true, DataFilters: [isnotnull(id#0)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/data/products], PartitionFilters: [], PushedFilters: [IsNotNull(id)], ReadSchema: struct<id:int,name:string>";

    let plan = crate::parser::parse(plan_text).unwrap();
    let findings = analyze(&plan);

    // Should detect partition pruning issues for both FileScan nodes (both have empty PartitionFilters)
    let partition_findings: Vec<_> = findings
        .iter()
        .filter(|f| f.category == Category::PartitionPruning)
        .collect();
    assert_eq!(
        partition_findings.len(),
        2,
        "both FileScan nodes have empty partition filters"
    );

    // Should NOT have excessive shuffle (only 1 Exchange + 1 BroadcastExchange = 2)
    assert!(
        !findings.iter().any(|f| f.category == Category::Shuffle),
        "only 2 exchanges, should not flag"
    );
}
