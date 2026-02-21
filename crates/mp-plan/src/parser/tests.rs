use pretty_assertions::assert_eq;

use crate::parser::parse;

const EXAMPLE_PLAN: &str = "\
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

#[test]
fn parse_example_plan_root() {
    let root = parse(EXAMPLE_PLAN).unwrap();
    assert_eq!(root.operator, "HashAggregate");
    assert_eq!(root.codegen_stage, Some(3));
    assert_eq!(root.children.len(), 1);
}

#[test]
fn parse_example_plan_exchange() {
    let root = parse(EXAMPLE_PLAN).unwrap();
    let exchange = &root.children[0];
    assert_eq!(exchange.operator, "Exchange");
    assert_eq!(exchange.codegen_stage, None);
    assert_eq!(
        exchange.attributes.exchange_type.as_deref(),
        Some("hashpartitioning")
    );
    assert_eq!(exchange.attributes.num_partitions, Some(200));
    assert_eq!(exchange.children.len(), 1);
}

#[test]
fn parse_example_plan_join() {
    let root = parse(EXAMPLE_PLAN).unwrap();
    let join = &root.children[0].children[0].children[0].children[0];
    assert_eq!(join.operator, "BroadcastHashJoin");
    assert_eq!(join.codegen_stage, Some(2));
    assert_eq!(join.attributes.join_type.as_deref(), Some("Inner"));
    assert_eq!(join.attributes.build_side.as_deref(), Some("BuildRight"));
    assert_eq!(join.children.len(), 2, "join should have 2 children");
}

#[test]
fn parse_example_plan_filescan_left() {
    let root = parse(EXAMPLE_PLAN).unwrap();
    let join = &root.children[0].children[0].children[0].children[0];
    let filter_left = &join.children[0];
    assert_eq!(filter_left.operator, "Filter");

    let scan_left = &filter_left.children[0];
    assert_eq!(scan_left.operator, "FileScan");
    assert_eq!(scan_left.attributes.format.as_deref(), Some("parquet"));
    assert_eq!(scan_left.attributes.partition_filters.as_ref().unwrap(), &Vec::<String>::new());
    assert_eq!(
        scan_left.attributes.pushed_filters.as_ref().unwrap(),
        &["IsNotNull(product_id)"]
    );
    assert_eq!(
        scan_left.attributes.read_schema.as_deref(),
        Some("struct<product_id:int,quantity:int>")
    );
}

#[test]
fn parse_example_plan_filescan_right() {
    let root = parse(EXAMPLE_PLAN).unwrap();
    let join = &root.children[0].children[0].children[0].children[0];
    let broadcast = &join.children[1];
    assert_eq!(broadcast.operator, "BroadcastExchange");

    let filter_right = &broadcast.children[0];
    assert_eq!(filter_right.operator, "Filter");

    let scan_right = &filter_right.children[0];
    assert_eq!(scan_right.operator, "FileScan");
    assert_eq!(scan_right.attributes.format.as_deref(), Some("parquet"));
    assert_eq!(
        scan_right.attributes.pushed_filters.as_ref().unwrap(),
        &["IsNotNull(id)"]
    );
}

#[test]
fn parse_with_header() {
    let input = format!("== Physical Plan ==\n{EXAMPLE_PLAN}");
    let root = parse(&input).unwrap();
    assert_eq!(root.operator, "HashAggregate");
}

#[test]
fn parse_with_adaptive_wrapper() {
    let input = format!("AdaptiveSparkPlan isFinalPlan=false\n+- {EXAMPLE_PLAN}");
    let root = parse(&input).unwrap();
    // After stripping AdaptiveSparkPlan, root should still parse
    assert!(!root.operator.is_empty());
}

#[test]
fn parse_aggregate_attributes() {
    let root = parse(EXAMPLE_PLAN).unwrap();
    assert_eq!(
        root.attributes.aggregate_keys.as_ref().unwrap(),
        &["product_id#10"]
    );
    assert_eq!(
        root.attributes.aggregate_functions.as_ref().unwrap(),
        &["sum(quantity#12)", "count(1)"]
    );
}

#[test]
fn parse_tree_depth() {
    let root = parse(EXAMPLE_PLAN).unwrap();
    // Root -> Exchange -> HashAgg -> Project -> Join -> (Filter -> FileScan, BroadcastExchange -> Filter -> FileScan)
    // Verify overall structure by counting total nodes
    fn count_nodes(node: &crate::model::PlanNode) -> usize {
        1 + node.children.iter().map(count_nodes).sum::<usize>()
    }
    assert_eq!(count_nodes(&root), 10);
}
