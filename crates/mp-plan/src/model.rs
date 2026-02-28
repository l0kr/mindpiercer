use serde::{Deserialize, Serialize};

/// A parsed Spark physical plan node
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PlanNode {
    /// The operator name (e.g., "SortMergeJoin", "BroadcastHashJoin", "FileScan", "Exchange", etc.)
    pub operator: String,
    /// The full text description of this node
    pub description: String,
    /// Whole-stage codegen stage ID if present (e.g., the number in `*(3)`)
    pub codegen_stage: Option<u32>,
    /// Child nodes
    pub children: Vec<PlanNode>,
    /// Extracted attributes specific to node type
    pub attributes: NodeAttributes,
}

/// Type-specific attributes extracted from plan node descriptions
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeAttributes {
    // FileScan attributes
    pub format: Option<String>,
    pub location: Option<String>,
    pub partition_filters: Option<Vec<String>>,
    pub pushed_filters: Option<Vec<String>>,
    pub data_filters: Option<Vec<String>>,
    pub read_schema: Option<String>,

    // Join attributes
    pub join_type: Option<String>,
    pub join_keys: Option<Vec<String>>,
    pub build_side: Option<String>,

    // Exchange attributes
    pub exchange_type: Option<String>,
    pub num_partitions: Option<u32>,

    // Sort attributes
    pub sort_order: Option<Vec<String>>,

    // Aggregate attributes
    pub aggregate_keys: Option<Vec<String>>,
    pub aggregate_functions: Option<Vec<String>>,

    // Size estimates if available
    pub size_in_bytes: Option<u64>,
    pub row_count: Option<u64>,
}
