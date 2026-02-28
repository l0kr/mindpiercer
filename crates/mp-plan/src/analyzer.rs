#[cfg(test)]
mod tests;

use crate::model::PlanNode;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Finding {
    pub severity: Severity,
    pub category: Category,
    pub title: String,
    pub description: String,
    pub suggestion: String,
    /// Path from root to the problematic node (operator names)
    pub location: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Severity {
    Critical,
    Warning,
    Info,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Category {
    JoinStrategy,
    PartitionPruning,
    Shuffle,
    CartesianProduct,
    CodeGen,
    FilterPushdown,
    DataSkew,
}

/// Analyze a parsed plan tree and return a list of findings.
pub fn analyze(plan: &PlanNode) -> Vec<Finding> {
    let mut findings = Vec::new();
    let mut path = Vec::new();
    analyze_node(plan, &mut findings, &mut path);

    // Check excessive shuffles across the entire plan
    let exchange_count = count_exchanges(plan);
    if exchange_count > 3 {
        findings.push(Finding {
            severity: Severity::Warning,
            category: Category::Shuffle,
            title: "Excessive shuffle exchanges".to_string(),
            description: format!("Plan contains {exchange_count} shuffle exchanges"),
            suggestion: format!(
                "Plan has {exchange_count} shuffle exchanges. \
                 Consider repartitioning data or using bucketing."
            ),
            location: vec![plan.operator.clone()],
        });
    }

    findings
}

fn analyze_node(node: &PlanNode, findings: &mut Vec<Finding>, path: &mut Vec<String>) {
    path.push(node.operator.clone());

    // Rule (a): SortMergeJoin detection
    if node.operator == "SortMergeJoin" {
        findings.push(Finding {
            severity: Severity::Warning,
            category: Category::JoinStrategy,
            title: "SortMergeJoin detected".to_string(),
            description: "SortMergeJoin requires both sides to be sorted and shuffled. \
                          A BroadcastHashJoin may be more efficient if one side is small."
                .to_string(),
            suggestion: "Consider using broadcast hint if one side is small: \
                         `df.hint('broadcast')`"
                .to_string(),
            location: path.clone(),
        });
    }

    // Rule (b): Missing partition pruning
    if node.operator.starts_with("FileScan") {
        if let Some(ref filters) = node.attributes.partition_filters {
            if filters.is_empty() {
                findings.push(Finding {
                    severity: Severity::Warning,
                    category: Category::PartitionPruning,
                    title: "No partition pruning".to_string(),
                    description: "FileScan has no partition filters. If the table is partitioned, \
                                  adding a filter on partition columns can significantly reduce I/O."
                        .to_string(),
                    suggestion: "Add a filter on partition columns to enable partition pruning"
                        .to_string(),
                    location: path.clone(),
                });
            }
        }
    }

    // Rule (c): No filter pushdown — FileScan with empty pushed_filters but a Filter parent
    if node.operator == "Filter" {
        check_filter_pushdown(node, findings, path);
    }

    // Rule (d): CartesianProduct or BroadcastNestedLoopJoin
    if node.operator == "CartesianProduct" || node.operator == "BroadcastNestedLoopJoin" {
        findings.push(Finding {
            severity: Severity::Critical,
            category: Category::CartesianProduct,
            title: format!("{} detected", node.operator),
            description: format!(
                "{} produces a cross product of its inputs. This is almost always unintentional \
                 and extremely expensive.",
                node.operator
            ),
            suggestion: "Cartesian product detected — this produces N×M rows. Add a join condition."
                .to_string(),
            location: path.clone(),
        });
    }

    // Rule (f): Missing codegen for operators that should normally have it
    if node.codegen_stage.is_none() {
        let should_have_codegen = matches!(
            node.operator.as_str(),
            "Filter" | "Project" | "HashAggregate" | "SortAggregate" | "BroadcastHashJoin"
                | "SortMergeJoin" | "ShuffledHashJoin"
        );
        if should_have_codegen {
            findings.push(Finding {
                severity: Severity::Info,
                category: Category::CodeGen,
                title: format!("{} outside WholeStageCodegen", node.operator),
                description: format!(
                    "{} is not running inside WholeStageCodegen. \
                     This may indicate a fallback to interpreted execution.",
                    node.operator
                ),
                suggestion: "Operator runs outside WholeStageCodegen. \
                             This may indicate a fallback to interpreted execution."
                    .to_string(),
                location: path.clone(),
            });
        }
    }

    // Recurse into children
    for child in &node.children {
        analyze_node(child, findings, path);
    }

    path.pop();
}

/// Check if a Filter node has a FileScan child with no pushed filters.
fn check_filter_pushdown(filter_node: &PlanNode, findings: &mut Vec<Finding>, path: &[String]) {
    for child in &filter_node.children {
        if child.operator.starts_with("FileScan") {
            if let Some(ref pushed) = child.attributes.pushed_filters {
                if pushed.is_empty() {
                    findings.push(Finding {
                        severity: Severity::Info,
                        category: Category::FilterPushdown,
                        title: "Filter not pushed down to data source".to_string(),
                        description: "A Filter operator sits above a FileScan with no pushed \
                                      filters. The data source is reading all rows."
                            .to_string(),
                        suggestion: "Filter is not pushed to the data source. \
                                     Check if the predicate can be pushed down."
                            .to_string(),
                        location: path.to_vec(),
                    });
                }
            }
        }
    }
}

/// Count Exchange nodes in the tree.
fn count_exchanges(node: &PlanNode) -> usize {
    let mut count = if node.operator == "Exchange"
        || node.operator == "BroadcastExchange"
        || node.operator == "ShuffleExchange"
    {
        1
    } else {
        0
    };
    for child in &node.children {
        count += count_exchanges(child);
    }
    count
}
