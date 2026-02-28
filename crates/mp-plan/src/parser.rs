#[cfg(test)]
mod tests;

use crate::model::{NodeAttributes, PlanNode};

/// Parse a Spark physical plan text into a `PlanNode` tree.
///
/// Accepts the output of `df.explain("simple")` or `df.explain()`.
/// Strips `== Physical Plan ==`, `== Final Plan ==`, and `AdaptiveSparkPlan` wrappers.
pub fn parse(input: &str) -> Result<PlanNode, ParseError> {
    let lines = preprocess(input);
    if lines.is_empty() {
        return Err(ParseError::Empty);
    }

    let entries: Vec<(usize, PlanNode)> = lines
        .iter()
        .map(|line| {
            let (depth, text) = strip_tree_chars(line);
            let node = parse_node_line(text);
            (depth, node)
        })
        .collect();

    build_tree(entries)
}

#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("empty plan")]
    Empty,
    #[error("malformed plan: {0}")]
    Malformed(String),
}

/// Pre-process the raw input: strip headers, blank lines, and the AdaptiveSparkPlan wrapper.
fn preprocess(input: &str) -> Vec<String> {
    let mut lines: Vec<&str> = input.lines().collect();

    // Remove header lines
    lines.retain(|l| {
        let trimmed = l.trim();
        !trimmed.is_empty()
            && !trimmed.starts_with("== Physical Plan ==")
            && !trimmed.starts_with("== Final Plan ==")
            && !trimmed.starts_with("== Initial Plan ==")
    });

    // If the first line is AdaptiveSparkPlan, drop it and dedent children
    if let Some(first) = lines.first() {
        let trimmed = first.trim();
        if trimmed.starts_with("AdaptiveSparkPlan") {
            lines.remove(0);
        }
    }

    lines.iter().map(|l| l.to_string()).collect()
}

/// Determine the depth of a line by finding the column position where the operator text starts.
/// Tree-drawing characters are: ' ', '+', '-', ':', '|'
fn strip_tree_chars(line: &str) -> (usize, &str) {
    let bytes = line.as_bytes();
    let mut pos = 0;
    while pos < bytes.len() {
        match bytes[pos] {
            b' ' | b'+' | b'-' | b':' | b'|' => pos += 1,
            _ => break,
        }
    }
    (pos, &line[pos..])
}

/// Parse the text portion of a single node line into a `PlanNode`.
fn parse_node_line(text: &str) -> PlanNode {
    let (codegen_stage, rest) = parse_codegen_prefix(text);
    let (operator, _description) = parse_operator(rest);

    let mut attributes = NodeAttributes::default();
    extract_attributes(&operator, rest, &mut attributes);

    PlanNode {
        operator,
        description: rest.to_string(),
        codegen_stage,
        children: Vec::new(),
        attributes,
    }
}

/// Parse the `*(N) ` codegen prefix if present. Returns (Option<stage_id>, remaining text).
fn parse_codegen_prefix(text: &str) -> (Option<u32>, &str) {
    if text.starts_with('*') {
        // Look for pattern *(N)
        if let Some(paren_end) = text.find(") ") {
            let inside = &text[1..paren_end + 1]; // e.g. "(3)"
            if inside.starts_with('(') && inside.ends_with(')') {
                if let Ok(n) = inside[1..inside.len() - 1].parse::<u32>() {
                    return (Some(n), text[paren_end + 2..].trim_start());
                }
            }
        }
    }
    (None, text)
}

/// Extract operator name from the text. The operator name is the first word, or up to the first
/// space/parenthesis.
fn parse_operator(text: &str) -> (String, String) {
    // Operator ends at first space or the whole string
    let op_end = text
        .find(|c: char| c == ' ' || c == '(')
        .unwrap_or(text.len());

    let operator = text[..op_end].to_string();
    let description = text.to_string();
    (operator, description)
}

/// Extract type-specific attributes based on operator name.
fn extract_attributes(operator: &str, text: &str, attrs: &mut NodeAttributes) {
    match operator {
        op if op.starts_with("FileScan") => extract_filescan_attrs(text, attrs),
        "SortMergeJoin" | "BroadcastHashJoin" | "ShuffledHashJoin" => {
            extract_join_attrs(text, attrs);
        }
        "BroadcastNestedLoopJoin" | "CartesianProduct" => {
            extract_join_attrs(text, attrs);
        }
        "Exchange" | "BroadcastExchange" | "ShuffleExchange" => {
            extract_exchange_attrs(text, attrs);
        }
        "Sort" => extract_sort_attrs(text, attrs),
        "HashAggregate" | "SortAggregate" | "ObjectHashAggregate" => {
            extract_aggregate_attrs(text, attrs);
        }
        _ => {}
    }
}

fn extract_filescan_attrs(text: &str, attrs: &mut NodeAttributes) {
    // Format: FileScan parquet [cols] key: val, key: val, ...
    // or: FileScan csv [cols] ...
    let after_filescan = text.strip_prefix("FileScan").unwrap_or(text).trim_start();

    // The format word comes next
    let format_end = after_filescan
        .find(|c: char| c == ' ' || c == '[')
        .unwrap_or(after_filescan.len());
    let format = &after_filescan[..format_end];
    if !format.is_empty() {
        attrs.format = Some(format.to_string());
    }

    // Extract key-value pairs from the rest
    extract_kv(text, "Location:", |v| {
        attrs.location = Some(v.to_string());
    });
    extract_bracket_list(text, "PartitionFilters:", |items| {
        attrs.partition_filters = Some(items);
    });
    extract_bracket_list(text, "PushedFilters:", |items| {
        attrs.pushed_filters = Some(items);
    });
    extract_bracket_list(text, "DataFilters:", |items| {
        attrs.data_filters = Some(items);
    });
    extract_kv(text, "ReadSchema:", |v| {
        attrs.read_schema = Some(v.to_string());
    });
}

fn extract_join_attrs(text: &str, attrs: &mut NodeAttributes) {
    // Pattern: OperatorName [keys_left], [keys_right], JoinType, BuildSide, ...
    // Some joins use parens, some use space-separated args after the operator name.
    let args = extract_paren_args(text);
    let args_str = if args.is_empty() {
        // Fall back to everything after the operator name
        let op_end = text
            .find(|c: char| c == ' ' || c == '(')
            .unwrap_or(text.len());
        text[op_end..].trim().to_string()
    } else {
        args
    };
    if args_str.is_empty() {
        return;
    }

    // Split args by top-level commas (respecting brackets)
    let parts = split_top_level(&args_str);

    // Look for join type keywords
    for part in &parts {
        let trimmed = part.trim();
        match trimmed {
            "Inner" | "LeftOuter" | "RightOuter" | "FullOuter" | "Cross" | "LeftSemi"
            | "LeftAnti" => {
                attrs.join_type = Some(trimmed.to_string());
            }
            "BuildRight" | "BuildLeft" => {
                attrs.build_side = Some(trimmed.to_string());
            }
            _ => {}
        }
    }

    // Extract join keys from bracket groups
    let mut keys = Vec::new();
    for part in &parts {
        let trimmed = part.trim();
        if trimmed.starts_with('[') && trimmed.ends_with(']') {
            keys.push(trimmed[1..trimmed.len() - 1].trim().to_string());
        }
    }
    if !keys.is_empty() {
        attrs.join_keys = Some(keys);
    }
}

fn extract_exchange_attrs(text: &str, attrs: &mut NodeAttributes) {
    // Pattern: Exchange hashpartitioning(col, 200), ...
    // or: BroadcastExchange HashedRelationBroadcastMode(...)
    let after_op = if let Some(rest) = text.strip_prefix("Exchange") {
        rest.trim_start()
    } else if let Some(rest) = text.strip_prefix("BroadcastExchange") {
        rest.trim_start()
    } else if let Some(rest) = text.strip_prefix("ShuffleExchange") {
        rest.trim_start()
    } else {
        text
    };

    // Exchange type is the first word/function
    if after_op.starts_with("hashpartitioning") {
        attrs.exchange_type = Some("hashpartitioning".to_string());
        // Try to extract num_partitions — last number in the parens
        if let Some(args) = extract_paren_content(after_op) {
            let parts = split_top_level(&args);
            if let Some(last) = parts.last() {
                if let Ok(n) = last.trim().parse::<u32>() {
                    attrs.num_partitions = Some(n);
                }
            }
        }
    } else if after_op.starts_with("rangepartitioning") {
        attrs.exchange_type = Some("rangepartitioning".to_string());
    } else if after_op.starts_with("SinglePartition") {
        attrs.exchange_type = Some("SinglePartition".to_string());
    } else if after_op.starts_with("RoundRobinPartitioning") {
        attrs.exchange_type = Some("RoundRobinPartitioning".to_string());
    } else if after_op.starts_with("HashedRelationBroadcastMode") {
        attrs.exchange_type = Some("HashedRelationBroadcastMode".to_string());
    }
}

fn extract_sort_attrs(text: &str, attrs: &mut NodeAttributes) {
    let args = extract_paren_args(text);
    if !args.is_empty() {
        let parts = split_top_level(&args);
        let mut orders = Vec::new();
        for part in parts {
            let trimmed = part.trim();
            if !trimmed.is_empty() && trimmed != "true" && trimmed != "false" {
                orders.push(trimmed.to_string());
            }
        }
        if !orders.is_empty() {
            attrs.sort_order = Some(orders);
        }
    }
}

fn extract_aggregate_attrs(text: &str, attrs: &mut NodeAttributes) {
    // Pattern: HashAggregate(keys=[col1, col2], functions=[fn1, fn2])
    // Extract keys=
    if let Some(keys_start) = text.find("keys=[") {
        let start = keys_start + 6;
        if let Some(end) = find_matching_bracket(text, start - 1) {
            let keys_str = &text[start..end];
            let keys: Vec<String> = keys_str
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !keys.is_empty() {
                attrs.aggregate_keys = Some(keys);
            }
        }
    }

    // Extract functions=
    if let Some(fn_start) = text.find("functions=[") {
        let start = fn_start + 11;
        if let Some(end) = find_matching_bracket(text, start - 1) {
            let fns_str = &text[start..end];
            let fns: Vec<String> = split_top_level(fns_str)
                .into_iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if !fns.is_empty() {
                attrs.aggregate_functions = Some(fns);
            }
        }
    }
}

/// Extract the content inside the first top-level parenthesized group.
fn extract_paren_args(text: &str) -> String {
    extract_paren_content(text).unwrap_or_default()
}

fn extract_paren_content(text: &str) -> Option<String> {
    let start = text.find('(')?;
    let mut depth = 0;
    let bytes = text.as_bytes();
    for i in start..bytes.len() {
        match bytes[i] {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(text[start + 1..i].to_string());
                }
            }
            _ => {}
        }
    }
    None
}

/// Find matching `]` for a `[` at position `pos`.
fn find_matching_bracket(text: &str, pos: usize) -> Option<usize> {
    let bytes = text.as_bytes();
    if bytes[pos] != b'[' {
        return None;
    }
    let mut depth = 0;
    for i in pos..bytes.len() {
        match bytes[i] {
            b'[' => depth += 1,
            b']' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

/// Split a string by top-level commas (not inside parens or brackets).
fn split_top_level(s: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut depth_paren = 0i32;
    let mut depth_bracket = 0i32;
    let mut current = String::new();

    for c in s.chars() {
        match c {
            '(' => {
                depth_paren += 1;
                current.push(c);
            }
            ')' => {
                depth_paren -= 1;
                current.push(c);
            }
            '[' => {
                depth_bracket += 1;
                current.push(c);
            }
            ']' => {
                depth_bracket -= 1;
                current.push(c);
            }
            ',' if depth_paren == 0 && depth_bracket == 0 => {
                parts.push(std::mem::take(&mut current));
            }
            _ => current.push(c),
        }
    }
    if !current.is_empty() {
        parts.push(current);
    }
    parts
}

/// Extract a key-value pair from the text. The value extends until the next comma-space-key pattern
/// or end of string.
fn extract_kv(text: &str, key: &str, mut f: impl FnMut(&str)) {
    if let Some(start) = text.find(key) {
        let value_start = start + key.len();
        let rest = text[value_start..].trim_start();
        // Value ends at the next ", KEY:" pattern or end of string
        let end = rest
            .find(", ")
            .and_then(|comma_pos| {
                // Check if what follows the comma looks like another key
                let after = &rest[comma_pos + 2..];
                if after
                    .chars()
                    .next()
                    .is_some_and(|c| c.is_ascii_uppercase())
                {
                    Some(comma_pos)
                } else {
                    // Keep scanning
                    let mut pos = comma_pos + 2;
                    loop {
                        match rest[pos..].find(", ") {
                            Some(next) => {
                                let after = &rest[pos + next + 2..];
                                if after
                                    .chars()
                                    .next()
                                    .is_some_and(|c| c.is_ascii_uppercase())
                                {
                                    return Some(pos + next);
                                }
                                pos += next + 2;
                            }
                            None => return None,
                        }
                    }
                }
            })
            .unwrap_or(rest.len());
        let value = rest[..end].trim();
        if !value.is_empty() {
            f(value);
        }
    }
}

/// Extract a bracket list like `PushedFilters: [IsNotNull(id), ...]`.
fn extract_bracket_list(text: &str, key: &str, mut f: impl FnMut(Vec<String>)) {
    if let Some(start) = text.find(key) {
        let rest = &text[start + key.len()..];
        let rest = rest.trim_start();
        if rest.starts_with('[') {
            if let Some(end) = find_matching_bracket(rest, 0) {
                let inside = &rest[1..end];
                if inside.trim().is_empty() {
                    f(Vec::new());
                } else {
                    let items = split_top_level(inside)
                        .into_iter()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect();
                    f(items);
                }
            }
        }
    }
}

/// Build a tree from a flat list of (depth, node) pairs.
fn build_tree(entries: Vec<(usize, PlanNode)>) -> Result<PlanNode, ParseError> {
    if entries.is_empty() {
        return Err(ParseError::Empty);
    }

    // Stack holds (depth, node_index_in_result)
    // We'll build nodes in a Vec and set children at the end.
    let mut nodes: Vec<(usize, PlanNode)> = Vec::new();

    for (depth, node) in entries {
        // Pop nodes from the stack that are at the same or greater depth — they are not parents
        // of this new node.
        // Find the parent: last node in the stack with depth < current depth.
        nodes.push((depth, node));
    }

    // Now reconstruct the tree. Work backwards: each node's parent is the nearest preceding node
    // with strictly smaller depth.
    let len = nodes.len();
    // children_of[i] collects child indices in order
    let mut children_of: Vec<Vec<usize>> = vec![Vec::new(); len];

    for i in (1..len).rev() {
        let (depth_i, _) = &nodes[i];
        let depth_i = *depth_i;
        // Scan backwards for parent
        for j in (0..i).rev() {
            if nodes[j].0 < depth_i {
                children_of[j].push(i);
                break;
            }
        }
    }

    // Build the tree bottom-up
    fn take_node(
        idx: usize,
        nodes: &mut Vec<(usize, PlanNode)>,
        children_of: &Vec<Vec<usize>>,
        taken: &mut Vec<Option<PlanNode>>,
    ) {
        // Process children first (children_of[idx] is in reverse order because we iterated in
        // reverse)
        for &child_idx in children_of[idx].iter().rev() {
            take_node(child_idx, nodes, children_of, taken);
        }
        let mut node = std::mem::take(&mut nodes[idx].1);
        for &child_idx in children_of[idx].iter().rev() {
            if let Some(child) = taken[child_idx].take() {
                node.children.push(child);
            }
        }
        taken[idx] = Some(node);
    }

    let mut taken: Vec<Option<PlanNode>> = vec![None; len];
    take_node(0, &mut nodes, &children_of, &mut taken);

    taken[0]
        .take()
        .ok_or_else(|| ParseError::Malformed("failed to build tree".to_string()))
}
