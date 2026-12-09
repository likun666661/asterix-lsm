use std::collections::BTreeMap;
use std::sync::Arc;

use super::JsonValue;
use crate::{Result, error::corrupt};

pub const DEFAULT_MAX_DYNAMIC_PATHS: usize = 512;

/// Admission policy applied independently to each output leaf.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PathPolicy {
    #[default]
    FrequencyRanked,
    ArrivalOrder,
}
pub type ColumnId = usize;
pub type NodeId = usize;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PathStep {
    Field(Arc<str>),
    Each,
}

impl PathStep {
    pub fn field(name: &str) -> Self {
        Self::Field(Arc::from(name))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StepRef<'a> {
    Field(&'a str),
    Each,
}

impl<'a> From<&'a PathStep> for StepRef<'a> {
    fn from(value: &'a PathStep) -> Self {
        match value {
            PathStep::Field(field) => Self::Field(field),
            PathStep::Each => Self::Each,
        }
    }
}

impl From<StepRef<'_>> for PathStep {
    fn from(value: StepRef<'_>) -> Self {
        match value {
            StepRef::Field(field) => Self::field(field),
            StepRef::Each => Self::Each,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum VariantTag {
    Null,
    Bool,
    Int64,
    Float64,
    Number,
    Str,
    Object,
    Array,
}

impl VariantTag {
    /// Type name used by JSONPath consumers. Exact decimal numbers share the
    /// JSON floating-point type label, even when they cannot fit in an f64.
    pub fn json_type(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool => "bool",
            Self::Int64 => "int64",
            Self::Float64 | Self::Number => "float64",
            Self::Str => "str",
            Self::Object => "object",
            Self::Array => "array",
        }
    }

    pub const ALL: [Self; 8] = [
        Self::Null,
        Self::Bool,
        Self::Int64,
        Self::Float64,
        Self::Number,
        Self::Str,
        Self::Object,
        Self::Array,
    ];

    pub(crate) fn decode(byte: u8) -> Result<Self> {
        Self::ALL
            .get(usize::from(byte))
            .copied()
            .ok_or_else(|| corrupt("AMAX variant"))
    }

    pub fn of(value: &JsonValue) -> Self {
        match value {
            JsonValue::Null => Self::Null,
            JsonValue::Bool(_) => Self::Bool,
            JsonValue::Int64(_) => Self::Int64,
            JsonValue::Float64(_) => Self::Float64,
            JsonValue::Number(_) => Self::Number,
            JsonValue::Str(_) => Self::Str,
            JsonValue::Object(_) => Self::Object,
            JsonValue::Array(_) => Self::Array,
        }
    }
}

#[derive(Clone, Debug)]
pub enum SchemaNode {
    Object {
        marker: ColumnId,
        fields: BTreeMap<Arc<str>, NodeId>,
    },
    Array {
        marker: ColumnId,
        item: Option<NodeId>,
    },
    Primitive {
        kind: VariantTag,
        col_id: ColumnId,
    },
    Union {
        variants: BTreeMap<VariantTag, SchemaNode>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ColumnPath {
    pub path: Vec<PathStep>,
    pub kind: VariantTag,
    pub max_def: u8,
    pub max_rep: u8,
}

impl ColumnPath {
    fn new(path: &[StepRef<'_>], kind: VariantTag) -> Self {
        Self {
            path: path.iter().copied().map(PathStep::from).collect(),
            kind,
            max_def: (path.len() + 1) as u8,
            max_rep: path.iter().filter(|p| matches!(p, StepRef::Each)).count() as u8,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Node {
    columns: [Option<ColumnId>; 8],
    fields: BTreeMap<Arc<str>, NodeId>,
    item: Option<NodeId>,
}

#[derive(Clone, Debug)]
pub struct SchemaTree {
    pub(crate) nodes: Vec<Node>,
    pub(crate) columns: Vec<ColumnPath>,
}

impl Default for SchemaTree {
    fn default() -> Self {
        Self {
            nodes: vec![Node::default()],
            columns: Vec::new(),
        }
    }
}

impl SchemaTree {
    pub fn columns(&self) -> &[ColumnPath] {
        &self.columns
    }

    pub(crate) fn heap_bytes_estimate(&self) -> usize {
        let fields = self
            .nodes
            .iter()
            .flat_map(|node| node.fields.keys())
            .map(|name| size_of::<(Arc<str>, NodeId)>() + name.len())
            .sum::<usize>();
        let paths = self
            .columns
            .iter()
            .map(|column| {
                column.path.capacity() * size_of::<PathStep>()
                    + column
                        .path
                        .iter()
                        .map(|step| match step {
                            PathStep::Field(name) => name.len(),
                            PathStep::Each => 0,
                        })
                        .sum::<usize>()
            })
            .sum::<usize>();
        self.nodes.capacity() * size_of::<Node>()
            + self.columns.capacity() * size_of::<ColumnPath>()
            + fields
            + paths
    }
    pub fn node_id(&self, path: &[PathStep]) -> Option<NodeId> {
        path.iter()
            .try_fold(0, |id, step| self.child(id, step.into()))
    }

    pub fn node(&self, id: NodeId) -> Option<SchemaNode> {
        let node = self.nodes.get(id)?;
        let mut variants: BTreeMap<_, _> = VariantTag::ALL
            .into_iter()
            .filter_map(|kind| {
                let col_id = node.columns[kind as usize]?;
                let variant = match kind {
                    VariantTag::Object => SchemaNode::Object {
                        marker: col_id,
                        fields: node.fields.clone(),
                    },
                    VariantTag::Array => SchemaNode::Array {
                        marker: col_id,
                        item: node.item,
                    },
                    _ => SchemaNode::Primitive { kind, col_id },
                };
                Some((kind, variant))
            })
            .collect();
        match variants.len() {
            0 => None,
            1 => variants.pop_first().map(|(_, node)| node),
            _ => Some(SchemaNode::Union { variants }),
        }
    }

    pub fn variants(&self, path: &[PathStep]) -> impl Iterator<Item = (VariantTag, ColumnId)> + '_ {
        let node = self.node_id(path).map(|id| &self.nodes[id]);
        VariantTag::ALL
            .into_iter()
            .filter_map(move |kind| Some((kind, node?.columns[kind as usize]?)))
    }

    pub(crate) fn column(&self, node: NodeId, kind: VariantTag) -> Option<ColumnId> {
        self.nodes[node].columns[kind as usize]
    }

    pub(crate) fn add_column(
        &mut self,
        id: NodeId,
        path: &[StepRef<'_>],
        kind: VariantTag,
    ) -> ColumnId {
        let column = self.columns.len();
        self.columns.push(ColumnPath::new(path, kind));
        self.nodes[id].columns[kind as usize] = Some(column);
        column
    }

    pub(crate) fn child(&self, id: NodeId, step: StepRef<'_>) -> Option<NodeId> {
        match step {
            StepRef::Field(field) => self.nodes[id].fields.get(field).copied(),
            StepRef::Each => self.nodes[id].item,
        }
    }

    pub(crate) fn add_child(&mut self, id: NodeId, step: StepRef<'_>) -> NodeId {
        let child = self.nodes.len();
        self.nodes.push(Node::default());
        match step {
            StepRef::Field(field) => self.nodes[id].fields.insert(Arc::from(field), child),
            StepRef::Each => self.nodes[id].item.replace(child),
        };
        child
    }

    /// Insert in parent-first order. Any missing ancestor is itself spilled.
    pub(crate) fn admit(
        &mut self,
        path: &[StepRef<'_>],
        kind: VariantTag,
        limit: usize,
    ) -> Option<ColumnId> {
        let mut id = 0;
        for step in path {
            let parent = match step {
                StepRef::Field(_) => VariantTag::Object,
                StepRef::Each => VariantTag::Array,
            };
            self.column(id, parent)?;
            id = self
                .child(id, *step)
                .or_else(|| (self.columns.len() < limit).then(|| self.add_child(id, *step)))?;
        }
        self.column(id, kind)
            .or_else(|| (self.columns.len() < limit).then(|| self.add_column(id, path, kind)))
    }
}

#[derive(Clone, Debug)]
pub struct ColumnMapping {
    /// Entries in input column order. A missing destination means typed overflow.
    pub destinations: Vec<Option<ColumnId>>,
}

pub fn merge_schemas(
    inputs: &[&SchemaTree],
    max_dynamic_paths: usize,
) -> (SchemaTree, Vec<ColumnMapping>) {
    let mut output = SchemaTree::default();
    let mappings = inputs
        .iter()
        .map(|input| ColumnMapping {
            destinations: input
                .columns
                .iter()
                .map(|column| {
                    let path: Vec<_> = column.path.iter().map(StepRef::from).collect();
                    output.admit(&path, column.kind, max_dynamic_paths)
                })
                .collect(),
        })
        .collect();
    (output, mappings)
}
