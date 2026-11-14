use crate::types::MemoryId;
use serde::{Deserialize, Serialize};

/// Directed typed relationship asserted immutably between two memory items.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeKind {
    // Lifecycle / Revision
    Supersedes,
    Retracts,
    Resolves,
    Refines,
    Merges,
    SplitsFrom,
    // Epistemic / Evidential
    Corroborates,
    Contradicts,
    Scopes,
    // Associative / Causal
    DependsOn,
    CausedBy,
    LeadsTo,
    RelatesTo,
}

impl EdgeKind {
    #[must_use]
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::Supersedes => 1,
            Self::Retracts => 2,
            Self::Resolves => 3,
            Self::Refines => 4,
            Self::Merges => 5,
            Self::SplitsFrom => 6,
            Self::Corroborates => 7,
            Self::Contradicts => 8,
            Self::Scopes => 9,
            Self::DependsOn => 10,
            Self::CausedBy => 11,
            Self::LeadsTo => 12,
            Self::RelatesTo => 13,
        }
    }

    #[must_use]
    pub const fn from_byte(b: u8) -> Option<Self> {
        match b {
            1 => Some(Self::Supersedes),
            2 => Some(Self::Retracts),
            3 => Some(Self::Resolves),
            4 => Some(Self::Refines),
            5 => Some(Self::Merges),
            6 => Some(Self::SplitsFrom),
            7 => Some(Self::Corroborates),
            8 => Some(Self::Contradicts),
            9 => Some(Self::Scopes),
            10 => Some(Self::DependsOn),
            11 => Some(Self::CausedBy),
            12 => Some(Self::LeadsTo),
            13 => Some(Self::RelatesTo),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Supersedes => "supersedes",
            Self::Retracts => "retracts",
            Self::Resolves => "resolves",
            Self::Refines => "refines",
            Self::Merges => "merges",
            Self::SplitsFrom => "splits_from",
            Self::Corroborates => "corroborates",
            Self::Contradicts => "contradicts",
            Self::Scopes => "scopes",
            Self::DependsOn => "depends_on",
            Self::CausedBy => "caused_by",
            Self::LeadsTo => "leads_to",
            Self::RelatesTo => "relates_to",
        }
    }

    /// Spreading-activation edge transmission weight from `04-query-associative-ranking.md`.
    #[must_use]
    pub const fn activation_weight(self) -> f32 {
        match self {
            Self::Refines | Self::Supersedes | Self::Merges => 0.95,
            Self::Corroborates | Self::Scopes | Self::Resolves => 0.80,
            Self::CausedBy | Self::LeadsTo | Self::DependsOn | Self::SplitsFrom => 0.75,
            Self::Contradicts => 0.70,
            Self::RelatesTo => 0.55,
            Self::Retracts => 0.25,
        }
    }
}

/// Immutable timestamped graph assertion between `from` and `to`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeAssertion {
    pub id: MemoryId,
    pub from: MemoryId,
    pub to: MemoryId,
    pub kind: EdgeKind,
    pub created_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rationale: Option<String>,
}

/// Compact in-memory adjacency record for fast spreading-activation traversal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactEdge {
    pub edge_id: MemoryId,
    pub peer: MemoryId,
    pub kind: EdgeKind,
    pub created_at_ms: u64,
    pub outbound: bool,
}

/// Deterministic effective status derived by folding incoming edges targeting a memory item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum EffectiveState {
    #[default]
    Active,
    Verified {
        corroborations: u32,
        contradictions: u32,
    },
    Contested {
        corroborations: u32,
        contradictions: u32,
    },
    Superseded {
        by: MemoryId,
    },
    Retracted {
        by: MemoryId,
    },
    Resolved {
        by: MemoryId,
    },
}

impl EffectiveState {
    /// Returns `true` when the memory is still live (`Active`, `Verified`, or `Contested`).
    #[must_use]
    pub const fn is_live(&self) -> bool {
        matches!(
            self,
            Self::Active | Self::Verified { .. } | Self::Contested { .. }
        )
    }

    #[must_use]
    pub const fn superseded_by(&self) -> Option<MemoryId> {
        match self {
            Self::Superseded { by } => Some(*by),
            _ => None,
        }
    }

    #[must_use]
    pub const fn is_contested(&self) -> bool {
        matches!(self, Self::Contested { .. })
    }

    /// Epistemic ranking contribution (`[0.0, 1.0]`).
    #[must_use]
    pub fn trust_score(&self, user_demanded: bool) -> f32 {
        let base = match self {
            Self::Active => 0.50,
            Self::Verified { corroborations, .. } => {
                0.55 + 0.15 * ((*corroborations).min(3) as f32)
            }
            Self::Contested { .. } => 0.25,
            Self::Superseded { .. } | Self::Resolved { .. } => 0.20,
            Self::Retracted { .. } => 0.0,
        };
        let bonus = if user_demanded && self.is_live() {
            0.10
        } else {
            0.0
        };
        (base + bonus).clamp(0.0, 1.0)
    }
}

/// Deterministically folds incoming edges targeting a single memory item (`edge.to == target`)
/// into its `EffectiveState` at `as_of_ms` (`None` = present).
#[must_use]
pub fn fold_effective_state(
    incoming_edges: &[CompactEdge],
    as_of_ms: Option<u64>,
) -> EffectiveState {
    let mut sorted: Vec<&CompactEdge> = incoming_edges
        .iter()
        .filter(|e| !e.outbound && as_of_ms.is_none_or(|cutoff| e.created_at_ms <= cutoff))
        .collect();
    sorted.sort_by_key(|e| (e.created_at_ms, e.edge_id));

    let mut latest_retract: Option<(u64, MemoryId)> = None;
    let mut latest_supersede: Option<(u64, MemoryId)> = None;
    let mut latest_resolve: Option<(u64, MemoryId)> = None;

    let mut corroborations: u32 = 0;
    let mut contradictions: u32 = 0;
    let mut latest_corroborates: Option<(u64, MemoryId)> = None;
    let mut latest_contradicts: Option<(u64, MemoryId)> = None;

    for edge in sorted {
        let stamp = (edge.created_at_ms, edge.edge_id);
        match edge.kind {
            EdgeKind::Retracts => latest_retract = Some((stamp.0, edge.peer)),
            EdgeKind::Supersedes => latest_supersede = Some((stamp.0, edge.peer)),
            EdgeKind::Resolves => latest_resolve = Some((stamp.0, edge.peer)),
            EdgeKind::Corroborates => {
                corroborations = corroborations.saturating_add(1);
                latest_corroborates = Some(stamp);
            }
            EdgeKind::Contradicts => {
                contradictions = contradictions.saturating_add(1);
                latest_contradicts = Some(stamp);
            }
            EdgeKind::Refines
            | EdgeKind::Merges
            | EdgeKind::SplitsFrom
            | EdgeKind::Scopes
            | EdgeKind::DependsOn
            | EdgeKind::CausedBy
            | EdgeKind::LeadsTo
            | EdgeKind::RelatesTo => {}
        }
    }

    if let Some((_, by)) = latest_retract {
        return EffectiveState::Retracted { by };
    }
    if let Some((_, by)) = latest_supersede {
        return EffectiveState::Superseded { by };
    }
    if let Some((_, by)) = latest_resolve {
        return EffectiveState::Resolved { by };
    }

    match (latest_contradicts, latest_corroborates) {
        (Some(contra), Some(corrob)) if contra > corrob => EffectiveState::Contested {
            corroborations,
            contradictions,
        },
        (Some(_), None) => EffectiveState::Contested {
            corroborations,
            contradictions,
        },
        _ if corroborations > 0 => EffectiveState::Verified {
            corroborations,
            contradictions,
        },
        _ => EffectiveState::Active,
    }
}
