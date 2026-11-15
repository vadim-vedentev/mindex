use crate::types::MemoryId;
use serde::{Deserialize, Serialize};

/// Directed typed relationship asserted immutably between two memory items.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(schemars::JsonSchema))]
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DecisiveKind {
    Resolves = 1,
    Supersedes = 2,
    Retracts = 3,
}

/// Incremental, commutative O(1) accumulator for a memory item's `EffectiveState`.
///
/// Decisive lifecycle edges (`Retracts`, `Supersedes`, `Resolves`) compete by
/// `(created_at_ms, edge_id, kind_precedence)` so the latest assertion wins regardless of
/// insertion order, using `Retracts > Supersedes > Resolves` only as a tie-breaker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EpistemicAccumulator {
    latest_decisive: Option<(u64, MemoryId, DecisiveKind, MemoryId)>,
    corroborations: u32,
    contradictions: u32,
    latest_corroborates: Option<(u64, MemoryId)>,
    latest_contradicts: Option<(u64, MemoryId)>,
}

impl EpistemicAccumulator {
    /// Creates an empty accumulator whose default `effective_state()` is `EffectiveState::Active`.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            latest_decisive: None,
            corroborations: 0,
            contradictions: 0,
            latest_corroborates: None,
            latest_contradicts: None,
        }
    }

    /// Incorporates an incoming `CompactEdge` (outbound edges are ignored).
    pub fn record(&mut self, edge: &CompactEdge) {
        if !edge.outbound {
            self.record_incoming(edge.edge_id, edge.peer, edge.kind, edge.created_at_ms);
        }
    }

    /// Incorporates an incoming edge targeting this memory item (`edge.to == target`).
    pub fn record_incoming(
        &mut self,
        edge_id: MemoryId,
        peer: MemoryId,
        kind: EdgeKind,
        created_at_ms: u64,
    ) {
        match kind {
            EdgeKind::Retracts => {
                self.update_decisive(created_at_ms, edge_id, DecisiveKind::Retracts, peer);
            }
            EdgeKind::Supersedes => {
                self.update_decisive(created_at_ms, edge_id, DecisiveKind::Supersedes, peer);
            }
            EdgeKind::Resolves => {
                self.update_decisive(created_at_ms, edge_id, DecisiveKind::Resolves, peer);
            }
            EdgeKind::Corroborates => {
                self.corroborations = self.corroborations.saturating_add(1);
                let stamp = (created_at_ms, edge_id);
                if self.latest_corroborates.is_none_or(|cur| stamp > cur) {
                    self.latest_corroborates = Some(stamp);
                }
            }
            EdgeKind::Contradicts => {
                self.contradictions = self.contradictions.saturating_add(1);
                let stamp = (created_at_ms, edge_id);
                if self.latest_contradicts.is_none_or(|cur| stamp > cur) {
                    self.latest_contradicts = Some(stamp);
                }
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

    fn update_decisive(
        &mut self,
        created_at_ms: u64,
        edge_id: MemoryId,
        kind: DecisiveKind,
        peer: MemoryId,
    ) {
        let replace = match self.latest_decisive {
            None => true,
            Some((cur_ms, cur_id, cur_kind, _)) => {
                (created_at_ms, edge_id, kind) > (cur_ms, cur_id, cur_kind)
            }
        };
        if replace {
            self.latest_decisive = Some((created_at_ms, edge_id, kind, peer));
        }
    }

    /// Resolves the folded `EffectiveState`.
    #[must_use]
    pub fn effective_state(&self) -> EffectiveState {
        if let Some((_, _, kind, by)) = self.latest_decisive {
            return match kind {
                DecisiveKind::Retracts => EffectiveState::Retracted { by },
                DecisiveKind::Supersedes => EffectiveState::Superseded { by },
                DecisiveKind::Resolves => EffectiveState::Resolved { by },
            };
        }

        match (self.latest_contradicts, self.latest_corroborates) {
            (Some((ca_ms, ca_id)), Some((co_ms, co_id))) => {
                if ca_ms > co_ms || (ca_ms == co_ms && ca_id > co_id) {
                    EffectiveState::Contested {
                        corroborations: self.corroborations,
                        contradictions: self.contradictions,
                    }
                } else {
                    EffectiveState::Verified {
                        corroborations: self.corroborations,
                        contradictions: self.contradictions,
                    }
                }
            }
            (Some(_), None) => EffectiveState::Contested {
                corroborations: self.corroborations,
                contradictions: self.contradictions,
            },
            _ if self.corroborations > 0 => EffectiveState::Verified {
                corroborations: self.corroborations,
                contradictions: self.contradictions,
            },
            _ => EffectiveState::Active,
        }
    }
}

/// Deterministically folds incoming edges targeting a single memory item (`edge.to == target`)
/// into its `EffectiveState` at `as_of_ms` (`None` = present).
#[must_use]
pub fn fold_effective_state(
    incoming_edges: &[CompactEdge],
    as_of_ms: Option<u64>,
) -> EffectiveState {
    let mut acc = EpistemicAccumulator::new();
    for edge in incoming_edges {
        if !edge.outbound && as_of_ms.is_none_or(|cutoff| edge.created_at_ms <= cutoff) {
            acc.record(edge);
        }
    }
    acc.effective_state()
}
