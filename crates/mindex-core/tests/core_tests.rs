use mindex_core::{
    CaptureMode, CaptureSource, CompactEdge, CoreError, EdgeKind, EffectiveState, GitObjKind,
    MAX_BODY_BYTES, MAX_SUMMARY_BYTES, MemoryDraft, MemoryId, MemoryKind, Namespace, RefTarget,
    RelationDraft, compute_simhash, estimate_tokens, fold_effective_state, hamming_distance,
    validate_and_build,
};
use std::error::Error;
use std::str::FromStr;

#[test]
fn memory_id_roundtrip_and_ordering() -> Result<(), Box<dyn Error>> {
    let a = MemoryId::min_for_timestamp_ms(1_700_000_000_000);
    let b = MemoryId::min_for_timestamp_ms(1_700_000_000_001);
    assert!(a < b);
    assert!(a.to_string() < b.to_string());
    assert_eq!(a.to_string().len(), 26);

    let parsed = MemoryId::from_str(&a.to_string())?;
    assert_eq!(parsed, a);

    let json = serde_json::to_string(&a)?;
    let from_json: MemoryId = serde_json::from_str(&json)?;
    assert_eq!(from_json, a);

    let bin = postcard::to_stdvec(&a)?;
    assert_eq!(bin.len(), 16);
    let from_bin: MemoryId = postcard::from_bytes(&bin)?;
    assert_eq!(from_bin, a);
    Ok(())
}

#[test]
fn namespace_prefix_hierarchy() -> Result<(), Box<dyn Error>> {
    let root = Namespace::parse("Repo/Mindex/")?;
    assert_eq!(root.as_str(), "repo/mindex");

    let child = Namespace::parse("repo/mindex/storage")?;
    let sibling = Namespace::parse("repo/mindex2")?;

    assert!(child.matches_prefix(&root));
    assert!(root.matches_prefix(&root));
    assert!(!sibling.matches_prefix(&root));

    assert_eq!(Namespace::parse("   ")?.as_str(), "default");
    assert!(matches!(
        Namespace::parse("bad//ns"),
        Err(CoreError::InvalidNamespace(_))
    ));
    assert!(matches!(
        Namespace::parse("bad space"),
        Err(CoreError::InvalidNamespace(_))
    ));
    Ok(())
}

#[test]
fn ref_target_normalization_and_keys() -> Result<(), Box<dyn Error>> {
    let f = RefTarget::FileSpan {
        path: "./crates/../crates/mindex-core/src/lib.rs".to_owned(),
        line_start: Some(10),
        line_end: Some(25),
    }
    .normalize()?;
    assert_eq!(
        f.canonical_index_key(),
        (
            RefTarget::KIND_FILE_SPAN,
            "crates/mindex-core/src/lib.rs".to_owned()
        )
    );

    let g = RefTarget::GitObject {
        repo: Some(" Vadim/Mindex ".to_owned()),
        kind: GitObjKind::Commit,
        oid: "ABCDEF1234567890".to_owned(),
        path: None,
    }
    .normalize()?;
    assert_eq!(
        g.canonical_index_key(),
        (
            RefTarget::KIND_GIT_OBJECT,
            "commit:abcdef1234567890".to_owned()
        )
    );
    Ok(())
}

#[test]
fn validation_bounds_and_secret_detection() -> Result<(), Box<dyn Error>> {
    let (item, edges) = validate_and_build(MemoryDraft {
        summary: None,
        body: Some("SurrealKV uses a lock-free commit ring.\nSecond detail line.".to_owned()),
        namespace: "repo/mindex".to_owned(),
        kind: MemoryKind::Fact,
        tags: vec!["Rust".to_owned(), "Storage".to_owned(), "rust".to_owned()],
        references: vec![],
        source: CaptureSource {
            agent: Some("Antigravity".to_owned()),
            session_id: Some("sess-42".to_owned()),
            mode: CaptureMode::Auto,
        },
        relations: vec![RelationDraft {
            target_id: MemoryId::min_for_timestamp_ms(1_700_000_000_000),
            kind: EdgeKind::Corroborates,
            rationale: Some("verified by unit suite".to_owned()),
        }],
    })?;

    assert_eq!(item.summary, "SurrealKV uses a lock-free commit ring.");
    assert_eq!(item.tags, vec!["rust", "storage"]);
    assert_eq!(edges.len(), 1);
    assert!(item.references.iter().any(|r| matches!(
        r,
        RefTarget::Session { session_id, .. } if session_id == "sess-42"
    )));
    assert!(estimate_tokens(item.summary.len()) > 0);

    let too_long_summary = "a".repeat(MAX_SUMMARY_BYTES + 1);
    assert!(matches!(
        validate_and_build(MemoryDraft {
            summary: Some(too_long_summary),
            body: None,
            namespace: "default".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec![],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![],
        }),
        Err(CoreError::SummaryTooLong { .. })
    ));

    let too_long_body = "b".repeat(MAX_BODY_BYTES + 1);
    assert!(matches!(
        validate_and_build(MemoryDraft {
            summary: Some("ok".to_owned()),
            body: Some(too_long_body),
            namespace: "default".to_owned(),
            kind: MemoryKind::Observation,
            tags: vec![],
            references: vec![],
            source: CaptureSource::default(),
            relations: vec![],
        }),
        Err(CoreError::BodyTooLong { .. })
    ));

    let secret_draft = MemoryDraft {
        summary: Some("config key".to_owned()),
        body: Some("use ghp_1234567890abcdefghij123456 for clone".to_owned()),
        namespace: "default".to_owned(),
        kind: MemoryKind::Pitfall,
        tags: vec![],
        references: vec![],
        source: CaptureSource::default(),
        relations: vec![],
    };
    assert!(matches!(
        validate_and_build(secret_draft),
        Err(CoreError::SecretDetected { .. })
    ));
    Ok(())
}

#[test]
fn epistemic_fold_and_time_travel() {
    let p1 = MemoryId::min_for_timestamp_ms(100);
    let p2 = MemoryId::min_for_timestamp_ms(200);
    let p3 = MemoryId::min_for_timestamp_ms(300);
    let p4 = MemoryId::min_for_timestamp_ms(400);

    let e1 = CompactEdge {
        edge_id: MemoryId::min_for_timestamp_ms(100),
        peer: p1,
        kind: EdgeKind::Corroborates,
        created_at_ms: 100,
        outbound: false,
    };
    let e2 = CompactEdge {
        edge_id: MemoryId::min_for_timestamp_ms(200),
        peer: p2,
        kind: EdgeKind::Contradicts,
        created_at_ms: 200,
        outbound: false,
    };
    let e3 = CompactEdge {
        edge_id: MemoryId::min_for_timestamp_ms(300),
        peer: p3,
        kind: EdgeKind::Corroborates,
        created_at_ms: 300,
        outbound: false,
    };
    let e4 = CompactEdge {
        edge_id: MemoryId::min_for_timestamp_ms(400),
        peer: p4,
        kind: EdgeKind::Supersedes,
        created_at_ms: 400,
        outbound: false,
    };

    assert_eq!(fold_effective_state(&[], None), EffectiveState::Active);
    assert_eq!(
        fold_effective_state(&[e1, e2, e3, e4], Some(150)),
        EffectiveState::Verified {
            corroborations: 1,
            contradictions: 0
        }
    );
    assert_eq!(
        fold_effective_state(&[e1, e2, e3, e4], Some(250)),
        EffectiveState::Contested {
            corroborations: 1,
            contradictions: 1
        }
    );
    assert_eq!(
        fold_effective_state(&[e1, e2, e3, e4], Some(350)),
        EffectiveState::Verified {
            corroborations: 2,
            contradictions: 1
        }
    );
    assert_eq!(
        fold_effective_state(&[e1, e2, e3, e4], None),
        EffectiveState::Superseded { by: p4 }
    );
}

#[test]
fn simhash_near_duplicate_detection() {
    let h1 = compute_simhash("SurrealKV uses lock free commit ring and MVCC snapshots");
    let h2 = compute_simhash("SurrealKV uses lock free commit ring with MVCC snapshots");
    let h3 = compute_simhash("Configure nginx reverse proxy TLS certificates for production");

    assert!(hamming_distance(h1, h2) <= 10);
    assert!(hamming_distance(h1, h3) > hamming_distance(h1, h2));
}
