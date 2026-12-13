use mindex_core::{
    CaptureMode, CaptureSource, CompactEdge, CoreError, EdgeAssertion, EdgeKind, EffectiveState,
    EpistemicAccumulator, GitObjKind, MAX_AGENT_BYTES, MAX_BODY_BYTES, MAX_RATIONALE_BYTES,
    MAX_REFERENCES, MAX_SESSION_ID_BYTES, MAX_SUMMARY_BYTES, MAX_TAGS, MemoryDraft, MemoryId,
    MemoryItem, MemoryKind, Namespace, RefTarget, RelationDraft, build_edge_assertion,
    compute_content_hash, compute_simhash, compute_simhash_parts, estimate_tokens,
    fold_effective_state, hamming_distance, scan_secrets, scrub_edge, scrub_item,
    tokenize_code_ident, validate_and_build, validate_edge_record, validate_item_record,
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
            "commit:abcdef1234567890@vadim/mindex".to_owned()
        )
    );
    let g_unqualified = RefTarget::GitObject {
        repo: None,
        kind: GitObjKind::Commit,
        oid: "ABCDEF1234567890".to_owned(),
        path: None,
    }
    .normalize()?;
    assert_eq!(
        g_unqualified.canonical_index_key(),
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

#[test]
fn memory_id_is_strictly_monotonic_within_same_millisecond() {
    let mut prev = MemoryId::new();
    for _ in 0..256 {
        let next = MemoryId::new();
        assert!(next > prev, "expected {next} > {prev}");
        prev = next;
    }
}

#[test]
fn all_secret_rules_and_tag_ref_scanners_reject_credentials() {
    let samples = [
        ("pem_private_key", "-----BEGIN RSA PRIVATE KEY-----\nabc"),
        ("sk_api_key", "sk-proj-abcdefghijklmnopqrstuvwxyz1234"),
        ("stripe_key", "sk_live_abcdefghijklmnop123456"),
        ("github_pat", "ghp_abcdefghijklmnopqrstuvwxyz1234"),
        ("github_fine_pat", "github_pat_abcdefghijklmnopqrstuvwxyz"),
        ("gitlab_pat", "glpat-abcdefghijklmnopqrstuvwx"),
        ("aws_access_key", "AKIAIOSFODNN7EXAMPLE"),
        ("slack_token", "xoxb-1234567890-abcdefg"),
        (
            "bearer_jwt",
            "Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.abcdefghijk",
        ),
    ];

    for (expected_rule, secret) in samples {
        let res = scan_secrets(secret);
        assert!(
            matches!(res, Err(CoreError::SecretDetected { rule }) if rule == expected_rule),
            "expected {expected_rule}, got {res:?}"
        );
    }

    // Tag with embedded AWS key must be rejected before lowercasing hides it.
    let err_tag = validate_and_build(MemoryDraft {
        summary: Some("clean summary".into()),
        body: Some("clean body".into()),
        namespace: "sec".into(),
        kind: MemoryKind::Fact,
        tags: vec!["AKIAIOSFODNN7EXAMPLE".into()],
        references: vec![],
        source: CaptureSource::default(),
        relations: vec![],
    });
    assert!(matches!(
        err_tag,
        Err(CoreError::SecretDetected {
            rule: "aws_access_key"
        })
    ));

    // Reference URI / FileSpan with secret must be rejected.
    let err_ref = validate_and_build(MemoryDraft {
        summary: Some("clean summary".into()),
        body: Some("clean body".into()),
        namespace: "sec".into(),
        kind: MemoryKind::Fact,
        tags: vec![],
        references: vec![RefTarget::Uri {
            scheme: "https".into(),
            value: "token=glpat-abcdefghijklmnopqrstuvwx@example.com".into(),
        }],
        source: CaptureSource::default(),
        relations: vec![],
    });
    assert!(matches!(
        err_ref,
        Err(CoreError::SecretDetected { rule: "gitlab_pat" })
    ));
}

#[test]
fn decisive_lifecycle_edges_use_latest_timestamp_and_accumulator_is_commutative() {
    let p_retract = MemoryId::min_for_timestamp_ms(100);
    let p_supersede = MemoryId::min_for_timestamp_ms(200);
    let p_resolve = MemoryId::min_for_timestamp_ms(300);

    let retracted_older = CompactEdge {
        edge_id: MemoryId::min_for_timestamp_ms(100),
        peer: p_retract,
        kind: EdgeKind::Retracts,
        created_at_ms: 100,
        outbound: false,
    };
    let superseded_newer = CompactEdge {
        edge_id: MemoryId::min_for_timestamp_ms(200),
        peer: p_supersede,
        kind: EdgeKind::Supersedes,
        created_at_ms: 200,
        outbound: false,
    };
    let resolved_newest = CompactEdge {
        edge_id: MemoryId::min_for_timestamp_ms(300),
        peer: p_resolve,
        kind: EdgeKind::Resolves,
        created_at_ms: 300,
        outbound: false,
    };

    assert_eq!(
        fold_effective_state(&[retracted_older, superseded_newer], None),
        EffectiveState::Superseded { by: p_supersede }
    );
    assert_eq!(
        fold_effective_state(&[resolved_newest, retracted_older, superseded_newer], None),
        EffectiveState::Resolved { by: p_resolve }
    );

    // Commutative EpistemicAccumulator check (reverse insertion order gives same state).
    let mut acc_fwd = EpistemicAccumulator::new();
    acc_fwd.record(&retracted_older);
    acc_fwd.record(&superseded_newer);
    acc_fwd.record(&resolved_newest);

    let mut acc_rev = EpistemicAccumulator::new();
    acc_rev.record(&resolved_newest);
    acc_rev.record(&superseded_newer);
    acc_rev.record(&retracted_older);

    assert_eq!(acc_fwd.effective_state(), acc_rev.effective_state());

    // Equal timestamp & edge_id tie-breaker: Retracts > Supersedes > Resolves.
    let same_id = MemoryId::min_for_timestamp_ms(500);
    let e_res = CompactEdge {
        edge_id: same_id,
        peer: p_resolve,
        kind: EdgeKind::Resolves,
        created_at_ms: 500,
        outbound: false,
    };
    let e_ret = CompactEdge {
        edge_id: same_id,
        peer: p_retract,
        kind: EdgeKind::Retracts,
        created_at_ms: 500,
        outbound: false,
    };
    assert_eq!(
        fold_effective_state(&[e_res, e_ret], None),
        EffectiveState::Retracted { by: p_retract }
    );
}

#[test]
fn validation_bounds_tokenizer_hashes_and_scrub_helpers() -> Result<(), Box<dyn Error>> {
    let empty = validate_and_build(MemoryDraft {
        summary: Some("   ".into()),
        body: None,
        namespace: "ns".into(),
        kind: MemoryKind::Fact,
        tags: vec![],
        references: vec![],
        source: CaptureSource::default(),
        relations: vec![],
    });
    assert!(matches!(empty, Err(CoreError::EmptyContent)));

    let many_tags: Vec<String> = (0..=MAX_TAGS).map(|i| format!("t{i}")).collect();
    let tag_err = validate_and_build(MemoryDraft {
        summary: Some("ok".into()),
        body: None,
        namespace: "ns".into(),
        kind: MemoryKind::Fact,
        tags: many_tags,
        references: vec![],
        source: CaptureSource::default(),
        relations: vec![],
    });
    assert!(matches!(tag_err, Err(CoreError::TooManyTags { .. })));

    let many_refs: Vec<RefTarget> = (0..=MAX_REFERENCES)
        .map(|i| RefTarget::FileSpan {
            path: format!("src/f{i}.rs"),
            line_start: None,
            line_end: None,
        })
        .collect();
    let ref_err = validate_and_build(MemoryDraft {
        summary: Some("ok".into()),
        body: None,
        namespace: "ns".into(),
        kind: MemoryKind::Fact,
        tags: vec![],
        references: many_refs,
        source: CaptureSource::default(),
        relations: vec![],
    });
    assert!(matches!(ref_err, Err(CoreError::TooManyReferences { .. })));

    // Record validation catches corrupt namespaces and leaked secrets on persisted items.
    let (mut item, _) = validate_and_build(MemoryDraft {
        summary: Some("valid summary".into()),
        body: Some("valid body".into()),
        namespace: "repo/test".into(),
        kind: MemoryKind::Decision,
        tags: vec!["tag1".into()],
        references: vec![],
        source: CaptureSource::default(),
        relations: vec![],
    })?;
    validate_item_record(&item)?;

    item.body = "leaked AKIAIOSFODNN7EXAMPLE in body".into();
    assert!(matches!(
        validate_item_record(&item),
        Err(CoreError::SecretDetected {
            rule: "aws_access_key"
        })
    ));
    let scrub_hits = scrub_item(&item);
    assert_eq!(scrub_hits, vec!["aws_access_key"]);

    // Self-referential edges rejected by validate_edge_record; rationale secrets scrubbed.
    let self_edge = EdgeAssertion {
        id: MemoryId::new(),
        from: item.id,
        to: item.id,
        kind: EdgeKind::RelatesTo,
        created_at_ms: 1,
        session_id: None,
        rationale: None,
    };
    assert!(matches!(
        validate_edge_record(&self_edge),
        Err(CoreError::SelfRelation(_))
    ));

    let secret_edge = EdgeAssertion {
        id: MemoryId::new(),
        from: item.id,
        to: MemoryId::new(),
        kind: EdgeKind::RelatesTo,
        created_at_ms: 1,
        session_id: None,
        rationale: Some("token xoxb-1234567890-abcdef".into()),
    };
    assert_eq!(scrub_edge(&secret_edge), vec!["slack_token"]);

    // Length-prefixed content_hash separates summary/body boundaries cleanly.
    let ns = Namespace::parse("repo")?;
    let h_a = compute_content_hash(&ns, MemoryKind::Fact, "a|b", "c");
    let h_b = compute_content_hash(&ns, MemoryKind::Fact, "a", "b|c");
    assert_ne!(h_a, h_b);

    // compute_simhash_parts matches combined string simhash without allocation.
    assert_eq!(
        compute_simhash_parts(&["hello world", "fooBar"]),
        compute_simhash("hello world fooBar")
    );

    // Code identifier tokenizer splits snake_case and camelCase compounds.
    let toks = tokenize_code_ident("HotDeltaBuffer_seek2Key");
    assert!(toks.contains(&"hotdeltabuffer_seek2key".to_owned()));
    assert!(toks.contains(&"hot".to_owned()));
    assert!(toks.contains(&"delta".to_owned()));
    assert!(toks.contains(&"buffer".to_owned()));
    assert!(toks.contains(&"seek2".to_owned()));
    assert!(toks.contains(&"key".to_owned()));

    // Untainted MemoryItem construct check.
    let _clean = MemoryItem {
        id: MemoryId::new(),
        created_at_ms: 0,
        namespace: ns,
        kind: MemoryKind::Observation,
        summary: "ok".into(),
        body: String::new(),
        tags: vec![],
        references: vec![],
        source: CaptureSource::default(),
        content_hash: 0,
        simhash: 0,
    };

    Ok(())
}

#[test]
fn metadata_secrets_bounds_nul_bytes_and_utf8_summary_clip() -> Result<(), Box<dyn Error>> {
    // Secret inside source.session_id must be rejected before auto-injecting RefTarget::Session.
    let sid_secret = validate_and_build(MemoryDraft {
        summary: Some("clean summary".into()),
        body: None,
        namespace: "sec".into(),
        kind: MemoryKind::Fact,
        tags: vec![],
        references: vec![],
        source: CaptureSource {
            agent: Some("agent".into()),
            session_id: Some("ghp_abcdefghijklmnopqrstuvwxyz1234".into()),
            mode: CaptureMode::Auto,
        },
        relations: vec![],
    });
    std::assert_matches!(
        sid_secret,
        Err(CoreError::SecretDetected { rule: "github_pat" })
    );

    // Secret inside source.agent must be rejected.
    let agent_secret = validate_and_build(MemoryDraft {
        summary: Some("clean summary".into()),
        body: None,
        namespace: "sec".into(),
        kind: MemoryKind::Fact,
        tags: vec![],
        references: vec![],
        source: CaptureSource {
            agent: Some("AKIAIOSFODNN7EXAMPLE".into()),
            session_id: None,
            mode: CaptureMode::Auto,
        },
        relations: vec![],
    });
    std::assert_matches!(
        agent_secret,
        Err(CoreError::SecretDetected {
            rule: "aws_access_key"
        })
    );

    // Oversized metadata and edge rationale must be rejected.
    let long_sid = validate_and_build(MemoryDraft {
        summary: Some("ok".into()),
        body: None,
        namespace: "sec".into(),
        kind: MemoryKind::Fact,
        tags: vec![],
        references: vec![],
        source: CaptureSource {
            agent: None,
            session_id: Some("s".repeat(MAX_SESSION_ID_BYTES + 1)),
            mode: CaptureMode::Explicit,
        },
        relations: vec![],
    });
    std::assert_matches!(
        long_sid,
        Err(CoreError::MetadataTooLong {
            field: "session_id",
            ..
        })
    );

    let long_agent = validate_and_build(MemoryDraft {
        summary: Some("ok".into()),
        body: None,
        namespace: "sec".into(),
        kind: MemoryKind::Fact,
        tags: vec![],
        references: vec![],
        source: CaptureSource {
            agent: Some("a".repeat(MAX_AGENT_BYTES + 1)),
            session_id: None,
            mode: CaptureMode::Explicit,
        },
        relations: vec![],
    });
    std::assert_matches!(
        long_agent,
        Err(CoreError::MetadataTooLong { field: "agent", .. })
    );

    let from = MemoryId::new();
    let to = MemoryId::new();
    std::assert_matches!(
        build_edge_assertion(
            from,
            to,
            EdgeKind::RelatesTo,
            None,
            Some("r".repeat(MAX_RATIONALE_BYTES + 1)),
        ),
        Err(CoreError::RationaleTooLong { .. })
    );
    std::assert_matches!(
        build_edge_assertion(
            from,
            to,
            EdgeKind::RelatesTo,
            Some("glpat-abcdefghijklmnopqrstuvwx".into()),
            None,
        ),
        Err(CoreError::SecretDetected { rule: "gitlab_pat" })
    );

    // NUL bytes in RefTarget fields must be rejected before 0x05 key encoding.
    let nul_refs = [
        RefTarget::FileSpan {
            path: "src/a\0b.rs".into(),
            line_start: None,
            line_end: None,
        },
        RefTarget::Uri {
            scheme: "https".into(),
            value: "example.com/\0bad".into(),
        },
        RefTarget::Session {
            agent: None,
            session_id: "sess\0bad".into(),
            step: None,
        },
        RefTarget::GitObject {
            repo: None,
            kind: GitObjKind::Commit,
            oid: "abc\0def".into(),
            path: None,
        },
    ];
    for r in nul_refs {
        std::assert_matches!(r.normalize(), Err(CoreError::InvalidReference(_)));
    }

    // Multi-byte UTF-8 body derives a valid UTF-8 summary <= MAX_SUMMARY_BYTES without panicking.
    let emoji_body = "🦀".repeat(100);
    let (clipped, _) = validate_and_build(MemoryDraft {
        summary: None,
        body: Some(emoji_body),
        namespace: "utf8".into(),
        kind: MemoryKind::Fact,
        tags: vec![],
        references: vec![],
        source: CaptureSource::default(),
        relations: vec![],
    })?;
    assert!(clipped.summary.len() <= MAX_SUMMARY_BYTES);
    assert!(clipped.summary.ends_with("..."));

    Ok(())
}

#[test]
fn namespace_ancestors_canonical_roots_scope_filter_and_scope_rule_validation()
-> Result<(), Box<dyn Error>> {
    use mindex_core::{
        ScopeFilter, ScopeLayer, ScopeRuleAction, build_scope_rule,
        compute_scope_free_content_hash, scrub_scope_rule,
    };

    let leaf = Namespace::parse("repo/mindex/storage")?;
    assert_eq!(leaf.root_segment(), "repo");
    assert_eq!(leaf.depth(), 3);
    assert!(leaf.is_canonical_root());
    assert_eq!(
        leaf.ancestors(),
        vec![Namespace::parse("repo/mindex")?, Namespace::parse("repo")?]
    );
    assert!(Namespace::parse("repo")?.ancestors().is_empty());

    let non_canon = Namespace::parse("project/legacy")?;
    assert!(!non_canon.is_canonical_root());

    let parent = Namespace::parse("repo/mindex")?;
    let sibling = Namespace::parse("repo/other")?;
    assert!(parent.matches_lineage(&leaf, false, true));
    assert!(!parent.matches_lineage(&leaf, true, false));
    assert!(leaf.matches_lineage(&parent, true, false));
    assert!(!sibling.matches_lineage(&leaf, true, true));

    let scope = ScopeFilter {
        layers: vec![
            ScopeLayer {
                namespace: leaf.clone(),
                include_children: true,
                include_ancestors: true,
                weight: 1.0,
            },
            ScopeLayer {
                namespace: Namespace::parse("user/preferences")?,
                include_children: true,
                include_ancestors: false,
                weight: 0.85,
            },
        ],
    };
    assert!(scope.matches(&leaf));
    assert!(scope.matches(&parent));
    assert!(scope.matches(&Namespace::parse("user/preferences")?));
    assert!(!scope.matches(&sibling));
    assert!((scope.specificity_weight(&leaf) - 1.0).abs() < 1e-6);
    assert!((scope.specificity_weight(&parent) - 0.85).abs() < 1e-6);
    assert!((scope.specificity_weight(&Namespace::parse("repo")?) - 0.7225).abs() < 1e-4);
    assert_eq!(scope.specificity_weight(&sibling), 0.0);

    // Scope-free content hash matches across namespaces while exact content hash differs.
    let h_ns_a = compute_content_hash(&leaf, MemoryKind::Fact, "Same fact", "Body");
    let h_ns_b = compute_content_hash(&parent, MemoryKind::Fact, "Same fact", "Body");
    assert_ne!(h_ns_a, h_ns_b);
    let sf_a = compute_scope_free_content_hash(MemoryKind::Fact, "Same   FACT", "body");
    let sf_b = compute_scope_free_content_hash(MemoryKind::Fact, "same fact", "BODY");
    assert_eq!(sf_a, sf_b);

    // ScopeRule validation rejects self-inheritance and secrets.
    let self_rule = build_scope_rule(
        parent.clone(),
        parent.clone(),
        ScopeRuleAction::Inherit,
        None,
        None,
    );
    assert!(matches!(self_rule, Err(CoreError::InvalidScopeRule(_))));

    let secret_rule = build_scope_rule(
        parent.clone(),
        Namespace::parse("user/preferences")?,
        ScopeRuleAction::Inherit,
        None,
        Some("ghp_1234567890abcdefghijklmnopqrstuv1234".to_owned()),
    );
    assert!(matches!(secret_rule, Err(CoreError::SecretDetected { .. })));

    let valid_rule = build_scope_rule(
        parent,
        Namespace::parse("user/preferences")?,
        ScopeRuleAction::Inherit,
        Some("sess-1".to_owned()),
        Some("Inherit global user preferences".to_owned()),
    )?;
    assert!(scrub_scope_rule(&valid_rule).is_empty());
    Ok(())
}
