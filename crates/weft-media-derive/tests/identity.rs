#![cfg(unix)]
use weft_media_derive::*;
use weft_storage::items::ItemSpaceKey;

fn request() -> DerivationRequest {
    let tool = ToolFingerprint {
        version: "vips-contract".into(),
        executable_blake3: "1".repeat(64),
        version_output_blake3: "2".repeat(64),
    };
    DerivationRequest {
        recipe_version: RECIPE_VERSION,
        source: CasSource {
            hash: "3".repeat(64),
            size: 123,
            version: "immutable-v1".into(),
        },
        operation: Operation::Thumbnail { max_edge: 1024 },
        tools: ToolIdentity::Vips {
            vips: tool.clone(),
            vipsheader: tool,
        },
    }
}

#[test]
fn durable_request_round_trip_is_canonical_and_scope_does_not_alias_publication() {
    let request = request();
    let encoded = request.canonical().unwrap();
    assert_eq!(DerivationRequest::parse(&encoded).unwrap(), request);
    assert!(DerivationRequest::parse(&format!(" {encoded}")).is_err());
    let mut unknown: serde_json::Value = serde_json::from_str(&encoded).unwrap();
    unknown["auto_fallback"] = true.into();
    assert!(DerivationRequest::parse(&unknown.to_string()).is_err());
    let space = ItemSpaceKey {
        app_id: "arbitrary-product".into(),
        workspace_id: "library".into(),
    };
    let first = request
        .submit("node-a".into(), space.clone(), None)
        .unwrap();
    assert_eq!(
        first,
        request
            .submit("node-a".into(), space.clone(), None)
            .unwrap()
    );
    let second = request
        .submit("node-b".into(), space.clone(), None)
        .unwrap();
    assert_ne!(first.key, second.key);
    assert_ne!(first.publication_scope, second.publication_scope);
    assert_eq!(first.source, second.source);
    assert_eq!(first.source, encoded);
    assert_eq!(first.expected_root, None);
    let mut other_space = space.clone();
    other_space.workspace_id = "another-library".into();
    let third = request.submit("node-a".into(), other_space, None).unwrap();
    assert_ne!(first.key, third.key);
    assert_ne!(first.publication_scope, third.publication_scope);
    let mut other_app = space.clone();
    other_app.app_id = "another-product".into();
    let fourth = request.submit("node-a".into(), other_app, None).unwrap();
    assert_ne!(first.key, fourth.key);
    assert_ne!(first.publication_scope, fourth.publication_scope);
    let parent = "00000000-0000-4000-8000-000000000001";
    let placement = request
        .submit("node-a".into(), space.clone(), Some(parent.into()))
        .unwrap();
    assert_ne!(first.key, placement.key);
    assert_eq!(first.publication_scope, placement.publication_scope);
    assert_eq!(first.source, placement.source);
    assert_eq!(placement.parent_item_id.as_deref(), Some(parent));
    let mut other_recipe = request.clone();
    other_recipe.operation = Operation::Thumbnail { max_edge: 512 };
    let different_output = other_recipe.submit("node-a".into(), space, None).unwrap();
    assert_ne!(first.key, different_output.key);
    assert_eq!(first.publication_scope, different_output.publication_scope);
    assert_ne!(first.source, different_output.source);
    assert_eq!(
        DerivationRequest::parse(&first.source)
            .unwrap()
            .operation
            .media_type(),
        "image/png"
    );
}

#[test]
fn content_version_recipe_quality_roi_and_actual_tool_identity_separate_derivations() {
    let original = request();
    let mut variants = Vec::new();
    let mut changed = original.clone();
    changed.source.hash = "4".repeat(64);
    variants.push(changed);
    let mut changed = original.clone();
    changed.source.size += 1;
    variants.push(changed);
    let mut changed = original.clone();
    changed.source.version = "v2".into();
    variants.push(changed);
    let mut changed = original.clone();
    changed.operation = Operation::Thumbnail { max_edge: 512 };
    variants.push(changed);
    let mut changed = original.clone();
    changed.operation = Operation::Tile {
        region: Region {
            x: 1,
            y: 2,
            width: 3,
            height: 4,
        },
        max_edge: 1024,
    };
    variants.push(changed);
    let mut changed = original.clone();
    if let ToolIdentity::Vips { vips, .. } = &mut changed.tools {
        vips.executable_blake3 = "5".repeat(64);
    }
    variants.push(changed);
    let mut changed = original.clone();
    if let ToolIdentity::Vips { vips, .. } = &mut changed.tools {
        vips.version_output_blake3 = "6".repeat(64);
    }
    variants.push(changed);
    let key = original.key().unwrap();
    let distinct: std::collections::HashSet<_> = variants
        .iter()
        .map(|request| request.key().unwrap())
        .collect();
    assert_eq!(distinct.len(), variants.len());
    assert!(!distinct.contains(&key));
}

#[test]
fn invalid_hashes_overflow_and_implicit_quality_are_rejected_before_admission() {
    let mut value = request();
    value.source.hash = "archive-entry:versioned-page".into();
    assert!(value.canonical().is_err());
    value = request();
    value.source.size = MAX_SOURCE_BYTES + 1;
    assert!(value.key().is_err());
    value = request();
    value.recipe_version = 0;
    assert!(value.key().is_err());
    value = request();
    value.operation = Operation::Tile {
        region: Region {
            x: u32::MAX,
            y: 0,
            width: 1,
            height: 1,
        },
        max_edge: 1024,
    };
    assert!(value.key().is_err());
    value = request();
    value.operation = Operation::Thumbnail {
        max_edge: MAX_IMAGE_EDGE + 1,
    };
    assert!(value.key().is_err());
    value = request();
    value.operation = Operation::H264Proxy {
        video_stream: 0,
        audio: None,
        max_edge: 720,
        crf: 23,
        preset: Preset::Medium,
    };
    assert!(
        value.key().is_err(),
        "video cannot use a libvips tool identity"
    );
}
