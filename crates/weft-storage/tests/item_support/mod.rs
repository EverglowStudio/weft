pub mod physical;
use weft_storage::{Store, items::*};

/// Opt only the named field into value queries without constraining its JSON shape.
#[allow(dead_code)]
pub fn indexed_property(name: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: format!("index-{name}"),
        kind: ItemContentKind::Metadata,
        types: vec![PROPERTY_SCHEMA_TYPE.into()],
        title: format!("index-{name}"),
        properties: ItemProperties::from([(
            SCHEMA_DEFINITION_PROPERTY.into(),
            serde_json::to_value(ItemPropertyDefinition {
                name: name.into(),
                value_index: true,
                value_type: ItemSchemaValueType::Any,
                cardinality: ItemSchemaCardinality::One,
                ref_types: vec![],
            })
            .unwrap(),
        )]),
        file: None,
    }
}

pub async fn transfer(
    source: &Store,
    target: &Store,
    key: &ItemSpaceKey,
    m: &ItemManifest,
) -> ItemImportResult {
    target.item_receive_manifest(key, m).await.unwrap();
    for part in &m.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let chunk = source
                .item_fragment(key, &m.batch_id, &part.doc_id, offset)
                .await
                .unwrap()
                .unwrap();
            assert!(
                target
                    .item_receive_fragment(key, &chunk)
                    .await
                    .unwrap()
                    .durable
            );
        }
    }
    target.item_receive_manifest(key, m).await.unwrap()
}
pub async fn forward(source: &Store, target: &Store, key: &ItemSpaceKey) {
    let mut after = 0;
    let mut epoch = None;
    loop {
        let page = source
            .item_page(key, epoch.as_deref(), after, 128)
            .await
            .unwrap();
        for batch in &page.entries {
            assert!(
                transfer(source, target, key, &batch.manifest)
                    .await
                    .receipts[0]
                    .durable
            );
        }
        after = page.through;
        epoch = Some(page.state.epoch);
        if !page.has_more {
            break;
        }
    }
    target.item_recover(key, 128).await.unwrap();
}
