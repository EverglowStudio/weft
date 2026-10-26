#![allow(dead_code)]
use weft_core::{client::Client, items::*};

pub fn space(workspace: &str) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "platform".into(),
        workspace_id: workspace.into(),
    }
}
pub fn create(temp: &str, title: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind: ItemContentKind::Text,
        types: vec!["weft:document".into()],
        title: title.into(),
        properties: Default::default(),
        file: None,
    }
}
pub async fn create_document(client: &Client, space: &ItemSpaceKey, command: &str) -> ItemBodyKey {
    let created = client
        .item_apply(ApplyItems {
            space: space.clone(),
            command_id: command.into(),
            expected_version: None,
            mutations: vec![create("document", command)],
        })
        .await
        .unwrap();
    ItemBodyKey {
        space: space.clone(),
        item_id: created.created_items["document"].clone(),
    }
}
pub fn edit(
    key: &ItemBodyKey,
    command: &str,
    version: Option<ItemVersion>,
    text: &str,
) -> EditItemBody {
    EditItemBody {
        key: key.clone(),
        command_id: command.into(),
        expected_version: version,
        text: text.into(),
    }
}
pub fn imports(key: &ItemBodyKey, batches: &[ItemBodyBatch]) -> ImportItemBody {
    ImportItemBody {
        key: key.clone(),
        entries: batches
            .iter()
            .map(|batch| ItemBodyImport {
                key: batch.key.clone(),
                schema_version: batch.schema_version,
                batch_id: batch.batch_id.clone(),
                bytes: batch.bytes.clone(),
            })
            .collect(),
    }
}
pub async fn bodies(client: &Client, key: &ItemBodyKey) -> ItemBodyRawPage {
    client
        .item_body_page(PageItemBody {
            key: key.clone(),
            after: 0,
            limit: MAX_ITEM_IMPORT_BATCHES as u32,
        })
        .await
        .unwrap()
}
pub async fn copy_manifest(
    source: &Client,
    destination: &Client,
    manifest: &ItemManifest,
) -> ItemBatchReceipt {
    let response = destination
        .item_receive_manifest(ReceiveItemManifest {
            space: manifest.space.clone(),
            manifest: manifest.clone(),
        })
        .await
        .unwrap();
    assert_eq!(response.receipts.len(), 1);
    assert_eq!(response.receipts[0].batch_id, manifest.batch_id);
    let mut receipt = response.receipts[0].clone();
    for part in &manifest.parts {
        for offset in (0..part.bytes).step_by(MAX_ITEM_FRAGMENT_CHUNK_BYTES) {
            let chunk = source
                .item_fragment(GetItemFragment {
                    space: manifest.space.clone(),
                    batch_id: manifest.batch_id.clone(),
                    doc_id: part.doc_id.clone(),
                    offset,
                })
                .await
                .unwrap()
                .expect("fixture source fragment is complete");
            assert_eq!(chunk.hash, part.hash);
            assert_eq!(chunk.total_bytes, part.bytes);
            let ack = destination
                .item_receive_fragment(ReceiveItemFragment {
                    space: manifest.space.clone(),
                    chunk,
                })
                .await
                .unwrap();
            assert!(ack.durable);
            assert_eq!(ack.offset, offset);
            receipt = ack.operation.expect("manifest is already durable");
        }
    }
    assert!(receipt.durable);
    receipt
}

pub async fn copy_organization(source: &Client, destination: &Client, space: &ItemSpaceKey) {
    let mut after = 0;
    let mut epoch = None;
    loop {
        let page = source
            .item_page(PageItems {
                space: space.clone(),
                epoch: epoch.clone(),
                after,
                limit: MAX_ITEM_PAGE,
            })
            .await
            .unwrap();
        epoch = Some(page.state.epoch.clone());
        for entry in page.entries {
            assert_eq!(entry.sequence, after + 1);
            assert!(
                copy_manifest(source, destination, &entry.manifest)
                    .await
                    .applied
            );
            after = entry.sequence;
        }
        assert_eq!(after, page.through);
        if !page.has_more {
            break;
        }
    }
}
