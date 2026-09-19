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
        kind: ItemKind::Document,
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
pub async fn copy_organization(source: &Client, destination: &Client, space: &ItemSpaceKey) {
    let mut after = 0;
    loop {
        let page = source
            .item_page(PageItems {
                space: space.clone(),
                after,
                limit: MAX_ITEM_IMPORT_BATCHES as u32,
            })
            .await
            .unwrap();
        if page.entries.is_empty() {
            break;
        }
        let response = destination
            .item_import(ImportItems {
                space: space.clone(),
                entries: page
                    .entries
                    .into_iter()
                    .map(|entry| ItemImport {
                        batch_id: entry.batch_id,
                        bytes: entry.bytes,
                    })
                    .collect(),
            })
            .await
            .unwrap();
        assert!(response.receipts.iter().all(|receipt| receipt.durable));
        after = page.through;
        if after == page.state.head {
            break;
        }
    }
}
