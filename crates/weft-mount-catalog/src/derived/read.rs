use super::*;
use crate::{
    DerivedDirectory, DirectoryPage, Entry, MAX_DERIVED_CURSOR_BYTES, MAX_DERIVED_PAGE_BYTES,
    MAX_PAGE,
};
use serde::{Deserialize, Serialize};

struct Admission {
    contents: OccurrenceId,
    binding: DerivedBinding,
    directory: DerivedDirectory,
    activation: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    mount: String,
    parent: OccurrenceId,
    generation: String,
    activation: String,
    retention: String,
    plan: String,
    after: String,
}

async fn admit(
    catalog: &CatalogStore,
    mount: &str,
    parent: OccurrenceId,
    lease: Option<&str>,
) -> CatalogResult<Admission> {
    let tx = catalog.begin().await?;
    let result = async {
        let activation = match lease {
            Some(activation) => activation.to_owned(),
            None => crate::generation::directory_generation(&tx, mount, parent).await?,
        };
        let (backing, source) = view(&tx, mount, parent, lease).await?;
        let DirectorySource::Derived { binding, directory } = source else {
            return Err(CatalogError::Conflict);
        };
        let contents = OccurrenceId(backing.occurrence_id as u64);
        graph::ancestors_from_row(&tx, mount, backing).await?;
        Ok(Admission {
            contents,
            binding: *binding,
            directory,
            activation,
        })
    }
    .await;
    sql::finish(tx, result).await
}

async fn retained(
    tx: &DatabaseTransaction,
    mount: &str,
    admission: &Admission,
) -> CatalogResult<()> {
    let row = load(tx, mount, &admission.binding.generation_id).await?;
    if row.phase == "released" || decode(&row)?.binding != admission.binding {
        return Err(CatalogError::StaleDirectory);
    }
    Ok(())
}

impl CatalogStore {
    pub(crate) async fn lookup_derived(
        &self,
        mount: &str,
        parent: OccurrenceId,
        name: &str,
        lease: Option<&str>,
    ) -> CatalogResult<Entry> {
        let namespace = self
            .derived_namespace
            .as_ref()
            .ok_or(CatalogError::Unsupported)?;
        let admission = admit(self, mount, parent, lease).await?;
        let name = names::component(name)?;
        let public_parent = parent;
        let parent = admission.contents;
        if names::reserved(&name) {
            return Err(CatalogError::NotFound);
        }
        // Members of an admitted retained generation are immutable. Finder
        // commonly looks up every entry immediately after readdir; use that
        // generation's already proven member rather than rerunning its query.
        let tx = self.begin().await?;
        let result = async {
            retained(&tx, mount, &admission).await?;
            let Some(row) = sql::named(&tx, mount, parent, &name).await? else {
                return Ok(None);
            };
            if row.generation_id.as_deref() != Some(&admission.binding.generation_id) {
                return Err(CatalogError::Conflict);
            }
            sql::snapshot(&row).map(Some)
        }
        .await;
        if let Some(mut entry) = sql::finish(tx, result).await? {
            entry.parent = public_parent;
            return Ok(entry);
        }
        // No catalog transaction or Owner closure is held across product reads.
        let value = namespace
            .lookup(&admission.binding, &admission.directory, &name)
            .await?;
        let tx = self.begin().await?;
        let result = async {
            retained(&tx, mount, &admission).await?;
            let Some(value) = value else {
                return Err(CatalogError::NotFound);
            };
            if value.name != name {
                return Err(CatalogError::Conflict);
            }
            realize::member(
                &tx,
                mount,
                &admission.binding.generation_id,
                parent,
                &value,
                false,
            )
            .await
        }
        .await;
        let mut entry = sql::finish(tx, result).await?;
        entry.parent = public_parent;
        Ok(entry)
    }

    pub(crate) async fn page_derived(
        &self,
        mount: &str,
        parent: OccurrenceId,
        after: &str,
        limit: u32,
        lease: Option<&str>,
    ) -> CatalogResult<DirectoryPage> {
        if !(1..=MAX_PAGE).contains(&limit) || after.len() > crate::MAX_DERIVED_CATALOG_CURSOR_BYTES
        {
            return Err(CatalogError::Invalid);
        }
        let namespace = self
            .derived_namespace
            .as_ref()
            .ok_or(CatalogError::Unsupported)?;
        let admission = admit(self, mount, parent, lease).await?;
        let public_parent = parent;
        let product_after = if after.is_empty() {
            String::new()
        } else {
            let saved: Cursor = decode_bounded(after, crate::MAX_DERIVED_CATALOG_CURSOR_BYTES)
                .map_err(|_| CatalogError::Invalid)?;
            if saved.mount != mount {
                return Err(CatalogError::Invalid);
            }
            if saved.generation != admission.binding.generation_id
                || saved.activation != admission.activation
                || saved.retention != admission.binding.input.retention_id
                || saved.plan != admission.binding.plan.digest
            {
                return Err(CatalogError::StaleDirectory);
            }
            if saved.parent != parent {
                return Err(CatalogError::Invalid);
            }
            saved.after
        };
        if product_after.len() > MAX_DERIVED_CURSOR_BYTES {
            return Err(CatalogError::Invalid);
        }
        let page = namespace
            .page(
                &admission.binding,
                &admission.directory,
                &product_after,
                limit,
            )
            .await?;
        if page.entries.len() > limit as usize
            || page.through.len() > MAX_DERIVED_CURSOR_BYTES
            || (page.has_more && page.through == product_after)
        {
            return Err(CatalogError::Invalid);
        }
        encode_bounded(&page, MAX_DERIVED_PAGE_BYTES)?;
        let mut names = std::collections::BTreeSet::new();
        let mut identities = std::collections::BTreeSet::new();
        if page
            .entries
            .iter()
            .any(|entry| !names.insert(&entry.name) || !identities.insert(&entry.identity))
        {
            return Err(CatalogError::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            retained(&tx, mount, &admission).await?;
            let parent = admission.contents;
            let mut entries = realize::members(
                &tx,
                mount,
                &admission.binding.generation_id,
                parent,
                &page.entries,
            )
            .await?;
            entry::Entity::update_many()
                .col_expr(entry::Column::Observed, Expr::val(true))
                .filter(entry::Column::MountId.eq(mount))
                .filter(entry::Column::OccurrenceId.eq(sql::number(parent.0)?))
                .exec(&tx)
                .await?;
            let through = encode_bounded(
                &Cursor {
                    mount: mount.into(),
                    parent: public_parent,
                    generation: admission.binding.generation_id,
                    activation: admission.activation,
                    retention: admission.binding.input.retention_id,
                    plan: admission.binding.plan.digest,
                    after: page.through,
                },
                crate::MAX_DERIVED_CATALOG_CURSOR_BYTES,
            )?;
            for entry in &mut entries {
                entry.parent = public_parent;
            }
            Ok(DirectoryPage {
                entries,
                through,
                has_more: page.has_more,
            })
        }
        .await;
        sql::finish(tx, result).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derived_cursor_and_key_use_their_own_bounded_envelopes() {
        let cursor = Cursor {
            mount: uuid::Uuid::now_v7().to_string(),
            parent: OccurrenceId(7),
            generation: uuid::Uuid::now_v7().to_string(),
            activation: "123".into(),
            retention: uuid::Uuid::now_v7().to_string(),
            plan: "f".repeat(64),
            after: "\0".repeat(MAX_DERIVED_CURSOR_BYTES),
        };
        let encoded = encode_bounded(&cursor, crate::MAX_DERIVED_CATALOG_CURSOR_BYTES).unwrap();
        assert!(encoded.len() > 16 * 1024);
        let decoded: Cursor =
            decode_bounded(&encoded, crate::MAX_DERIVED_CATALOG_CURSOR_BYTES).unwrap();
        assert_eq!(decoded.after, cursor.after);
        assert!(matches!(
            encode_bounded(&cursor, encoded.len() - 1),
            Err(CatalogError::Capacity)
        ));
        let key = DerivedDirectory {
            key: vec![255; crate::MAX_DERIVED_KEY_BYTES],
        };
        key.validate().unwrap();
        let encoded = encode_bounded(&key, MAX_KEY_RECORD_BYTES).unwrap();
        assert_eq!(
            decode_bounded::<DerivedDirectory>(&encoded, MAX_KEY_RECORD_BYTES).unwrap(),
            key
        );
        // Existing operation receipts are deliberately not widened.
        assert!(matches!(sql::encode(&key), Err(CatalogError::Capacity)));
    }
}
