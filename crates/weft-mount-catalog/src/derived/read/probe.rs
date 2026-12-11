//! Atomic reads of immutable directory rows and their publication state.
use super::*;
use crate::{NativeDirectoryAccess, NativeDirectoryPage, NativePageRequest};
use sea_orm::{DbErr, QueryResult};
use serde::de::DeserializeOwned;

mod query;
use query::{Read, Target};

struct Hit {
    row: QueryResult,
    shared: bool,
}

impl Hit {
    fn member(&self) -> CatalogResult<bool> {
        Ok(self.row.try_get::<Option<i64>>("", "member")?.is_some())
    }

    fn header(&self) -> CatalogResult<GenerationState> {
        if self.row.try_get::<Option<i64>>("", "gen_seq")?.is_none() {
            return Err(CatalogError::StaleDirectory);
        }
        Ok(GenerationState::from_query_result(&self.row, "")?)
    }

    fn owner(&self) -> CatalogResult<native_mount::Model> {
        let owner = native_mount::Model::from_query_result_optional(&self.row, "n_")?
            .ok_or(CatalogError::Invalid)?;
        crate::native::config_row(owner)
    }

    fn anchor(&self, id: OccurrenceId) -> CatalogResult<AttributeSnapshot> {
        let encoded: String = self.row.try_get("", "anchor_snapshot")?;
        let snapshot: AttributeSnapshot = sql::decode(&encoded)?;
        if snapshot.entry.occurrence_id != id || snapshot.entry.kind != EntryKind::Directory {
            return Err(CatalogError::Schema);
        }
        Ok(snapshot)
    }

    fn native(&self, id: OccurrenceId, native: Option<u64>) -> CatalogResult<AttributeSnapshot> {
        if self.member()? {
            let mut row = NativeRow::from_query_result(&self.row, "v_")?;
            let header = self.header()?;
            let owner = self.owner()?;
            let raw_parent = row.entry.parent_inode;
            if self.shared && row.entry.kind == 1 {
                row.entry.native_incarnation = sql::number(id.0)?;
            }
            let native = native.unwrap_or(row.entry.native_incarnation as u64);
            let mut value = attributes(row, &header, &owner, native)?;
            if self.shared {
                let parent_override: Option<i64> = self.row.try_get("", "parent_override")?;
                value.entry.occurrence_id = id;
                value.entry.parent = shared::decode_parent_override(
                    parent_override,
                    header.gen_ordinal,
                    raw_parent,
                )?;
            }
            return Ok(value);
        }
        let anchor = self.anchor(id)?;
        match native {
            Some(native) => exact_anchor(&anchor, native),
            None => Ok(anchor),
        }
    }

    fn live_anchor(&self, native: u64) -> CatalogResult<bool> {
        if self.shared {
            return Ok(false);
        }
        let kind: Option<String> = self.row.try_get("", "anchor_kind")?;
        Ok(matches!(
            kind.as_deref(),
            Some(crate::generation::DIRECTORY | "directory")
        ) && self.row.try_get::<Option<bool>>("", "anchor_reserved")? == Some(false)
            && self.row.try_get::<bool>("", "anchor_linked")?
            && self.row.try_get::<Option<i64>>("", "anchor_native")? == Some(sql::number(native)?))
    }

    fn activation(
        &self,
        header: &GenerationState,
        access: DirectoryAccess<'_>,
    ) -> CatalogResult<String> {
        header.readable()?;
        let activation = header
            .public_inode
            .ok_or(CatalogError::StaleDirectory)?
            .to_string();
        let admitted = match access {
            DirectoryAccess::Lease(Some(lease)) => lease == activation,
            DirectoryAccess::Native { held: true } => true,
            _ => header.phase == "current" && !self.row.try_get::<bool>("", "in_flight")?,
        };
        if !admitted {
            return Err(CatalogError::StaleDirectory);
        }
        Ok(activation)
    }

    fn directory_header(&self) -> CatalogResult<GenerationState> {
        if self
            .row
            .try_get::<Option<i32>>("", "member_kind")?
            .is_some_and(|kind| kind != 1)
        {
            return Err(CatalogError::NotDirectory);
        }
        self.header()
    }

    fn children_gen(&self) -> CatalogResult<i64> {
        Ok(self.row.try_get("", "children_gen")?)
    }

    fn child<T: FromQueryResult>(&self, name: &str) -> CatalogResult<T> {
        let name = names::component(name)?;
        if names::reserved(&name)
            || self
                .row
                .try_get::<Option<i64>>("", "child_inode")?
                .is_none()
        {
            return Err(CatalogError::NotFound);
        }
        Ok(T::from_query_result(&self.row, "")?)
    }
}

fn is_hit(row: &QueryResult) -> CatalogResult<bool> {
    Ok(row.try_get::<Option<i64>>("", "gen_seq")?.is_some())
}

async fn one(
    db: &impl ConnectionTrait,
    mount: &str,
    id: OccurrenceId,
    read: Read<'_>,
) -> CatalogResult<Option<Hit>> {
    let (target, shared) = match shared::decode_shared_occurrence(id) {
        Some((ordinal, physical)) => (Target::Shared { ordinal, physical }, true),
        None => (Target::Raw(sql::number(id.0)?), false),
    };
    let query = query::build(mount, target, read);
    match db.query_one(&query).await? {
        Some(row) if is_hit(&row)? => Ok(Some(Hit { row, shared })),
        _ => Ok(None),
    }
}

pub(crate) async fn get(
    db: &impl ConnectionTrait,
    mount: &str,
    id: OccurrenceId,
) -> CatalogResult<Option<Entry>> {
    let Some(hit) = one(db, mount, id, Read::Item { native: false }).await? else {
        return Ok(None);
    };
    if hit.member()? {
        let header = hit.header()?;
        header.readable()?;
        let raw = EntryRow::from_query_result(&hit.row, "v_")?;
        let raw_parent = raw.parent_inode;
        let mut entry = snapshot(raw)?;
        if hit.shared {
            let parent_override: Option<i64> = hit.row.try_get("", "parent_override")?;
            entry.occurrence_id = id;
            if entry.kind == EntryKind::Directory {
                entry.native_incarnation = id.0;
            }
            entry.parent =
                shared::decode_parent_override(parent_override, header.gen_ordinal, raw_parent)?;
        }
        Ok(Some(entry))
    } else {
        Ok(Some(hit.anchor(id)?.entry))
    }
}

fn native_key(mount: &str, native: Option<u64>) -> CatalogResult<()> {
    sql::uuid(mount)?;
    if let Some(native) = native {
        if native < 2 {
            return Err(CatalogError::Invalid);
        }
        sql::number(native)?;
    }
    Ok(())
}

pub(crate) async fn native(
    db: &impl ConnectionTrait,
    mount: &str,
    id: OccurrenceId,
    native: Option<u64>,
) -> CatalogResult<Option<AttributeSnapshot>> {
    native_key(mount, native)?;
    one(db, mount, id, Read::Item { native: true })
        .await?
        .map(|hit| hit.native(id, native))
        .transpose()
}

async fn lookup_hit(
    db: &impl ConnectionTrait,
    mount: &str,
    id: OccurrenceId,
    name: &str,
    native: bool,
    unleased: bool,
) -> CatalogResult<Option<Hit>> {
    if matches!(name, "." | "..") {
        return Ok(None);
    }
    let probe_name = names::component(name)
        .ok()
        .filter(|value| !names::reserved(value));
    one(
        db,
        mount,
        id,
        Read::Lookup {
            name: probe_name.as_deref(),
            native,
            unleased,
        },
    )
    .await
}

pub(crate) async fn lookup(
    db: &impl ConnectionTrait,
    mount: &str,
    parent: OccurrenceId,
    name: &str,
    lease: Option<&str>,
) -> CatalogResult<Option<Entry>> {
    let Some(hit) = lookup_hit(db, mount, parent, name, false, lease.is_none()).await? else {
        return Ok(None);
    };
    let header = hit.directory_header()?;
    hit.activation(&header, DirectoryAccess::Lease(lease))?;
    let children_gen = hit.children_gen()?;
    let mut entry = snapshot(hit.child(name)?)?;
    let physical_inode = entry.occurrence_id.0 as i64;
    shared::expose_entry(
        &mut entry,
        header.gen_seq,
        header.gen_ordinal,
        children_gen,
        physical_inode,
    )?;
    entry.parent = parent;
    Ok(Some(entry))
}

pub(crate) async fn lookup_native(
    db: &impl ConnectionTrait,
    mount: &str,
    parent: OccurrenceId,
    native: u64,
    name: &str,
    admit: &impl Fn(&Entry) -> CatalogResult<bool>,
) -> CatalogResult<Option<AttributeSnapshot>> {
    native_key(mount, Some(native))?;
    let Some(hit) = lookup_hit(db, mount, parent, name, true, true).await? else {
        return Ok(None);
    };
    let directory = hit.native(parent, Some(native))?.entry;
    let held = admit(&directory)?;
    if directory.kind != EntryKind::Directory {
        return Err(CatalogError::NotDirectory);
    }
    let header = hit.header()?;
    hit.activation(&header, DirectoryAccess::Native { held })?;
    let children_gen = hit.children_gen()?;
    let row: NativeRow = hit.child(name)?;
    let child_physical = row.entry.child_inode;
    let native = row.entry.native_incarnation as u64;
    let mut snapshot = attributes(row, &header, &hit.owner()?, native)?;
    shared::expose_entry(
        &mut snapshot.entry,
        header.gen_seq,
        header.gen_ordinal,
        children_gen,
        child_physical,
    )?;
    snapshot.entry.parent = parent;
    Ok(Some(snapshot))
}

pub(crate) enum XattrRead<'a> {
    Get(Option<&'a str>),
    List,
}

pub(crate) enum XattrValue {
    Value(Option<Vec<u8>>),
    Empty,
}

pub(crate) async fn xattr(
    db: &impl ConnectionTrait,
    mount: &str,
    id: OccurrenceId,
    native: u64,
    key: XattrRead<'_>,
) -> CatalogResult<Option<(Entry, XattrValue)>> {
    let read = match key {
        XattrRead::Get(name) => Read::Xattr { name },
        XattrRead::List => Read::HasXattrs,
    };
    let Some(hit) = one(db, mount, id, read).await? else {
        return Ok(None);
    };
    // An ordinary anchor goes through the exact incarnation reader. Its
    // validation order differs from a VFS member (owner before incarnation).
    if !hit.member()? {
        native_key(mount, Some(native))?;
    }
    let entry = hit.native(id, Some(native))?.entry;
    if !hit.member()?
        && hit.row.try_get::<Option<i64>>("", "anchor_file")? != Some(sql::number(entry.file_id.0)?)
    {
        return Ok(None);
    }
    let value = match key {
        XattrRead::Get(_) => XattrValue::Value(hit.row.try_get("", "xattr")?),
        XattrRead::List if !hit.row.try_get::<bool>("", "has_xattrs")? => XattrValue::Empty,
        XattrRead::List => return Ok(None),
    };
    Ok(Some((entry, value)))
}

type Cursor = (String, i64, OccurrenceId, i64);

fn decode_record<T: DeserializeOwned>(record: &[u8]) -> CatalogResult<T> {
    serde_json::from_slice(record)
        .map_err(|_| DbErr::Type("invalid SQLite materialized directory row".into()).into())
}

struct PageRead<'a> {
    mount: &'a str,
    parent: OccurrenceId,
    after: &'a str,
    limit: u32,
    cursor: Option<CatalogResult<Cursor>>,
}

impl<'a> PageRead<'a> {
    fn new(mount: &'a str, parent: OccurrenceId, after: &'a str, limit: u32) -> Self {
        Self {
            mount,
            parent,
            after,
            limit,
            cursor: (!after.is_empty())
                .then(|| sql::decode(after).map_err(|_| CatalogError::Invalid)),
        }
    }

    async fn rows(
        &self,
        db: &impl ConnectionTrait,
        native: bool,
        unleased: bool,
    ) -> CatalogResult<Option<Hit>> {
        let position = self
            .cursor
            .as_ref()
            .and_then(|result| result.as_ref().ok())
            .map_or(-1, |cursor| cursor.3);
        one(
            db,
            self.mount,
            self.parent,
            Read::Page {
                position,
                limit: self.limit,
                native,
                unleased,
            },
        )
        .await
    }

    fn collect<T>(
        &self,
        hit: &QueryResult,
        sequence: i64,
        mut convert: impl FnMut(&[u8]) -> CatalogResult<T>,
    ) -> CatalogResult<(Vec<T>, String, bool)> {
        if !(1..=MAX_PAGE).contains(&self.limit) {
            return Err(CatalogError::Invalid);
        }
        if let Some(cursor) = &self.cursor {
            let (mount, generation, parent, position) = cursor.as_ref().map_err(Clone::clone)?;
            if mount != self.mount || *position < 0 {
                return Err(CatalogError::Invalid);
            }
            if *generation != sequence {
                return Err(CatalogError::StaleDirectory);
            }
            if *parent != self.parent {
                return Err(CatalogError::Invalid);
            }
        }
        let body: Option<Vec<u8>> = hit.try_get("", "page_entries")?;
        // Aggregates have no ordering guarantee. Sort their bounded records by
        // the same key as the readdir index before decoding entries in order.
        let mut rows = Vec::with_capacity(self.limit as usize);
        if let Some(body) = &body {
            for record in body.split(|byte| *byte == b'\n') {
                let tab = record
                    .iter()
                    .position(|byte| *byte == b'\t')
                    .ok_or(CatalogError::Schema)?;
                let (position, inode): (i64, i64) = decode_record(&record[..tab])?;
                rows.push((position, inode, &record[tab + 1..]));
            }
        }
        rows.sort_unstable_by_key(|&(position, inode, _)| (position, inode));
        let last = rows.last().map(|row| row.0);
        let entries = rows
            .into_iter()
            .map(|(_, _, row)| convert(row))
            .collect::<CatalogResult<_>>()?;
        let through = match last {
            Some(position) => sql::encode(&(self.mount, sequence, self.parent, position))?,
            None => self.after.to_owned(),
        };
        Ok((entries, through, hit.try_get("", "has_more")?))
    }
}

pub(crate) async fn page(
    db: &impl ConnectionTrait,
    mount: &str,
    parent: OccurrenceId,
    after: &str,
    limit: u32,
    lease: Option<&str>,
) -> CatalogResult<Option<DirectoryPage>> {
    let page = PageRead::new(mount, parent, after, limit);
    let Some(hit) = page.rows(db, false, lease.is_none()).await? else {
        return Ok(None);
    };
    let header = hit.directory_header()?;
    hit.activation(&header, DirectoryAccess::Lease(lease))?;
    let children_gen = hit.children_gen()?;
    let (entries, through, has_more) = page.collect(&hit.row, header.gen_seq, |row| {
        let mut entry = snapshot(decode_record(row)?)?;
        let physical_inode = entry.occurrence_id.0 as i64;
        shared::expose_entry(
            &mut entry,
            header.gen_seq,
            header.gen_ordinal,
            children_gen,
            physical_inode,
        )?;
        entry.parent = parent;
        Ok(entry)
    })?;
    Ok(Some(DirectoryPage {
        entries,
        through,
        has_more,
    }))
}

impl CatalogStore {
    /// Read and admit a materialized native directory page in one SQL snapshot.
    /// Ordinary directories and historical anchors use the host's usual resolution.
    pub async fn page_native(
        &self,
        mount: &str,
        request: NativePageRequest<'_>,
        admit: impl FnOnce(FileId) -> CatalogResult<NativeDirectoryAccess>,
    ) -> CatalogResult<Option<NativeDirectoryPage>> {
        native_key(mount, Some(request.native_incarnation))?;
        let page = PageRead::new(mount, request.directory, request.after, request.limit);
        let Some(hit) = page
            .rows(self.read_connection()?, true, !request.has_lease)
            .await?
        else {
            return Ok(None);
        };
        let mut owner = None;
        let file: i64;
        if hit.member()? {
            // A file, or a malformed directory, needs the original full snapshot
            // for its admission and error order. Only current directory identity
            // fields are needed on the successful path.
            if hit.row.try_get::<i32>("", "member_kind")? != 1
                || !hit.row.try_get::<bool>("", "member_directory_valid")?
            {
                return Ok(None);
            }
            let header = hit.header()?;
            owner = Some(hit.owner()?);
            let expected_native = if hit.shared {
                sql::number(request.directory.0)?
            } else {
                hit.row.try_get::<i64>("", "member_native")?
            };
            if expected_native != sql::number(request.native_incarnation)? {
                return Err(CatalogError::NotFound);
            }
            header.readable()?;
            file = hit.row.try_get("", "member_file")?;
            if file < 2 || request.directory.0 < 3 {
                return Err(CatalogError::Schema);
            }
        } else if hit.live_anchor(request.native_incarnation)? {
            file = hit.row.try_get("", "anchor_file")?;
        } else {
            return Ok(None);
        }
        let access = admit(FileId(file as u64))?;
        let access = match &access {
            NativeDirectoryAccess::Lease(lease) if request.has_lease => {
                DirectoryAccess::Lease(Some(lease))
            }
            NativeDirectoryAccess::Held(held) if !request.has_lease => {
                DirectoryAccess::Native { held: *held }
            }
            _ => return Err(CatalogError::StaleNative),
        };
        let header = hit.header()?;
        hit.activation(&header, access)?;
        let children_gen = hit.children_gen()?;
        let (entries, through, has_more) = page.collect(&hit.row, header.gen_seq, |row| {
            let owner = match &mut owner {
                Some(owner) => owner,
                slot @ None => slot.insert(hit.owner()?),
            };
            let row: NativeRow = decode_record(row)?;
            let child_physical = row.entry.child_inode;
            let native = row.entry.native_incarnation as u64;
            let mut snapshot = attributes(row, &header, owner, native)?;
            shared::expose_entry(
                &mut snapshot.entry,
                header.gen_seq,
                header.gen_ordinal,
                children_gen,
                child_physical,
            )?;
            snapshot.entry.parent = request.directory;
            Ok(snapshot)
        })?;
        Ok(Some(NativeDirectoryPage {
            entries,
            through,
            has_more,
        }))
    }

    /// Admit an exact native directory and capture its activation and immutable
    /// input generation together. The caller owns the lifetime of the lease.
    pub async fn begin_directory_native(
        &self,
        mount: &str,
        id: OccurrenceId,
        native: u64,
        admit: impl FnOnce(&Entry) -> CatalogResult<bool>,
    ) -> CatalogResult<Option<(Entry, String, String)>> {
        native_key(mount, Some(native))?;
        if self.is_live_derived_directory(mount, id) {
            return self
                .begin_live_directory(mount, id, native, admit)
                .await
                .map(Some);
        }
        let Some(hit) = one(self.read_connection()?, mount, id, Read::Begin).await? else {
            return Ok(None);
        };
        if !hit.member()? && !hit.live_anchor(native)? {
            return Ok(None);
        }
        let directory = hit.native(id, Some(native))?.entry;
        let held = admit(&directory)?;
        if directory.kind != EntryKind::Directory {
            return Err(CatalogError::NotDirectory);
        }
        let header = hit.header()?;
        let activation = hit.activation(&header, DirectoryAccess::Native { held })?;
        Ok(Some((
            directory,
            activation,
            hit.row.try_get("", "generation_id")?,
        )))
    }
}
