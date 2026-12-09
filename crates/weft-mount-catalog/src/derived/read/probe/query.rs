//! A mount primary-key lookup anchors the outer loop. Every join preceding the
//! child range is unique, so SQLite can walk the readdir index in cursor order.
use super::super::*;
use crate::entities::{entry, mount, vfs_link_override, vfs_subtree, xattr};
use sea_orm::{
    IdenStatic, Iterable,
    sea_query::{
        Alias, BinOper, Func, JoinType, Order, QueryBuilder, SelectStatement, SqliteQueryBuilder,
    },
};
use std::sync::LazyLock;

#[derive(Clone, Copy)]
pub(super) enum Target {
    Raw(i64),
    Shared { ordinal: i64, physical: i64 },
}

#[derive(Clone, Copy)]
pub(super) enum Read<'a> {
    Item {
        native: bool,
    },
    Lookup {
        name: Option<&'a str>,
        native: bool,
        unleased: bool,
    },
    Page {
        position: i64,
        limit: u32,
        native: bool,
        unleased: bool,
    },
    Begin,
    Xattr {
        name: Option<&'a str>,
    },
    HasXattrs,
}

fn col(table: &'static str, column: impl IdenStatic) -> Expr {
    Expr::col((Alias::new(table), column))
}

fn generation(column: derived::Column) -> Expr {
    Func::coalesce([col("d", column), col("a", column)]).into()
}

fn owner_key(table: &'static str) -> Expr {
    Expr::col((Alias::new(table), mount::Column::MountId)).eq(col("m", mount::Column::MountId))
}

fn model_columns<C: IdenStatic + Iterable>(
    query: &mut SelectStatement,
    table: &'static str,
    prefix: &str,
) {
    for column in C::iter() {
        query.expr_as(
            col(table, column),
            Alias::new(format!("{prefix}{}", column.as_str())),
        );
    }
}

/// Positional SQLite JSON projection of `EntryRow`, also named for point reads.
fn entry_fields() -> [vfs_entry::Column; 13] {
    use vfs_entry::Column as V;
    [
        V::ChildInode,
        V::ParentInode,
        V::FileId,
        V::NativeIncarnation,
        V::Kind,
        V::Name,
        V::EntryId,
        V::CanonicalItemId,
        V::CasHash,
        V::Size,
        V::MediaType,
        V::Revision,
        V::LinkCount,
    ]
}

fn entry_col_expr(
    table: &'static str,
    override_table: Option<&'static str>,
    column: vfs_entry::Column,
) -> Expr {
    if matches!(column, vfs_entry::Column::LinkCount)
        && let Some(lo) = override_table
    {
        return Func::coalesce([
            col(lo, vfs_link_override::Column::LinkCount),
            col(table, column),
        ])
        .into();
    }
    col(table, column)
}

fn entry_columns(
    query: &mut SelectStatement,
    table: &'static str,
    override_table: Option<&'static str>,
    prefix: &str,
    native: bool,
) {
    use vfs_entry::Column as V;
    for column in entry_fields() {
        query.expr_as(
            entry_col_expr(table, override_table, column),
            Alias::new(format!("{prefix}{}", column.as_str())),
        );
    }
    if native {
        for column in [V::ParentFileId, V::MtimeNs] {
            query.expr_as(
                col(table, column),
                Alias::new(format!("{prefix}{}", column.as_str())),
            );
        }
    }
}

fn pending_publication() -> Expr {
    use generation_publication::Column as P;
    Expr::exists(
        Query::select()
            .expr(Expr::val(1))
            .from_as(generation_publication::Entity, Alias::new("p"))
            .and_where(owner_key("p"))
            .and_where(col("p", P::BoundaryId).eq(generation(derived::Column::BoundaryId)))
            .and_where(col("p", P::Phase).is_in(["issued", "installed"]))
            .to_owned(),
    )
}

fn shared_reachable_expr() -> Expr {
    // Verify in the same SQLite read snapshot that the backing row `v` is
    // actually reachable from the viewing generation `d` through committed
    // CoW pointers (never an unrelated boundary, dropped slice, or preparation).
    Expr::cust(format!(
        r#"EXISTS (
            WITH RECURSIVE reach(mount_id, view_gen, cur_gen, cur_parent, depth) AS (
                SELECT "m"."mount_id", "d"."gen_seq", "v"."gen", "v"."parent_inode", 0
                UNION ALL
                SELECT "r"."mount_id", "r"."view_gen", "p"."gen", "p"."parent_inode", "r"."depth" + 1
                FROM reach AS "r"
                JOIN "weft_mount_vfs_entry" AS "p"
                  ON "p"."mount_id" = "r"."mount_id"
                 AND "p"."child_inode" = COALESCE(
                    (SELECT "s"."owner_inode"
                     FROM "weft_mount_vfs_subtree" AS "s"
                     WHERE "s"."mount_id" = "r"."mount_id"
                       AND "s"."source_gen" = "r"."cur_gen"
                       AND "s"."source_parent_inode" = "r"."cur_parent"
                       AND ("s"."owner_gen" = "r"."view_gen" OR ("s"."committed" = 1 AND "s"."owner_gen" < "r"."view_gen"))
                     ORDER BY "s"."owner_gen" DESC
                     LIMIT 1),
                    "r"."cur_parent"
                 )
                WHERE "r"."cur_gen" < "r"."view_gen"
                  AND "r"."depth" < {}
                  AND ("p"."gen" > "r"."cur_gen" OR ("p"."gen" = "r"."cur_gen" AND "p"."child_inode" = "r"."cur_parent"))
            )
            SELECT 1 FROM reach WHERE "cur_gen" = "view_gen" LIMIT 1
        )"#,
        crate::MAX_DEPTH
    ))
}

fn parent_override_expr() -> Expr {
    use derived::Column as D;
    use vfs_entry::Column as V;
    use vfs_subtree::Column as S;
    let sub = Query::select()
        .expr(
            Expr::case(
                col("s", S::OwnerGen).eq(col("d", D::GenSeq)),
                col("s", S::OwnerInode),
            )
            .finally(Expr::val(0_i64).sub(col("s", S::OwnerInode))),
        )
        .from_as(vfs_subtree::Entity, Alias::new("s"))
        .and_where(owner_key("s"))
        .and_where(col("s", S::SourceGen).eq(col("v", V::GenerationSequence)))
        .and_where(col("s", S::SourceParentInode).eq(col("v", V::ParentInode)))
        .and_where(
            col("s", S::OwnerGen)
                .eq(col("d", D::GenSeq))
                .or(col("s", S::Committed)
                    .eq(true)
                    .and(col("s", S::OwnerGen).lt(col("d", D::GenSeq)))),
        )
        .order_by((Alias::new("s"), S::OwnerGen), Order::Desc)
        .limit(1)
        .take();
    Expr::from(sub)
}

fn children_gen_expr() -> Expr {
    Func::coalesce([
        col("v", vfs_entry::Column::ChildrenGen),
        col("a", derived::Column::GenSeq),
    ])
    .into()
}

fn children_parent_expr() -> Expr {
    Func::coalesce([
        col("v", vfs_entry::Column::ChildrenParentInode),
        col("a", derived::Column::RootInode),
    ])
    .into()
}

/// Match the same bounded, ordered directory range for the end key and the page.
fn page_range(table: &'static str, position: i64) -> Expr {
    use vfs_entry::Column as V;
    owner_key(table)
        .and(col(table, V::GenerationSequence).eq(children_gen_expr()))
        .and(col(table, V::ParentInode).eq(children_parent_expr()))
        .and(col(table, V::SortOrder).gt(position))
}

fn page_record_sql(native: bool) -> String {
    use vfs_entry::Column as V;
    let array = || Func::cust(Alias::new("json_array"));
    let entry = array().args(entry_fields().map(|column| entry_col_expr("c", Some("clo"), column)));
    let payload = if native {
        array()
            .arg(entry)
            .arg(col("c", V::ParentFileId))
            .arg(col("c", V::MtimeNs))
    } else {
        entry
    };
    // SQLite JSON rejects blobs during SELECT. Defer malformed row decoding
    // until the caller has admitted the parent and validated the cursor.
    let native_fields = [V::ParentFileId, V::MtimeNs];
    let storage_types = entry_fields()
        .into_iter()
        .map(|column| {
            Func::cust(Alias::new("typeof"))
                .arg(entry_col_expr("c", Some("clo"), column))
                .into()
        })
        .chain(native_fields.into_iter().filter(|_| native).map(|column| {
            Func::cust(Alias::new("typeof"))
                .arg(col("c", column))
                .into()
        }));
    // "blob" sorts before every other SQLite storage class.
    let has_blob = Func::cust(Alias::new("min")).args(storage_types).eq("blob");
    let bad_position = Func::cust(Alias::new("typeof"))
        .arg(col("c", V::SortOrder))
        .ne("integer");
    let checked = Expr::case(has_blob.or(bad_position), "null").finally(payload);
    let key: Expr = array()
        .arg(col("c", V::SortOrder).cast_as("integer"))
        .arg(col("c", V::ChildInode).cast_as("integer"))
        .into();
    // The key and the payload are JSON fields. Their text cannot contain a
    // literal tab or newline, so a reader can sort keys without decoding data.
    let record = key
        .binary(BinOper::Custom("||"), Expr::val("\t"))
        .binary(BinOper::Custom("||"), checked);
    let mut sql = String::new();
    SqliteQueryBuilder.prepare_expr(&record, &mut sql);
    sql
}

fn page_children(query: &mut SelectStatement, position: i64, limit: u32, native: bool) {
    use vfs_entry::Column as V;
    use vfs_link_override::Column as LO;
    let limit = u64::from(std::cmp::min(limit, MAX_PAGE));
    // The first excluded key bounds the aggregate's index range even if the
    // directory has sparse positions or several entries share one position.
    let lookahead = Query::select()
        .column((Alias::new("k"), V::ChildInode))
        .from_as(vfs_entry::Entity, Alias::new("k"))
        .and_where(page_range("k", position))
        .order_by((Alias::new("k"), V::SortOrder), Order::Asc)
        .order_by((Alias::new("k"), V::ChildInode), Order::Asc)
        .limit(1)
        .offset(limit)
        .take();
    query.join_as(
        JoinType::LeftJoin,
        vfs_entry::Entity,
        Alias::new("end"),
        owner_key("end").and(col("end", V::ChildInode).eq(Expr::from(lookahead))),
    );
    let key = [V::SortOrder, V::ChildInode];
    let order = Expr::tuple(key.map(|column| col("c", column)));
    let upper = Expr::tuple(
        key.map(|column| Expr::from(Func::coalesce([col("end", column), Expr::val(i64::MAX)]))),
    );
    let child = col("c", V::ChildInode);
    let end = col("end", V::ChildInode);
    let included = child
        .clone()
        .is_not_null()
        .and(child.binary(BinOper::IsNot, end.clone()));
    // Each JSON record occupies one line, including when a stored string
    // contains a newline. Only this bounded payload crosses the driver.
    // The projection contains only column references and fixed constants.
    // Build each shape once; the enclosing query binds all request values.
    static ENTRY: LazyLock<String> = LazyLock::new(|| page_record_sql(false));
    static NATIVE: LazyLock<String> = LazyLock::new(|| page_record_sql(true));
    let projection = if native {
        NATIVE.as_str()
    } else {
        ENTRY.as_str()
    };
    let records = Func::cust(Alias::new("group_concat"))
        .arg(Expr::cust(projection))
        .arg(Expr::val("\n"))
        .filter(included);
    query
        .join_as(
            JoinType::LeftJoin,
            vfs_entry::Entity,
            Alias::new("c"),
            page_range("c", position).and(order.lte(upper)),
        )
        .join_as(
            JoinType::LeftJoin,
            vfs_link_override::Entity,
            Alias::new("clo"),
            owner_key("clo")
                .and(col("clo", LO::GenSeq).eq(generation(derived::Column::GenSeq)))
                .and(col("clo", LO::FileId).eq(col("c", V::FileId))),
        )
        .expr_as(children_gen_expr(), "children_gen")
        .expr_as(Expr::from(records).cast_as("blob"), "page_entries")
        .expr_as(end.is_not_null(), "has_more");
}

pub(super) fn build(mount_id: &str, target: Target, read: Read<'_>) -> SelectStatement {
    use derived::Column as D;
    use entry::Column as E;
    use vfs_entry::Column as V;
    use vfs_link_override::Column as LO;
    use xattr::Column as X;

    let (physical_id, shared_ordinal) = match target {
        Target::Raw(id) => (id, None),
        Target::Shared { ordinal, physical } => (physical, Some(ordinal)),
    };
    let shared = shared_ordinal.is_some();

    let native = match read {
        Read::Item { native } | Read::Lookup { native, .. } | Read::Page { native, .. } => native,
        _ => true,
    };
    let page = matches!(read, Read::Page { .. });
    let anchor_entry = !shared
        && matches!(
            read,
            Read::Page { native: true, .. } | Read::Xattr { .. } | Read::HasXattrs | Read::Begin
        );
    let mut anchor_on = owner_key("a")
        .and(col("a", D::PublicInode).eq(if shared { -1_i64 } else { physical_id }))
        .and(col("v", V::ChildInode).is_null());
    if !shared && (native || matches!(read, Read::Item { .. })) {
        anchor_on = anchor_on.and(col("a", D::PublicSnapshot).is_not_null());
    }
    let derived_on = match shared_ordinal {
        Some(ordinal) => owner_key("d")
            .and(col("d", D::GenOrdinal).eq(ordinal))
            .and(col("v", V::GenerationSequence).lt(col("d", D::GenSeq)))
            .and(shared_reachable_expr()),
        None => owner_key("d").and(col("d", D::GenSeq).eq(col("v", V::GenerationSequence))),
    };

    let mut query = Query::select();
    query
        .from_as(mount::Entity, Alias::new("m"))
        .join_as(
            JoinType::LeftJoin,
            vfs_entry::Entity,
            Alias::new("v"),
            owner_key("v").and(col("v", V::ChildInode).eq(physical_id)),
        )
        .join_as(
            JoinType::LeftJoin,
            derived::Entity,
            Alias::new("d"),
            derived_on,
        )
        .join_as(
            JoinType::LeftJoin,
            derived::Entity,
            Alias::new("a"),
            anchor_on,
        )
        .and_where(col("m", mount::Column::MountId).eq(mount_id))
        .expr_as(col("v", V::ChildInode), "member")
        .expr_as(col("v", V::Kind), "member_kind");
    for column in [
        D::GenSeq,
        D::GenOrdinal,
        D::RootInode,
        D::PublicInode,
        D::Phase,
    ] {
        query.expr_as(generation(column), column.as_str());
    }
    if matches!(read, Read::Begin) {
        query.expr_as(generation(D::GenerationId), "generation_id");
    }
    if !page && (native || matches!(read, Read::Item { .. })) {
        if shared {
            query.join_as(
                JoinType::LeftJoin,
                vfs_link_override::Entity,
                Alias::new("lo"),
                owner_key("lo")
                    .and(col("lo", LO::GenSeq).eq(col("d", D::GenSeq)))
                    .and(col("lo", LO::FileId).eq(col("v", V::FileId))),
            );
            query.expr_as(parent_override_expr(), "parent_override");
        }
        entry_columns(&mut query, "v", shared.then_some("lo"), "v_", native);
        query.expr_as(col("a", D::PublicSnapshot), "anchor_snapshot");
    }
    if anchor_entry {
        query
            .join_as(
                JoinType::LeftJoin,
                entry::Entity,
                Alias::new("ae"),
                owner_key("ae").and(col("ae", E::OccurrenceId).eq(col("a", D::PublicInode))),
            )
            .expr_as(col("ae", E::FileId), "anchor_file");
    }
    if page && native {
        query
            .expr_as(col("v", V::FileId), "member_file")
            .expr_as(col("v", V::NativeIncarnation), "member_native")
            .expr_as(
                col("v", V::ParentInode)
                    .gte(2)
                    .and(col("v", V::Revision).gte(0))
                    .and(col("v", V::LinkCount).gte(1))
                    .and(col("v", V::CasHash).is_null())
                    .and(col("v", V::MediaType).is_null())
                    .and(col("v", V::Size).is_null()),
                "member_directory_valid",
            );
    }
    if !shared && (page && native || matches!(read, Read::Begin)) {
        query
            .expr_as(col("ae", E::NativeIncarnation), "anchor_native")
            .expr_as(col("ae", E::Kind), "anchor_kind")
            .expr_as(col("ae", E::Reserved), "anchor_reserved")
            .expr_as(col("ae", E::LiveName).is_not_null(), "anchor_linked");
    }
    if native {
        query.join_as(
            JoinType::LeftJoin,
            native_mount::Entity,
            Alias::new("n"),
            owner_key("n"),
        );
        model_columns::<native_mount::Column>(&mut query, "n", "n_");
    }
    if matches!(
        read,
        Read::Lookup { unleased: true, .. } | Read::Page { unleased: true, .. } | Read::Begin
    ) {
        query.expr_as(pending_publication(), "in_flight");
    }

    match read {
        Read::Page {
            position, limit, ..
        } => page_children(&mut query, position, limit, native),
        Read::Lookup { name, .. } => {
            let predicate =
                name.map_or_else(|| Expr::val(false), |name| col("c", V::Name).eq(name));
            let child_on = owner_key("c")
                .and(col("c", V::GenerationSequence).eq(children_gen_expr()))
                .and(col("c", V::ParentInode).eq(children_parent_expr()))
                .and(predicate);
            query
                .join_as(
                    JoinType::LeftJoin,
                    vfs_entry::Entity,
                    Alias::new("c"),
                    child_on,
                )
                .join_as(
                    JoinType::LeftJoin,
                    vfs_link_override::Entity,
                    Alias::new("clo"),
                    owner_key("clo")
                        .and(col("clo", LO::GenSeq).eq(generation(D::GenSeq)))
                        .and(col("clo", LO::FileId).eq(col("c", V::FileId))),
                )
                .expr_as(children_gen_expr(), "children_gen");
            entry_columns(&mut query, "c", Some("clo"), "", native);
        }
        Read::Xattr { .. } | Read::HasXattrs => {
            let file = if shared {
                col("v", V::FileId)
            } else {
                Func::coalesce([col("v", V::FileId), col("ae", E::FileId)]).into()
            };
            let xattr_on = owner_key("x").and(col("x", X::FileId).eq(file));
            if let Read::Xattr { name } = read {
                let key = name.map_or_else(|| Expr::val(false), |name| col("x", X::Name).eq(name));
                query
                    .join_as(
                        JoinType::LeftJoin,
                        xattr::Entity,
                        Alias::new("x"),
                        xattr_on.and(key),
                    )
                    .expr_as(col("x", X::Value), "xattr");
            } else {
                query.expr_as(
                    Expr::exists(
                        Query::select()
                            .expr(Expr::val(1))
                            .from_as(xattr::Entity, Alias::new("x"))
                            .and_where(xattr_on)
                            .to_owned(),
                    ),
                    "has_xattrs",
                );
            }
        }
        Read::Item { .. } | Read::Begin => {}
    }
    query
}
