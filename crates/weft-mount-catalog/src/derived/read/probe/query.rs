//! A mount primary-key lookup anchors the outer loop. Every join preceding the
//! child range is unique, so SQLite can walk the readdir index in cursor order.
use super::super::*;
use crate::entities::{entry, mount, xattr};
use sea_orm::{
    IdenStatic, Iterable,
    sea_query::{Alias, Func, JoinType, Order, SelectStatement},
};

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

fn entry_columns(query: &mut SelectStatement, table: &'static str, prefix: &str, native: bool) {
    use vfs_entry::Column as V;
    for column in [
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
    ] {
        query.expr_as(
            col(table, column),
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

pub(super) fn build(mount_id: &str, id: i64, read: Read<'_>) -> SelectStatement {
    use derived::Column as D;
    use entry::Column as E;
    use vfs_entry::Column as V;
    use xattr::Column as X;

    let native = match read {
        Read::Item { native } | Read::Lookup { native, .. } | Read::Page { native, .. } => native,
        _ => true,
    };
    let page = matches!(read, Read::Page { .. });
    let anchor_entry = matches!(
        read,
        Read::Page { native: true, .. } | Read::Xattr { .. } | Read::HasXattrs | Read::Begin
    );
    let mut anchor_on = owner_key("a")
        .and(col("a", D::PublicInode).eq(id))
        .and(col("v", V::ChildInode).is_null());
    if native || matches!(read, Read::Item { .. }) {
        anchor_on = anchor_on.and(col("a", D::PublicSnapshot).is_not_null());
    }

    let mut query = Query::select();
    query
        .from_as(mount::Entity, Alias::new("m"))
        .join_as(
            JoinType::LeftJoin,
            vfs_entry::Entity,
            Alias::new("v"),
            owner_key("v").and(col("v", V::ChildInode).eq(id)),
        )
        .join_as(
            JoinType::LeftJoin,
            derived::Entity,
            Alias::new("d"),
            owner_key("d").and(col("d", D::GenSeq).eq(col("v", V::GenerationSequence))),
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
    for column in [D::GenSeq, D::RootInode, D::PublicInode, D::Phase] {
        query.expr_as(generation(column), column.as_str());
    }
    if matches!(read, Read::Begin) {
        query.expr_as(generation(D::GenerationId), "generation_id");
    }
    if !page && (native || matches!(read, Read::Item { .. })) {
        entry_columns(&mut query, "v", "v_", native);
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
    if page && native || matches!(read, Read::Begin) {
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
        Read::Lookup { .. } | Read::Page { .. } => {
            let contents = Func::coalesce([col("v", V::ChildInode), col("a", D::RootInode)]);
            let predicate = match read {
                Read::Lookup { name, .. } => {
                    name.map_or_else(|| Expr::val(false), |name| col("c", V::Name).eq(name))
                }
                Read::Page { position, .. } => col("c", V::SortOrder).gt(position),
                _ => unreachable!(),
            };
            let child_on = owner_key("c")
                .and(col("c", V::GenerationSequence).eq(generation(D::GenSeq)))
                .and(col("c", V::ParentInode).eq(contents))
                .and(predicate);
            query.join_as(
                JoinType::LeftJoin,
                vfs_entry::Entity,
                Alias::new("c"),
                child_on,
            );
            entry_columns(&mut query, "c", "", native);
            if let Read::Page { limit, .. } = read {
                query
                    .expr_as(col("c", V::SortOrder), "sort_order")
                    .order_by((Alias::new("c"), V::SortOrder), Order::Asc)
                    .order_by((Alias::new("c"), V::ChildInode), Order::Asc)
                    .limit(u64::from(std::cmp::min(limit, MAX_PAGE)) + 1);
            }
        }
        Read::Xattr { .. } | Read::HasXattrs => {
            let file = Func::coalesce([col("v", V::FileId), col("ae", E::FileId)]);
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
