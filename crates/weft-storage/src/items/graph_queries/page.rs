//! A single snapshot admits one matcher shared by the count and ordered page.
use super::*;
use sea_orm::sea_query::{Asterisk, CommonTableExpression, JoinType, WithClause};

const MATCHED: &str = "query_page_matched";
const SHUFFLED: &str = "query_page_shuffled";
const PAGE: &str = "query_page_rows";

fn page_matching(
    input: &QuerySource,
    key: &ItemSpaceKey,
    query: &ItemQuery,
) -> ItemResult<SelectStatement> {
    let mut select = eligible_item_select(input, key, query)?;
    select.column((Alias::new("i"), Alias::new("local_id")));
    if query
        .order
        .iter()
        .any(|order| matches!(order, ItemQueryOrder::Time { .. }))
    {
        select.column((Alias::new("i"), Alias::new("space_id")));
    }
    if query
        .order
        .iter()
        .any(|order| matches!(order, ItemQueryOrder::Title { .. }))
    {
        select.column((Alias::new("i"), Alias::new("title_sort")));
    }
    if query
        .order
        .iter()
        .any(|order| matches!(order, ItemQueryOrder::Shuffle { .. }))
    {
        select.column((Alias::new("i"), Alias::new("shuffle_key")));
    }
    Ok(select)
}

pub(super) fn selection(
    input: &QuerySource,
    key: &ItemSpaceKey,
    request: &ItemQueryPageRequest,
    query: &ItemQuery,
    backend: DbBackend,
) -> ItemResult<(SelectStatement, String)> {
    let binding = query_dsl::fingerprint(&(
        "item-query-page-v2",
        normalize::fingerprint(key, query)?,
        &request.paths,
    ))?;
    let cursor = ordering::decode(&request.after, &binding, query)?;
    let shuffle = match query.order.as_slice() {
        [ItemQueryOrder::Shuffle { seed }] => Some(*seed),
        _ => None,
    };
    // Matching scopes are unique Item sets (All/Reachable). Only identity and
    // ordering keys cross this boundary; display payloads never enter the
    // complete relation or re-join weft_item before LIMIT.
    let matching = if shuffle.is_some() {
        super::combined_matching(input, key, query)?
    } else {
        page_matching(input, key, query)?
    };
    let mut matched = CommonTableExpression::new();
    matched
        .table_name(Alias::new(MATCHED))
        .materialized(true)
        .query(matching);

    let mut with = WithClause::new();
    with.cte(matched);
    let page = if let Some(seed) = shuffle {
        // A materialized narrow relation mixes each stored integer once, even
        // when keyset comparison and ordering both consume that value.
        let hashed = Query::select()
            .column((Alias::new("i"), Alias::new("local_id")))
            .column((Alias::new("i"), Alias::new("item_id")))
            .expr_as(
                ordering::shuffle_key(backend, seed)?,
                Alias::new("query_sort_key_0"),
            )
            .from_as(Alias::new(MATCHED), Alias::new("i"))
            .to_owned();
        with.cte(
            CommonTableExpression::new()
                .table_name(Alias::new(SHUFFLED))
                .materialized(true)
                .query(hashed)
                .to_owned(),
        );
        let mut page = Query::select();
        page.columns(["local_id", "item_id", "query_sort_key_0"].map(Alias::new))
            .from_as(Alias::new(SHUFFLED), Alias::new("s"))
            .order_by(
                (Alias::new("s"), Alias::new("query_sort_key_0")),
                Order::Asc,
            )
            .order_by((Alias::new("s"), Alias::new("item_id")), Order::Asc)
            .limit(u64::from(request.limit) + 1);
        if let Some(cursor) = &cursor {
            page.cond_where(ordering::shuffle_boundary(
                col("s", "query_sort_key_0"),
                col("s", "item_id"),
                cursor,
            )?);
        }
        page
    } else {
        // Order and limit directly over the narrow MATCHED relation instead of
        // rejoining weft_item on (space_id, item_id), which lets PostgreSQL
        // choose a Merge Join scanning the entire weft_item_natural index for
        // sparse types under generic or misestimated plans.
        let mut page = Query::select();
        page.columns(["local_id", "item_id"].map(|name| (Alias::new("i"), Alias::new(name))))
            .from_as(Alias::new(MATCHED), Alias::new("i"))
            .order_by((Alias::new("i"), Alias::new("item_id")), Order::Asc)
            .limit(u64::from(request.limit) + 1);
        ordering::apply(input, &mut page, key, query, backend, cursor.as_ref(), true)?;
        page
    };
    let mut selected = CommonTableExpression::new();
    selected
        .table_name(Alias::new(PAGE))
        .materialized(true)
        .query(page);
    with.cte(selected);

    let count = Query::select()
        .expr_as(Expr::col(Asterisk).count(), Alias::new("query_total"))
        .from(Alias::new(MATCHED))
        .to_owned();
    // An aggregate always emits one row. LEFT JOIN keeps its total even when
    // this continuation, or the complete matching set, is empty.
    // Item lookup happens only after the narrow limit+1 page via local_id PK.
    let mut select = Query::select();
    select
        .column((Alias::new("p"), Alias::new("local_id")))
        .column((Alias::new("p"), Alias::new("item_id")));
    for index in 0..query.order.len() {
        select.column((
            Alias::new("p"),
            Alias::new(format!("query_sort_key_{index}")),
        ));
    }
    for column in [
        "kind",
        "types",
        "title",
        "file_hash",
        "file_size",
        "media_type",
        "alive",
        "properties",
    ] {
        select.column((Alias::new("i"), Alias::new(column)));
    }
    select
        .column((Alias::new("n"), Alias::new("query_total")))
        .from_subquery(count, Alias::new("n"))
        .join_as(
            JoinType::LeftJoin,
            Alias::new(PAGE),
            Alias::new("p"),
            Expr::Constant(true.into()),
        )
        .join(
            JoinType::LeftJoin,
            input.table_as(QueryTable::Item, "i"),
            input
                .scope(key, "i")
                .add(col("i", "local_id").eq(col("p", "local_id")))
                .add(col("i", "alive").eq(Expr::Constant(true.into()))),
        )
        .with_cte(with);
    // A subquery's ordering alone is not an outer SELECT ordering guarantee.
    for (index, order) in query.order.iter().enumerate() {
        let key = col("p", &format!("query_sort_key_{index}"));
        let direction = match order {
            ItemQueryOrder::Title { direction } => *direction,
            ItemQueryOrder::Time { direction, .. } => {
                select.order_by_expr(
                    Expr::case(key.clone().is_null(), 1_i32)
                        .finally(0_i32)
                        .into(),
                    Order::Asc,
                );
                *direction
            }
            ItemQueryOrder::Shuffle { .. } => ItemSortDirection::Asc,
        };
        select.order_by_expr(key, direction.sql_order());
    }
    select.order_by((Alias::new("p"), Alias::new("item_id")), Order::Asc);
    require_bindings(backend, &select)?;
    Ok((select, binding))
}

pub(super) async fn item_query_page_tx(
    tx: DatabaseTransaction,
    key: &ItemSpaceKey,
    request: &ItemQueryPageRequest,
    query: &ItemQuery,
) -> ItemResult<ItemQueryPage> {
    let result = async {
        enable_postgres_custom_plan(&tx).await?;
        let input = QuerySource::resolve_for_query(&tx, key, query).await?;
        graph_schema::require_value_indexes(&tx, key, query, &input).await?;
        let (select, binding) = selection(&input, key, request, query, tx.get_database_backend())?;
        let rows = db!(tx.query_all(&select))?;
        let total = u64::try_from(
            rows.first()
                .ok_or(ItemError::Schema)?
                .try_get::<i64>("", "query_total")?,
        )
        .map_err(|_| ItemError::Schema)?;
        let mut real = Vec::with_capacity(rows.len());
        for row in rows {
            if row.try_get::<Option<i64>>("", "local_id")?.is_some() {
                real.push(row);
            }
        }
        let has_more = real.len() > request.limit as usize;
        real.truncate(request.limit as usize);
        let mut page = ItemList {
            entries: Vec::with_capacity(real.len()),
            through: request.after.clone(),
            has_more,
        };
        for row in &real {
            let entry = ItemEntry {
                item: queries::summary(row)?,
                edge: None,
            };
            page.entries.push(entry);
        }
        if let Some((row, entry)) = real.last().zip(page.entries.last()) {
            page.through = ordering::encode(&binding, query, row, entry)?;
        }
        let version = input.version().clone();
        let properties =
            super::super::property_reads::from_item_rows(version.clone(), &request.paths, &real)?;
        let result = ItemQueryPage {
            page,
            properties: properties.entries,
            total,
            version,
        };
        result.validate()?;
        Ok(result)
    }
    .await;
    queries::finish_read(tx, result).await
}

impl crate::ItemReadHandle {
    pub async fn item_query_page(
        &self,
        key: &ItemSpaceKey,
        request: &ItemQueryPageRequest,
    ) -> ItemResult<ItemQueryPage> {
        crdt::validate_key(key)?;
        request.validate()?;
        let query = request.query.normalized()?;
        let tx = self.item_query_snapshot().await?;
        item_query_page_tx(tx, key, request, &query).await
    }
}

impl Store {
    /// Query one node page, its requested properties and the exact full count.
    /// Admission, summaries and selected properties still use this read snapshot.
    pub async fn item_query_page(
        &self,
        key: &ItemSpaceKey,
        request: &ItemQueryPageRequest,
    ) -> ItemResult<ItemQueryPage> {
        crdt::validate_key(key)?;
        request.validate()?;
        let query = request.query.normalized()?;
        let tx = self.item_query_snapshot().await?;
        item_query_page_tx(tx, key, request, &query).await
    }
}
