//! Indexed component/namespace candidates precede known-unit qualification.
use super::*;

pub(super) struct Witnesses<'a> {
    pub input: &'a QuerySource,
    pub key: &'a ItemSpaceKey,
    pub request: &'a ItemSourceChildrenRequest,
}

impl Witnesses<'_> {
    pub(super) fn graph(&self) -> query_dsl::Graph<'_> {
        query_dsl::Graph::new(
            self.input,
            self.key,
            self.input.backend() == DbBackend::Sqlite,
        )
    }
    fn source(&self) -> String {
        format!("source_path_t{}", self.request.source_steps.len() - 1)
    }

    fn namespace_edge(&self, namespace: Expr) -> Cond {
        self.graph()
            .relation("namespace_e0", &self.request.namespace_relation)
            .add(col("namespace_e0", "child_key").eq(namespace))
    }

    /// A hash-only name has no selective Source fact. Its exact File candidates
    /// narrow Source IDs through the two reverse adjacencies before namespace and
    /// selection qualification. This never replaces the bound File predicate.
    fn file_hash_sources(&self, file_predicate: &ItemPredicate) -> ItemResult<SelectStatement> {
        let mut files = graph_queries::eligible_item_select(
            self.input,
            self.key,
            &validate::predicate_query(file_predicate),
        )?;
        files.clear_selects().expr(col("i", "local_id"));
        let mut owners = Query::select();
        owners
            .column(("filename_source_edge", "parent_key"))
            .from_subquery(files, "filename_files");
        let graph = self.graph();
        graph.edge(
            &mut owners,
            "filename_file_edge",
            &self.request.file_relation,
            "child_key",
            col("filename_files", "local_id"),
        );
        graph.item(
            &mut owners,
            "filename_path",
            "local_id",
            col("filename_file_edge", "parent_key"),
        );
        graph.edge(
            &mut owners,
            "filename_source_edge",
            &self.request.path_relation,
            "child_key",
            col("filename_path", "local_id"),
        );
        Ok(owners)
    }

    /// A hash miss performs no selected-unit work. Otherwise the parents index
    /// starts with one namespace, then each Source is qualified in a correlated
    /// EXISTS. Every table still comes from the same current/retained QuerySource.
    pub(super) fn sources(
        &self,
        namespace: Expr,
        components: &[Vec<u8>],
    ) -> ItemResult<SelectStatement> {
        let input = self.input;
        let key = self.key;
        let request = self.request;
        let backend = self.input.backend();

        let source = self.source();
        let graph = self.graph();
        let mut query = Query::select();
        if let Some(Identity::DirectoryHash { component_path, .. }) = &request.identity {
            query
                .from(input.table_as(QueryTable::String, "component_value"))
                .cond_where(input.scope(key, "component_value"))
                .and_where(graph.value_path("component_value", component_path)?)
                .and_where(
                    col("component_value", "value_key").is_in(
                        components
                            .iter()
                            .map(|value| value[..value.len().min(64)].to_vec()),
                    ),
                )
                .and_where(
                    eav::text_bytes(backend, "component_value").is_in(components.iter().cloned()),
                )
                .and_where(col("component_value", "owner_kind").eq(Expr::Constant(
                    physical_keys::OwnerKind::Item.as_i64().into(),
                )));
            graph.item(
                &mut query,
                &source,
                "local_id",
                col("component_value", "owner_key"),
            );
        } else if let Some(Identity::Files {
            source_predicate,
            file_predicate,
        }) = &request.identity
        {
            let mut eligible = graph_queries::eligible_item_select(
                input,
                key,
                &validate::predicate_query(source_predicate),
            )?;
            if graph_queries::predicates::has_file_hash(file_predicate) {
                eligible.and_where(
                    col("i", "local_id").in_subquery(self.file_hash_sources(file_predicate)?),
                );
            }
            query.from_subquery(eligible, "source_matches");
            graph.item(
                &mut query,
                &source,
                "item_id",
                col("source_matches", "item_id"),
            );
        } else if let Some(Identity::File { identity }) = &request.identity {
            query
                .from(input.table_as(QueryTable::Item, &source))
                .cond_where(graph.live(&source))
                .and_where(
                    col(&source, "item_id").eq(physical_keys::uuid_bytes(&identity.source_id)?),
                );
        }
        let namespace_edge = self.namespace_edge(namespace);
        let source_first = matches!(
            request.identity,
            Some(Identity::DirectoryHash { .. } | Identity::Files { .. } | Identity::File { .. })
        );
        if source_first {
            graph.join(
                &mut query,
                QueryTable::Edge,
                "namespace_e0",
                namespace_edge.add(col("namespace_e0", "parent_key").eq(col(&source, "local_id"))),
            );
        } else {
            query
                .from(input.table_as(QueryTable::Edge, "namespace_e0"))
                .cond_where(namespace_edge);
            graph.item(
                &mut query,
                &source,
                "local_id",
                col("namespace_e0", "parent_key"),
            );
        }

        let join_string =
            |q: &mut SelectStatement, alias: &str, path: &[String]| -> ItemResult<()> {
                graph.join(
                    q,
                    QueryTable::String,
                    alias,
                    input
                        .owner_match(alias, &OwnerRef::item(&source))
                        .add(graph.value_path(alias, path)?),
                );
                Ok(())
            };
        if let Some(Identity::DirectoryPrefix { component_path, .. }) = &request.identity {
            join_string(&mut query, "component_value", component_path)?;
        }
        let namespace = "namespace_t0";
        let exists = graph
            .rows(QueryTable::Item, namespace)
            .expr(Expr::val(1_i32))
            .and_where(col(namespace, "local_id").eq(col("namespace_e0", "child_key")))
            .take();
        query.and_where(Expr::exists(exists));
        join_string(&mut query, "path_value", &request.path)?;
        // Conflicting scalar entries cannot describe one exact path.
        let other = Query::select()
            .expr(Expr::val(1_i32))
            .from(query_dsl::scalars(input, "other_path"))
            .cond_where(input.owner_match("other_path", &OwnerRef::item(&source)))
            .and_where(col("other_path", "path_id").eq(col("path_value", "path_id")))
            .and_where(
                col("other_path", "value_kind")
                    .ne("string")
                    .or(col("other_path", "value_data").ne(eav::text_bytes(backend, "path_value"))),
            )
            .to_owned();
        query
            .and_where(Expr::exists(other).not())
            .cond_where(bytes::valid(
                eav::text_bytes(backend, "path_value"),
                backend,
            )?);
        let prefix = request
            .position
            .as_ref()
            .filter(|p| !p.components.is_empty())
            .map(|p| format!("{}/", p.components.join("/")))
            .unwrap_or_default();
        bytes::prefix(&mut query, &prefix, backend)?;
        let start = i32::try_from(prefix.len() + 1).map_err(|_| ItemError::Capacity)?;
        let tail = bytes::slice(
            eav::text_bytes(backend, "path_value"),
            Expr::val(start),
            None,
        );
        if matches!(request.identity, Some(Identity::Files { .. })) {
            let (_, separator) = bytes::component(tail.clone(), backend)?;
            query.and_where(separator.eq(0_i32));
        }
        if matches!(
            request.identity,
            Some(Identity::DirectoryHash { .. } | Identity::DirectoryPrefix { .. })
        ) {
            let (component, separator) = bytes::component(tail.clone(), backend)?;
            query.and_where(separator.gt(0_i32)).and_where(
                component
                    .clone()
                    .eq(eav::text_bytes(backend, "component_value")),
            );
            if let Some(Identity::DirectoryPrefix { value_prefix, .. }) = &request.identity {
                let length = i32::try_from(value_prefix.len()).map_err(|_| ItemError::Capacity)?;
                query.and_where(
                    bytes::slice(component, Expr::val(1_i32), Some(Expr::val(length)))
                        .eq(value_prefix.as_bytes().to_vec()),
                );
            }
        }

        query
            .expr_as(col("namespace_e0", "child_id"), "namespace_id")
            .expr_as(col(&source, "item_id"), "witness_source")
            .expr_as(tail, "tail");
        Ok(query)
    }

    /// This relation is always inlined behind a known candidate Source UUID.
    /// Reusing its definition keeps date/group predicates and their bindings once.
    pub(super) fn qualified_sources(&self, plan: &plan::Plan) -> ItemResult<SelectStatement> {
        let source = self.source();
        Ok(self
            .graph()
            .rows(QueryTable::Item, &source)
            .columns(["item_id", "local_id"].map(|name| (Alias::new(&source), name)))
            .and_where(self.qualifies(plan, &source)?)
            .take())
    }

    fn has_file(&self, id: Expr) -> ItemResult<Expr> {
        let mut file = self.graph().rows(QueryTable::Item, "namespace_source");
        file.expr(Expr::val(1_i32))
            .and_where(col("namespace_source", "item_id").eq(id));
        self.follow_file(&mut file, "namespace_source")?;
        Ok(Expr::exists(file))
    }

    pub(super) fn live_sources(&self) -> ItemResult<SelectStatement> {
        Ok(field("source_qualified", "item_id")
            .and_where(self.has_file(col("source_qualified", "item_id"))?)
            .take())
    }

    pub(super) fn files(&self) -> ItemResult<SelectStatement> {
        let mut query = Query::select();
        query
            .from_as("source_child_candidates", "c")
            .and_where(col("c", "child_kind").eq(2_i32));
        let known = col("source_qualified", "item_id").eq(col("c", "witness_source"));
        if self.input.backend() == DbBackend::Sqlite {
            query.cross_join("source_qualified").and_where(known);
        } else {
            query.join(JoinType::InnerJoin, "source_qualified", known);
        }
        let (path, edge) = self.follow_file(&mut query, "source_qualified")?;
        query
            .distinct()
            .columns(["component", "child_kind", "namespace_id"].map(|column| ("c", column)))
            .expr_as(col("c", "witness_source"), "source_id")
            .expr_as(col(&path, "item_id"), "path_id")
            .expr_as(col(&edge, "edge_id"), "edge_id")
            .expr_as(col("c", "witness_source"), "anchor_source");
        Ok(query)
    }

    fn namespace_sources(&self, plan: &plan::Plan, namespace: Expr) -> ItemResult<SelectStatement> {
        let mut query = self.sources(namespace, &[])?;
        let source = self.source();
        query
            .and_where(self.qualifies(plan, &source)?)
            .and_where(self.has_file(col(&source, "item_id"))?);
        Ok(query)
    }

    fn follow_file(
        &self,
        query: &mut SelectStatement,
        source: &str,
    ) -> ItemResult<(String, String)> {
        let request = self.request;
        let (path, _) = self.graph().follow(
            query,
            source,
            &[validate::step(&request.path_relation)],
            "path",
        )?;
        let (file, edge) = self.graph().follow(
            query,
            &path,
            &[validate::step(&request.file_relation)],
            "file",
        )?;
        query.and_where(col(&file, "kind").eq("file"));
        if let Some(Identity::Files { file_predicate, .. }) = &request.identity {
            query.cond_where(self.graph().predicate(&file, file_predicate)?);
        }
        if let Some(Identity::File { identity }) = &request.identity {
            query
                .and_where(col(&path, "item_id").eq(physical_keys::uuid_bytes(&identity.path_id)?))
                .and_where(col(&edge, "edge_id").eq(physical_keys::uuid_bytes(&identity.edge_id)?));
        }
        Ok((path, edge))
    }

    pub(super) fn namespace_ids(&self, relation: Option<i64>) -> ItemResult<SelectStatement> {
        let input = self.input;
        let key = self.key;
        // Deduplicate only the matching relation. Keeping DISTINCT outside this
        // materialized range prevents SQLite from walking the reverse index in child
        // order over every unrelated relation to avoid a temporary DISTINCT B-tree.
        let mut matches = Query::select();
        matches
            .expr_as(col("namespace_endpoint", "child_key"), "namespace_key")
            .cond_where(input.scope(key, "namespace_endpoint"))
            .and_where(col("namespace_endpoint", "relation_id").eq(Expr::Constant(relation.into())))
            .and_where(col("namespace_endpoint", "alive").eq(true));
        if let Some(Identity::Namespace { namespace_id }) = &self.request.identity {
            matches.and_where(
                col("namespace_endpoint", "child_key").eq(physical_keys::item_key(
                    input.space(key),
                    physical_keys::uuid_bytes(namespace_id)?,
                )),
            );
        }
        let matches = input.indexed_select(QueryTable::Edge, "namespace_endpoint", matches);
        let relation = plan::cte("namespace_matches", matches)
            .materialized(true)
            .to_owned();
        Ok(Query::select()
            .distinct()
            .column("namespace_key")
            .from("namespace_matches")
            .with_cte(WithClause::new().cte(relation).to_owned())
            .to_owned())
    }

    pub(super) fn namespaces(&self, plan: &plan::Plan) -> ItemResult<SelectStatement> {
        let mut anchor = self.namespace_sources(plan, col("namespace_item", "local_id"))?;
        // Only Source UUID is reduced. Paths/Files establish existence and cannot
        // multiply namespace rows or feed a global witness ROW_NUMBER partition.
        anchor
            .clear_selects()
            .expr(col(&self.source(), "item_id"))
            .order_by_expr(col(&self.source(), "item_id"), Order::Asc)
            .limit(1);
        let mut query = Query::select();
        query.from_as("source_namespace_ids", "n");
        self.graph().item(
            &mut query,
            "namespace_item",
            "local_id",
            col("n", "namespace_key"),
        );
        query
            .expr_as(col("namespace_item", "item_id"), "namespace_id")
            .expr_as(Expr::val(0_i32), "child_kind")
            .expr_as(
                bytes::text(col("namespace_item", "title"), self.input.backend())?,
                "component",
            )
            .expr_as(Expr::from(anchor), "witness_source");
        Ok(query)
    }
}
