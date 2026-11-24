//! Reject raw excess before cloning recursive selections or serializing them.
use super::*;

pub(super) fn valid_id(id: &str) -> ItemResult<()> {
    crdt::node_id(id)
        .map(drop)
        .map_err(|_| ItemError::InvalidPage)
}

pub(super) fn component(value: &str) -> ItemResult<()> {
    if value.is_empty() || matches!(value, "." | "..") || value.contains(['/', '\0']) {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

pub(super) fn component_hash(value: &str) -> ItemResult<Vec<u8>> {
    if value.len() != 64 {
        return Err(ItemError::InvalidPage);
    }
    query_dsl::unhex(value)
}

impl ItemSourcePathPosition {
    pub fn validate(&self) -> ItemResult<()> {
        valid_id(&self.namespace_id)?;
        if self.components.len() > MAX_ITEM_SOURCE_PATH_DEPTH {
            return Err(ItemError::InvalidPage);
        }
        for value in &self.components {
            component(value)?;
        }
        Ok(())
    }
}

impl ItemSourceFileIdentity {
    pub(super) fn ids(&self) -> [(&str, &str); 4] {
        [
            ("namespace_id", &self.namespace_id),
            ("source_id", &self.source_id),
            ("path_id", &self.path_id),
            ("edge_id", &self.edge_id),
        ]
    }
    pub fn validate(&self) -> ItemResult<()> {
        self.ids().iter().try_for_each(|(_, id)| valid_id(id))
    }
}

pub(super) fn step(relation: &str) -> DateRelationStep {
    DateRelationStep {
        relation: relation.to_owned(),
        direction: ItemRelationDirection::Outgoing,
        edge_predicate: ItemEdgePredicate::default(),
        target_predicate: ItemPredicate::default(),
    }
}

impl ItemSourceChildrenRequest {
    pub(super) fn full_lookup(&self) -> bool {
        matches!(
            self.identity,
            Some(
                Identity::DirectoryHash { .. }
                    | Identity::DirectoryPrefix { .. }
                    | Identity::Files { .. }
            )
        )
    }

    pub(super) fn component_path(&self) -> Option<&[String]> {
        match &self.identity {
            Some(
                Identity::DirectoryPrefix { component_path, .. }
                | Identity::DirectoryHash { component_path, .. },
            ) => Some(component_path),
            _ => None,
        }
    }

    fn validate_raw(&self) -> ItemResult<()> {
        if !(1..=MAX_ITEM_PAGE).contains(&self.limit) || self.after.len() > MAX_CURSOR {
            return Err(ItemError::InvalidPage);
        }
        let mut budget = selection_validate::Budget::default();
        budget.scope(&self.scope)?;
        if let ItemSelection::Dated { selection, .. } = &self.scope.selection
            && selection
                .all_fields()
                .any(|field| field.source.traversal().is_none())
        {
            return Err(ItemError::InvalidPage);
        }
        if self
            .scope
            .groups
            .iter()
            .any(|group| group.selector.traversal().is_none())
        {
            return Err(ItemError::InvalidPage);
        }
        budget.steps(&self.source_steps)?;
        let fixed = [
            &self.namespace_relation,
            &self.path_relation,
            &self.file_relation,
        ]
        .map(|name| step(name));
        budget.steps(&fixed)?;
        selection_validate::path(&self.path)?;
        self.expected.validate()?;
        if let Some(position) = &self.position {
            position.validate()?;
        }
        if let Some(identity) = &self.identity {
            if self.position.is_none() != matches!(identity, Identity::Namespace { .. })
                || (self.full_lookup() && (self.limit != MAX_ITEM_PAGE || !self.after.is_empty()))
            {
                return Err(ItemError::InvalidPage);
            }
            if let Some(path) = self.component_path() {
                selection_validate::path(path)?;
            }
            match identity {
                Identity::Namespace { namespace_id } => {
                    valid_id(namespace_id)?;
                }
                Identity::Directory { position } => {
                    position.validate()?;
                    if position.components.is_empty() {
                        return Err(ItemError::InvalidPage);
                    }
                }
                Identity::DirectoryHash { value_hash, .. } => {
                    component_hash(value_hash)?;
                }
                Identity::DirectoryPrefix { value_prefix, .. } => {
                    // "." and ".." can be prefixes of valid complete components.
                    if value_prefix.is_empty() || value_prefix.contains(['/', '\0']) {
                        return Err(ItemError::InvalidPage);
                    }
                }
                Identity::File { identity } => identity.validate()?,
                Identity::Files {
                    source_predicate,
                    file_predicate,
                } => {
                    budget.item(source_predicate)?;
                    budget.item(file_predicate)?;
                }
            }
        }
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        selection_validate::steps(&fixed)?;
        Ok(())
    }

    pub fn validate(&self) -> ItemResult<()> {
        self.normalized().map(drop)
    }

    pub(super) fn normalized(&self) -> ItemResult<Self> {
        self.validate_raw()?;
        let mut value = self.clone();
        value.source_steps = selection_validate::steps(&self.source_steps)?;
        if let Some(Identity::Files {
            source_predicate,
            file_predicate,
        }) = &mut value.identity
        {
            *source_predicate = selection_validate::predicate(source_predicate)?;
            *file_predicate = selection_validate::predicate(file_predicate)?;
        }
        Ok(value)
    }
}

pub(super) fn predicate_query(predicate: &ItemPredicate) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: predicate.clone(),
        order: vec![],
    }
}

impl ItemSourceChildrenPage {
    pub fn validate(&self) -> ItemResult<()> {
        self.version.validate()?;
        if self.entries.len() > MAX_ITEM_PAGE as usize || self.through.len() > MAX_CURSOR {
            return Err(ItemError::InvalidPage);
        }
        for entry in &self.entries {
            match entry {
                ItemSourceChild::Namespace { item } => {
                    valid_id(&item.id)?;
                    if !item.alive {
                        return Err(ItemError::InvalidPage);
                    }
                }
                ItemSourceChild::Directory { position } => {
                    position.validate()?;
                    if position.components.is_empty() {
                        return Err(ItemError::InvalidPage);
                    }
                }
                ItemSourceChild::File {
                    identity,
                    component: name,
                    item,
                    edge,
                } => {
                    identity.validate()?;
                    component(name)?;
                    valid_id(&item.id)?;
                    if item.kind != ItemContentKind::File
                        || item.file.is_none()
                        || !item.alive
                        || edge.id != identity.edge_id
                        || edge.parent != identity.path_id
                        || edge.child != item.id
                        || !edge.alive
                        || !edge.visible
                    {
                        return Err(ItemError::InvalidPage);
                    }
                }
            }
        }
        transport::bounded_json(self, MAX_ITEM_PAGE_BYTES)?;
        Ok(())
    }
}
