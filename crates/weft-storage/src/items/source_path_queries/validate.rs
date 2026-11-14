//! Reject raw excess before cloning recursive selections or serializing them.
use super::*;

pub(super) fn component(value: &str) -> ItemResult<()> {
    if value.is_empty() || matches!(value, "." | "..") || value.contains(['/', '\0']) {
        return Err(ItemError::InvalidPage);
    }
    Ok(())
}

pub(super) fn component_hash(value: &str) -> ItemResult<Vec<u8>> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(ItemError::InvalidPage);
    }
    Ok(blake3::Hash::from_hex(value)
        .map_err(|_| ItemError::InvalidPage)?
        .as_bytes()
        .to_vec())
}

impl ItemSourcePathPosition {
    pub fn validate(&self) -> ItemResult<()> {
        crdt::node_id(&self.namespace_id).map_err(|_| ItemError::InvalidPage)?;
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
    pub fn validate(&self) -> ItemResult<()> {
        for id in [
            &self.namespace_id,
            &self.source_id,
            &self.path_id,
            &self.edge_id,
        ] {
            crdt::node_id(id).map_err(|_| ItemError::InvalidPage)?;
        }
        Ok(())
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
    pub fn validate(&self) -> ItemResult<()> {
        if !(1..=MAX_ITEM_PAGE).contains(&self.limit) || self.after.len() > MAX_CURSOR {
            return Err(ItemError::InvalidPage);
        }
        let mut budget = selection_validate::Budget::default();
        budget.scope(&self.scope)?;
        if let ItemSelection::Dated { selection, .. } = &self.scope.selection {
            for field in selection
                .fields
                .iter()
                .chain(selection.constraints.iter().map(|c| &c.field))
            {
                if !matches!(
                    field.source,
                    DateSourceSelector::Unit | DateSourceSelector::Related { .. }
                ) {
                    return Err(ItemError::InvalidPage);
                }
            }
        }
        for group in &self.scope.groups {
            if let ItemGroupSelector::Property { source, .. } = &group.selector {
                if !matches!(
                    source,
                    DateSourceSelector::Unit | DateSourceSelector::Related { .. }
                ) {
                    return Err(ItemError::InvalidPage);
                }
            }
        }
        budget.steps(&self.source_steps)?;
        // These fixed joins count against the same raw relation budget.
        for relation in [
            &self.namespace_relation,
            &self.path_relation,
            &self.file_relation,
        ] {
            budget.steps(&[step(relation)])?;
        }
        selection_validate::path(&self.path)?;
        self.expected.validate()?;
        if let Some(position) = &self.position {
            position.validate()?;
        }
        if let Some(identity) = &self.identity {
            match identity {
                ItemSourceChildIdentity::Namespace { namespace_id } => {
                    crdt::node_id(namespace_id).map_err(|_| ItemError::InvalidPage)?;
                    if self.position.is_some() {
                        return Err(ItemError::InvalidPage);
                    }
                }
                ItemSourceChildIdentity::Directory { position } => {
                    position.validate()?;
                    if self.position.is_none() || position.components.is_empty() {
                        return Err(ItemError::InvalidPage);
                    }
                }
                ItemSourceChildIdentity::DirectoryHash {
                    value_hash,
                    component_path,
                } => {
                    component_hash(value_hash)?;
                    selection_validate::path(component_path)?;
                    if self.position.is_none()
                        || self.limit != MAX_ITEM_PAGE
                        || !self.after.is_empty()
                    {
                        return Err(ItemError::InvalidPage);
                    }
                }
                ItemSourceChildIdentity::DirectoryPrefix {
                    value_prefix,
                    component_path,
                } => {
                    // A nonempty raw prefix may itself be "." or "..";
                    // complete candidates still pass normal path validation.
                    if value_prefix.is_empty() || value_prefix.contains(['/', '\0']) {
                        return Err(ItemError::InvalidPage);
                    }
                    selection_validate::path(component_path)?;
                    if self.position.is_none()
                        || self.limit != MAX_ITEM_PAGE
                        || !self.after.is_empty()
                    {
                        return Err(ItemError::InvalidPage);
                    }
                }
                ItemSourceChildIdentity::File { identity } => {
                    identity.validate()?;
                    if self.position.is_none() {
                        return Err(ItemError::InvalidPage);
                    }
                }
                ItemSourceChildIdentity::Files {
                    source_predicate,
                    file_predicate,
                } => {
                    // Both trees share the selection/traversal request budget,
                    // before any clone, normalization or serialization.
                    budget.item(source_predicate)?;
                    budget.item(file_predicate)?;
                    if self.position.is_none()
                        || self.limit != MAX_ITEM_PAGE
                        || !self.after.is_empty()
                    {
                        return Err(ItemError::InvalidPage);
                    }
                }
            }
        }
        transport::bounded_json(self, MAX_ITEM_COMMAND_BYTES)?;
        selection_validate::steps(&self.source_steps)?;
        selection_validate::steps(&[
            step(&self.namespace_relation),
            step(&self.path_relation),
            step(&self.file_relation),
        ])?;
        if let Some(ItemSourceChildIdentity::Files {
            source_predicate,
            file_predicate,
        }) = &self.identity
        {
            predicate_query(source_predicate).normalized()?;
            predicate_query(file_predicate).normalized()?;
        }
        Ok(())
    }
}

pub(super) fn predicate_query(predicate: &ItemPredicate) -> ItemQuery {
    ItemQuery {
        scope: ItemQueryScope::All,
        predicate: predicate.clone(),
        order: vec![],
    }
}

pub(super) fn request(value: &ItemSourceChildrenRequest) -> ItemResult<ItemSourceChildrenRequest> {
    value.validate()?;
    let mut value = value.clone();
    value.source_steps = selection_validate::steps(&value.source_steps)?;
    if let Some(ItemSourceChildIdentity::Files {
        source_predicate,
        file_predicate,
    }) = &mut value.identity
    {
        *source_predicate = predicate_query(source_predicate).normalized()?.predicate;
        *file_predicate = predicate_query(file_predicate).normalized()?.predicate;
    }
    Ok(value)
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
                    crdt::node_id(&item.id).map_err(|_| ItemError::InvalidPage)?;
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
                    crdt::node_id(&item.id).map_err(|_| ItemError::InvalidPage)?;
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
