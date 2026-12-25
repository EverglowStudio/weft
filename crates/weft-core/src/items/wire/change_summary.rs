//! Wire conversion for read-only change summary pages.
use super::*;
use std::collections::BTreeSet;

fn encode_version(value: ItemReadVersion) -> pb::ItemReadVersion {
    pb::ItemReadVersion {
        epoch: value.epoch,
        change_head: value.change_head,
        ..Default::default()
    }
}

fn decode_version(
    value: pb::ItemReadVersion,
    invalid: fn() -> ConnectError,
) -> Result<ItemReadVersion, ConnectError> {
    let version = ItemReadVersion {
        epoch: value.epoch,
        change_head: value.change_head,
    };
    if version.epoch.is_empty() || version.validate().is_err() {
        return Err(invalid());
    }
    Ok(version)
}

fn invalid_version() -> ConnectError {
    error(ItemError::InvalidVersion)
}

pub fn change_summary_page(
    value: ItemChangeSummaryPageRequest,
) -> Result<pb::ItemChangeSummaryPageRequest, ConnectError> {
    value.validate()?;
    organization::checked(pb::ItemChangeSummaryPageRequest {
        space: Some(space(value.space)?).into(),
        from: Some(encode_version(value.from)).into(),
        expected: Some(encode_version(value.expected)).into(),
        through_change_head: value.through_change_head,
        include_multi: value.include_multi,
        skip_property_only_commits: value.skip_property_only_commits,
        ..Default::default()
    })
}

impl TryFrom<pb::ItemChangeSummaryPageRequest> for ItemChangeSummaryPageRequest {
    type Error = ConnectError;
    fn try_from(value: pb::ItemChangeSummaryPageRequest) -> Result<Self, Self::Error> {
        let request = Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            from: decode_version(
                value.from.into_option().ok_or_else(missing)?,
                invalid_version,
            )?,
            expected: decode_version(
                value.expected.into_option().ok_or_else(missing)?,
                invalid_version,
            )?,
            through_change_head: value.through_change_head,
            include_multi: value.include_multi,
            skip_property_only_commits: value.skip_property_only_commits,
        };
        request.validate()?;
        Ok(request)
    }
}

fn decode_string_set(values: Vec<String>) -> Result<BTreeSet<String>, ConnectError> {
    let len = values.len();
    let set: BTreeSet<String> = values.into_iter().collect();
    if set.len() != len {
        return Err(malformed());
    }
    Ok(set)
}

fn encode_summary(value: ItemChangeSummary) -> pb::ItemChangeSummary {
    pb::ItemChangeSummary {
        definitions_changed: value.definitions_changed,
        items_overflow: value.items_overflow,
        edges_overflow: value.edges_overflow,
        sets_overflow: value.sets_overflow,
        touched_types: value.touched_types.into_iter().collect(),
        membership_types: value.membership_types.into_iter().collect(),
        removed_membership_types: value.removed_membership_types.into_iter().collect(),
        removed_membership_types_unknown: value.removed_membership_types_unknown,
        untyped_membership: value.untyped_membership,
        lifecycle_membership: value.lifecycle_membership,
        title_types: value.title_types.into_iter().collect(),
        untyped_titles: value.untyped_titles,
        properties: value.properties.into_iter().collect(),
        property_paths: value
            .property_paths
            .into_iter()
            .map(|segments| pb::ItemPropertyPathSegments {
                segments,
                ..Default::default()
            })
            .collect(),
        relations: value.relations.into_iter().collect(),
        files_changed: value.files_changed,
        touched_item_ids: value.touched_item_ids.into_iter().collect(),
        created_item_ids: value.created_item_ids.into_iter().collect(),
        membership_item_ids: value.membership_item_ids.into_iter().collect(),
        title_item_ids: value.title_item_ids.into_iter().collect(),
        untyped_item_ids: value.untyped_item_ids.into_iter().collect(),
        file_item_ids: value.file_item_ids.into_iter().collect(),
        edge_endpoint_ids: value.edge_endpoint_ids.into_iter().collect(),
        existing_edges_changed: value.existing_edges_changed,
        edge_reparented: value.edge_reparented,
        added_edges: value
            .added_edges
            .into_iter()
            .map(|edge| pb::AddedItemRelation {
                relation: edge.relation,
                parent: edge.parent,
                child: edge.child,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

fn decode_summary(value: pb::ItemChangeSummary) -> Result<ItemChangeSummary, ConnectError> {
    let paths_len = value.property_paths.len();
    let mut property_paths = BTreeSet::new();
    for path in value.property_paths {
        if path.segments.is_empty() || !property_paths.insert(path.segments) {
            return Err(malformed());
        }
    }
    if property_paths.len() != paths_len {
        return Err(malformed());
    }
    let edges_len = value.added_edges.len();
    let mut added_edges = BTreeSet::new();
    for edge in value.added_edges {
        if edge.relation.is_empty()
            || edge.parent.is_empty()
            || edge.child.is_empty()
            || !added_edges.insert(AddedItemRelation {
                relation: edge.relation,
                parent: edge.parent,
                child: edge.child,
            })
        {
            return Err(malformed());
        }
    }
    if added_edges.len() != edges_len {
        return Err(malformed());
    }
    Ok(ItemChangeSummary {
        definitions_changed: value.definitions_changed,
        items_overflow: value.items_overflow,
        edges_overflow: value.edges_overflow,
        sets_overflow: value.sets_overflow,
        touched_types: decode_string_set(value.touched_types)?,
        membership_types: decode_string_set(value.membership_types)?,
        removed_membership_types: decode_string_set(value.removed_membership_types)?,
        removed_membership_types_unknown: value.removed_membership_types_unknown,
        untyped_membership: value.untyped_membership,
        lifecycle_membership: value.lifecycle_membership,
        title_types: decode_string_set(value.title_types)?,
        untyped_titles: value.untyped_titles,
        properties: decode_string_set(value.properties)?,
        property_paths,
        relations: decode_string_set(value.relations)?,
        files_changed: value.files_changed,
        touched_item_ids: decode_string_set(value.touched_item_ids)?,
        created_item_ids: decode_string_set(value.created_item_ids)?,
        membership_item_ids: decode_string_set(value.membership_item_ids)?,
        title_item_ids: decode_string_set(value.title_item_ids)?,
        untyped_item_ids: decode_string_set(value.untyped_item_ids)?,
        file_item_ids: decode_string_set(value.file_item_ids)?,
        edge_endpoint_ids: decode_string_set(value.edge_endpoint_ids)?,
        existing_edges_changed: value.existing_edges_changed,
        edge_reparented: value.edge_reparented,
        added_edges,
    })
}

impl TryFrom<ItemChangeSummaryPageResponse> for pb::ItemChangeSummaryPageResponse {
    type Error = ConnectError;
    fn try_from(value: ItemChangeSummaryPageResponse) -> Result<Self, Self::Error> {
        if value.available != value.through.is_some() || value.available != value.summary.is_some()
        {
            return Err(malformed());
        }
        organization::checked(Self {
            available: value.available,
            through: value.through.map(encode_version).into(),
            summary: value.summary.map(encode_summary).into(),
            ..Default::default()
        })
    }
}

impl TryFrom<pb::ItemChangeSummaryPageResponse> for ItemChangeSummaryPageResponse {
    type Error = ConnectError;
    fn try_from(value: pb::ItemChangeSummaryPageResponse) -> Result<Self, Self::Error> {
        let value = organization::checked(value).map_err(|_| malformed())?;
        if !value.available {
            if value.through.is_set() || value.summary.is_set() {
                return Err(malformed());
            }
            return Ok(Self {
                available: false,
                through: None,
                summary: None,
            });
        }
        let through = decode_version(
            value.through.into_option().ok_or_else(malformed)?,
            malformed,
        )?;
        let summary = decode_summary(value.summary.into_option().ok_or_else(malformed)?)?;
        Ok(Self {
            available: true,
            through: Some(through),
            summary: Some(summary),
        })
    }
}
