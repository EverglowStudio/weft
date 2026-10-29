//! Metadata queries use the same typed command representation and bounded Connect transport.
use super::*;

pub fn query(value: QueryItems) -> Result<pb::QueryRequest, ConnectError> {
    let query_json = serde_json::to_string(&value.query.normalized().map_err(error)?)
        .map_err(|_| error(ItemError::InvalidPage))?;
    if query_json.len() > MAX_ITEM_COMMAND_BYTES {
        return Err(error(ItemError::Capacity));
    }
    organization::checked(pb::QueryRequest {
        space: Some(space(value.space)?).into(),
        query_json,
        after: value.after,
        limit: value.limit,
        ..Default::default()
    })
}
impl TryFrom<pb::QueryRequest> for QueryItems {
    type Error = ConnectError;
    fn try_from(value: pb::QueryRequest) -> Result<Self, Self::Error> {
        if value.query_json.len() > MAX_ITEM_COMMAND_BYTES {
            return Err(error(ItemError::Capacity));
        }
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            query: serde_json::from_str::<ItemQuery>(&value.query_json)
                .map_err(|_| error(ItemError::InvalidPage))?
                .normalized()
                .map_err(error)?,
            after: value.after,
            limit: value.limit,
        })
    }
}

pub fn schema_issues(value: PageItemSchemaIssues) -> Result<pb::SchemaIssuesRequest, ConnectError> {
    Ok(pb::SchemaIssuesRequest {
        space: Some(space(value.space)?).into(),
        after: value.after,
        limit: value.limit,
        ..Default::default()
    })
}

impl TryFrom<pb::SchemaIssuesRequest> for PageItemSchemaIssues {
    type Error = ConnectError;
    fn try_from(value: pb::SchemaIssuesRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            space: value.space.into_option().ok_or_else(missing)?.try_into()?,
            after: value.after,
            limit: value.limit,
        })
    }
}

impl TryFrom<ItemSchemaIssueList> for pb::SchemaIssueList {
    type Error = ConnectError;
    fn try_from(value: ItemSchemaIssueList) -> Result<Self, Self::Error> {
        organization::checked(Self {
            entries: value.entries.into_iter().map(issue).collect(),
            through: value.through,
            has_more: value.has_more,
            ..Default::default()
        })
    }
}

impl TryFrom<pb::SchemaIssueList> for ItemSchemaIssueList {
    type Error = ConnectError;
    fn try_from(value: pb::SchemaIssueList) -> Result<Self, Self::Error> {
        if value.entries.len() > MAX_ITEM_PAGE as usize {
            return Err(malformed());
        }
        Ok(Self {
            entries: value
                .entries
                .into_iter()
                .map(from_issue)
                .collect::<Result<_, _>>()?,
            through: value.through,
            has_more: value.has_more,
        })
    }
}

fn issue(value: ItemSchemaIssue) -> pb::SchemaIssue {
    use pb::schema_issue::Subject;
    pb::SchemaIssue {
        subject: Some(match value.subject {
            ItemGraphRef::Item(id) => Subject::ItemId(id),
            ItemGraphRef::Edge(id) => Subject::EdgeId(id),
        }),
        schema_id: value.schema_id,
        code: match value.code {
            ItemSchemaIssueCode::MissingDefinition => "missing_definition",
            ItemSchemaIssueCode::DuplicateDefinition => "duplicate_definition",
            ItemSchemaIssueCode::InvalidDefinition => "invalid_definition",
            ItemSchemaIssueCode::ValueType => "value_type",
            ItemSchemaIssueCode::Cardinality => "cardinality",
            ItemSchemaIssueCode::MissingReference => "missing_reference",
            ItemSchemaIssueCode::ReferenceTypes => "reference_types",
            ItemSchemaIssueCode::SourceTypes => "source_types",
            ItemSchemaIssueCode::TargetTypes => "target_types",
        }
        .into(),
        ..Default::default()
    }
}

fn from_issue(value: pb::SchemaIssue) -> Result<ItemSchemaIssue, ConnectError> {
    use pb::schema_issue::Subject;
    let subject = match value.subject.ok_or_else(malformed)? {
        Subject::ItemId(id) => ItemGraphRef::Item(id),
        Subject::EdgeId(id) => ItemGraphRef::Edge(id),
    };
    let code = match value.code.as_str() {
        "missing_definition" => ItemSchemaIssueCode::MissingDefinition,
        "duplicate_definition" => ItemSchemaIssueCode::DuplicateDefinition,
        "invalid_definition" => ItemSchemaIssueCode::InvalidDefinition,
        "value_type" => ItemSchemaIssueCode::ValueType,
        "cardinality" => ItemSchemaIssueCode::Cardinality,
        "missing_reference" => ItemSchemaIssueCode::MissingReference,
        "reference_types" => ItemSchemaIssueCode::ReferenceTypes,
        "source_types" => ItemSchemaIssueCode::SourceTypes,
        "target_types" => ItemSchemaIssueCode::TargetTypes,
        _ => return Err(malformed()),
    };
    Ok(ItemSchemaIssue {
        subject,
        schema_id: value.schema_id,
        code,
    })
}
