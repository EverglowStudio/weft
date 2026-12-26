//! Replicated Item definitions installed by a fixed, replayable command.
use super::{
    ApplyItems, DIRECTORY_RELATION, DIRECTORY_TYPE, ItemContentKind, ItemMutation,
    ItemPropertyDefinition, ItemPropertyMutation, ItemPropertyValue, ItemRef,
    ItemRelationDefinition, ItemSchemaCardinality, ItemSchemaValueType, ItemSpaceKey,
    ItemTypeDefinition, PROPERTY_SCHEMA_TYPE, RELATION_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
    TYPE_SCHEMA_TYPE,
};
use crate::ConnectError;
use std::collections::BTreeMap;

#[derive(serde::Serialize)]
#[serde(untagged)]
enum Declaration {
    Type(ItemTypeDefinition),
    Relation(ItemRelationDefinition),
    Property(ItemPropertyDefinition),
}

/// Declaration order and temporary IDs are part of the command's durable payload.
pub struct SchemaSet {
    command_id: &'static str,
    entries: Vec<(String, Declaration)>,
}

impl SchemaSet {
    pub fn new(command_id: &'static str) -> Self {
        Self {
            command_id,
            entries: Vec::new(),
        }
    }

    pub fn item_type(&mut self, name: &str) -> &mut Self {
        self.push(Declaration::Type(ItemTypeDefinition { name: name.into() }))
    }

    pub fn relation(
        &mut self,
        name: &str,
        source_types: &[&str],
        target_types: &[&str],
        cardinality: ItemSchemaCardinality,
    ) -> &mut Self {
        self.push(Declaration::Relation(ItemRelationDefinition {
            name: name.into(),
            source_types: source_types.iter().copied().map(String::from).collect(),
            target_types: target_types.iter().copied().map(String::from).collect(),
            cardinality,
        }))
    }

    pub fn property(
        &mut self,
        name: &str,
        value_type: ItemSchemaValueType,
        cardinality: ItemSchemaCardinality,
        value_index: bool,
    ) -> &mut Self {
        self.property_definition(ItemPropertyDefinition {
            name: name.into(),
            value_type,
            cardinality,
            value_index,
            ref_types: Vec::new(),
        })
    }

    pub fn property_definition(&mut self, property: ItemPropertyDefinition) -> &mut Self {
        self.push(Declaration::Property(property))
    }

    /// Declare a property with a caller-specified receipt key.
    pub fn named_property(&mut self, key: String, property: ItemPropertyDefinition) -> &mut Self {
        self.entries.push((key, Declaration::Property(property)));
        self
    }

    fn push(&mut self, declaration: Declaration) -> &mut Self {
        self.entries
            .push((format!("schema-{}", self.entries.len() * 2), declaration));
        self
    }

    pub fn command(&self, space: ItemSpaceKey) -> Result<ApplyItems, ConnectError> {
        Ok(ApplyItems {
            space,
            command_id: self.command_id.into(),
            expected_version: None,
            mutations: self.mutations()?,
        })
    }

    /// Predict receipt keys and Item IDs for this exact declaration without installing it.
    pub fn created_items(
        &self,
        space: ItemSpaceKey,
    ) -> Result<BTreeMap<String, String>, ConnectError> {
        self.command(space)?.schema_items().map_err(super::error)
    }

    pub fn mutations(&self) -> Result<Vec<ItemMutation>, ConnectError> {
        let mut mutations = Vec::with_capacity(self.entries.len() * 2);
        for (key, declaration) in &self.entries {
            let (schema_type, name) = match declaration {
                Declaration::Type(value) => (TYPE_SCHEMA_TYPE, &value.name),
                Declaration::Relation(value) => (RELATION_SCHEMA_TYPE, &value.name),
                Declaration::Property(value) => (PROPERTY_SCHEMA_TYPE, &value.name),
            };
            let value = serde_json::to_value(declaration)
                .map_err(|_| ConnectError::invalid_argument("invalid Item schema declaration"))?;
            mutations.push(ItemMutation::Create {
                temp_id: key.clone(),
                kind: ItemContentKind::Metadata,
                types: vec![schema_type.into()],
                title: name.clone(),
                properties: [(SCHEMA_DEFINITION_PROPERTY.into(), value.clone())].into(),
                file: None,
            });
            // The complete definition is one atomic register during replication.
            mutations.push(ItemMutation::EditProperties {
                item: ItemRef::Temp(key.clone()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SCHEMA_DEFINITION_PROPERTY.into(),
                    value: ItemPropertyValue::Atomic(value),
                }],
            });
        }
        Ok(mutations)
    }

    pub fn directories() -> Self {
        let mut schema = Self::new("weft:directory:schema:v1");
        schema.item_type(DIRECTORY_TYPE).relation(
            DIRECTORY_RELATION,
            &[DIRECTORY_TYPE],
            &[],
            ItemSchemaCardinality::Many,
        );
        schema
    }
}
