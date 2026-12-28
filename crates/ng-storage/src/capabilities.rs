pub use ng_model::capabilities::*;

use super::schema::SchemaChange;

pub fn capability_for_schema_change(change: &SchemaChange) -> Capability {
    match change {
        SchemaChange::CreateTable { .. } => Capability::SchemaCreate,
        SchemaChange::AlterTable { .. } => Capability::SchemaAlter,
        SchemaChange::DropTable { .. } => Capability::SchemaDrop,
        SchemaChange::CreateIndex { .. } | SchemaChange::DropIndex { .. } => {
            Capability::SchemaAlter
        }
    }
}
