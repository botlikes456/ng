pub mod capabilities;
pub mod criteria;
pub mod error;
pub mod eval;
pub mod factory;
pub mod ops;
pub mod pager;
pub mod request;
pub mod schema;
pub mod sort;

#[cfg(test)]
mod test_support;

pub use capabilities::{BackendKind, Capability, StorageCapabilities};
pub use criteria::{
    ColumnRef, ComputedLiteral, ComputedOp, Condition, Criteria, CriteriaOp, Expr, Joint, JointOp,
    Literal,
};
pub use error::{ConstraintKind, StorageError};
pub use eval::{
    compare_ordering, compare_values, evaluate_condition, evaluate_criteria, evaluate_literal,
};
pub use factory::{StorageConfig, StorageFactory, StorageRegistry};
pub use ops::{Storage, StorageOps, StorageSession, require_lock_capability};
pub use pager::{Pageable, compute_page, page_offset};
pub use request::{
    Aggregate, CountRequest, DeleteRequest, FindRequest, PageRequest, QueryHint, RowLock,
    SelectColumn, Selection, TableRef, UpdateRequest, require_non_empty_criteria,
};
pub use schema::{ColumnSpec, ColumnType, IndexSpec, SchemaChange, SchemaDelta, TableSpec};
pub use sort::{SortDirection, SortKey};
