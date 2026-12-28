//! The catalog the admission tests resolve their queries against.

use iddqd::BiHashMap;
use postgres_types::Type;

use crate::catalog::{
    Catalog, ColumnCollation, ColumnMetadata, ColumnPosition, TableMetadata, TypeModifier,
};
use crate::oid::TypeOid;

/// Tables `a`, `b` and `c`, each `(id int4 primary key, x int4, y int4)`.
pub(super) fn catalog() -> Catalog {
    let int_column = |name: &str, position: i16| ColumnMetadata {
        name: name.into(),
        position: ColumnPosition::from_raw(position),
        type_oid: TypeOid::from_raw(23),
        data_type: Type::INT4,
        type_name: "int4".into(),
        cache_type_name: "int4".into(),
        type_modifier: TypeModifier::NONE,
        is_primary_key: position == 1,
        collation: ColumnCollation::BYTES,
    };
    let mut tables = BiHashMap::new();
    for (oid, name) in (1001..).zip(["a", "b", "c"]) {
        tables.insert_overwrite(
            TableMetadata::for_test(
                name,
                oid,
                [int_column("id", 1), int_column("x", 2), int_column("y", 3)],
            )
            .into(),
        );
    }
    tables
}
