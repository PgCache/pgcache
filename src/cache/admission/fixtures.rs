//! The catalog the admission tests resolve their queries against.

use iddqd::BiHashMap;

use crate::catalog::{Catalog, ColumnMetadata, TableMetadata};

/// Tables `a`, `b` and `c`, each `(id int4 primary key, x int4, y int4)`.
pub(super) fn catalog() -> Catalog {
    let mut tables = BiHashMap::new();
    for (oid, name) in (1001..).zip(["a", "b", "c"]) {
        tables.insert_overwrite(
            TableMetadata::for_test(
                name,
                oid,
                [
                    ColumnMetadata::int4_for_test("id", 1),
                    ColumnMetadata::int4_for_test("x", 2),
                    ColumnMetadata::int4_for_test("y", 3),
                ],
            )
            .into(),
        );
    }
    tables
}
