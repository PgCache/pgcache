use ecow::EcoString;
use ordered_float::NotNan;

use super::classify::{Classification, classify, column_set_powerset};
use super::*;
use crate::query::ast::{BinaryOp, LiteralValue};
use crate::query::cast::CastTarget;
use crate::query::constraints::{
    ColumnConstraintKind, ColumnRange, ConstraintValue, NullTest, TableConstraint, TableRanges,
    table_ranges_subsumed,
};
use crate::query::{Fingerprint, FingerprintSet};

fn col(s: &str) -> EcoString {
    EcoString::from(s)
}

fn fp(n: u64) -> Fingerprint {
    Fingerprint::from_raw(n)
}

fn fps<const N: usize>(a: [u64; N]) -> FingerprintSet {
    a.into_iter().map(Fingerprint::from_raw).collect()
}

fn int(n: i64) -> LiteralValue {
    LiteralValue::Integer(n)
}

fn ranges(constraints: &[TableConstraint]) -> TableRanges {
    TableRanges::build(constraints)
}

fn constraint(c: &str, kind: ColumnConstraintKind) -> TableConstraint {
    TableConstraint {
        column: col(c),
        kind,
    }
}

fn comparison(c: &str, op: BinaryOp, value: impl Into<ConstraintValue>) -> TableConstraint {
    constraint(
        c,
        ColumnConstraintKind::Comparison {
            op,
            value: value.into(),
        },
    )
}

fn eq(c: &str, v: impl Into<ConstraintValue>) -> TableConstraint {
    comparison(c, BinaryOp::Equal, v)
}

fn gt(c: &str, v: impl Into<ConstraintValue>) -> TableConstraint {
    comparison(c, BinaryOp::GreaterThan, v)
}

fn lt(c: &str, v: impl Into<ConstraintValue>) -> TableConstraint {
    comparison(c, BinaryOp::LessThan, v)
}

fn text(s: &str) -> LiteralValue {
    LiteralValue::String(s.into())
}

fn any_of(c: &str, vs: Vec<LiteralValue>) -> TableConstraint {
    constraint(
        c,
        ColumnConstraintKind::AnyOf(vs.into_iter().map(Into::into).collect()),
    )
}

fn cast_eq(c: &str, cast: CastTarget, v: LiteralValue) -> TableConstraint {
    constraint(
        c,
        ColumnConstraintKind::CastComparison {
            cast,
            op: BinaryOp::Equal,
            value: v.into(),
        },
    )
}

fn null_test(c: &str, test: NullTest) -> TableConstraint {
    constraint(c, ColumnConstraintKind::NullTest(test))
}

/// Classification reads the reduced range, not the constraint list: a point
/// narrowed by a redundant bound is still equality-pure, an unsatisfiable or
/// cast-domain column is not (PGC-539).
#[test]
fn test_classify_reads_reduced_ranges() {
    assert!(matches!(
        classify(&ranges(&[eq("id", int(5)), gt("id", int(3))])),
        Classification::EqualityPure { ref values, .. } if values.len() == 1
    ));
    assert!(matches!(
        classify(&ranges(&[eq("id", int(5)), eq("id", int(3))])),
        Classification::Complex { .. }
    ));
    assert!(matches!(
        classify(&ranges(&[
            eq("id", int(5)),
            cast_eq("id", CastTarget::Int4, int(5))
        ])),
        Classification::Complex { .. }
    ));
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("id", int(5)), gt("id", int(3))]));
    assert!(
        idx.candidates(&ranges(&[eq("id", int(5))]))
            .contains(&fp(1))
    );
    assert!(idx.candidates(&ranges(&[eq("id", int(4))])).is_empty());
}

/// A point outside its own bound (`x = 5 AND x > 7`) admits no row: as a
/// parent it is complex, surfaces as a candidate only through the opaque
/// fallback and covers nothing; as a child it is covered by any parent.
#[test]
fn test_disjoint_point_and_bound_is_empty() {
    let empty = ranges(&[eq("id", int(5)), gt("id", int(7))]);
    assert!(matches!(empty.index_range("id"), ColumnRange::Empty));
    assert!(matches!(classify(&empty), Classification::Complex { .. }));

    let point = ranges(&[eq("id", int(5))]);
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &empty);
    idx.insert(fp(2), &point);
    // The empty parent is offered for the point (lossy-safe) and rejected
    // by the precise check. The point parent covers the empty child, though
    // the index's equality bucket has no key for it to offer; an
    // unsatisfiable child returns nothing, so the miss costs nothing.
    assert!(idx.candidates(&point).contains(&fp(1)));
    assert!(!table_ranges_subsumed(&point, &empty));
    assert!(table_ranges_subsumed(&empty, &point));
    assert!(!idx.candidates(&empty).contains(&fp(2)));
}

/// A null test is a complex constraint on its column: a parent testing a
/// column for NULL is a candidate for a child with the same test, not for
/// one that compares the column (PGC-533).
#[test]
fn test_null_test_is_complex_and_found_by_same_test() {
    assert!(matches!(
        classify(&ranges(&[null_test("name", NullTest::IsNull)])),
        Classification::Complex { ref columns } if columns.columns() == [col("name")]
    ));
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[null_test("name", NullTest::IsNull)]));
    idx.insert(fp(2), &ranges(&[null_test("name", NullTest::IsNotNull)]));
    idx.insert(fp(3), &ranges(&[eq("name", text("x"))]));
    idx.insert(fp(4), &ranges(&[]));

    let got = idx.candidates(&ranges(&[
        null_test("name", NullTest::IsNull),
        eq("id", int(1)),
    ]));
    assert!(got.contains(&fp(1)));
    assert!(got.contains(&fp(4)));
    assert!(!got.contains(&fp(3)), "a value can't cover only-NULL rows");

    let got = idx.candidates(&ranges(&[gt("name", text("a"))]));
    assert!(got.contains(&fp(2)), "IS NOT NULL covers every comparison");
    assert!(got.contains(&fp(4)));
}

fn float_lit(x: f64) -> LiteralValue {
    LiteralValue::Float(NotNan::new(x).unwrap())
}

#[test]
fn test_empty_index_has_no_candidates() {
    let idx = ConstraintIndex::<Fingerprint>::new();
    let candidates = idx.candidates(&ranges(&[eq("id", int(42))]));
    assert!(candidates.is_empty());
}

#[test]
fn test_equality_pure_exact_match() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("id", int(42))]));
    idx.insert(fp(2), &ranges(&[eq("id", int(99))]));

    let candidates = idx.candidates(&ranges(&[eq("id", int(42))]));
    assert_eq!(candidates, fps([1]));
}

#[test]
fn test_equality_pure_different_value_misses() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("id", int(42))]));

    let candidates = idx.candidates(&ranges(&[eq("id", int(99))]));
    assert!(candidates.is_empty());
}

#[test]
fn test_parent_broader_via_subset_filter() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Parent constrains only category=5 — class {category}
    idx.insert(fp(1), &ranges(&[eq("category", int(5))]));

    // New constrains category=5 AND status='active' — class {category, status}
    // Subset enumeration should include {category} and find the parent.
    let new = vec![
        eq("category", int(5)),
        eq("status", LiteralValue::String("active".into())),
    ];
    let candidates = idx.candidates(&ranges(&new));
    assert!(candidates.contains(&fp(1)));
}

#[test]
fn test_parent_with_unconstrained_column_finds_via_empty_class() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Parent: full table scan, no constraints — class {}
    idx.insert(fp(1), &ranges(&[]));

    // New: WHERE id = 42 — class {id}
    // Empty subset of {id} should hit the empty class and pull the parent.
    let candidates = idx.candidates(&ranges(&[eq("id", int(42))]));
    assert!(candidates.contains(&fp(1)));
}

#[test]
fn test_complex_constraint_lands_in_complex_bucket() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(100))]));
    idx.insert(
        fp(2),
        &ranges(&[any_of("status", vec![LiteralValue::String("a".into())])]),
    );

    // New: WHERE id = 200 — pure equality on {id}.
    // Parent 1 is in class {id}.complex (gt is non-equality).
    // Parent 2 is in class {status}.complex.
    // Powerset of new's {id} = {{}, {id}}. Only {id} class will be hit;
    // parent 1 should be a candidate via complex scan.
    let candidates = idx.candidates(&ranges(&[eq("id", int(200))]));
    assert!(candidates.contains(&fp(1)));
    assert!(!candidates.contains(&fp(2))); // {status} ⊄ {id}, never visited
}

#[test]
fn test_mixed_equality_and_complex_both_returned() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("id", int(42))])); // class {id}.equality[(42,)]
    idx.insert(fp(2), &ranges(&[gt("id", int(0))])); // class {id}.complex

    let candidates = idx.candidates(&ranges(&[eq("id", int(42))]));
    assert_eq!(candidates, fps([1, 2]));
}

#[test]
fn test_remove_drops_entry() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("id", int(42))]));
    idx.remove(fp(1));

    assert!(idx.candidates(&ranges(&[eq("id", int(42))])).is_empty());
    assert_eq!(idx.classes_len(), 0);
}

#[test]
fn test_remove_keeps_unrelated_entries() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("id", int(42))]));
    idx.insert(fp(2), &ranges(&[eq("id", int(42))]));
    idx.remove(fp(1));

    assert_eq!(idx.candidates(&ranges(&[eq("id", int(42))])), fps([2]));
}

#[test]
fn test_column_order_does_not_affect_class_membership() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Insert as [a, b]
    idx.insert(fp(1), &ranges(&[eq("a", int(1)), eq("b", int(2))]));
    // Lookup with [b, a] — same class.
    let candidates = idx.candidates(&ranges(&[eq("b", int(2)), eq("a", int(1))]));
    assert_eq!(candidates, fps([1]));
}

#[test]
fn test_contradictory_equality_lands_in_complex() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // WHERE a=1 AND a=2 — same column, conflicting values. Classifier
    // falls back to complex.
    idx.insert(fp(1), &ranges(&[eq("a", int(1)), eq("a", int(2))]));
    // Probing equality lookup with a=1 must not return this entry from
    // the equality bucket (it's in complex). But complex scan finds it.
    let candidates = idx.candidates(&ranges(&[eq("a", int(1))]));
    assert!(candidates.contains(&fp(1)));
}

#[test]
fn test_empty_new_query_finds_only_unconstrained_parents() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[])); // unconstrained — class {}
    idx.insert(fp(2), &ranges(&[eq("id", int(42))])); // class {id}, not a subset of {}

    let candidates = idx.candidates(&ranges(&[]));
    assert_eq!(candidates, fps([1]));
}

#[test]
fn test_powerset_bounded_by_column_count() {
    // 4 columns → 16 subsets. Just confirm we don't explode for a
    // realistic max.
    let cols = ColumnSet::new(vec![col("a"), col("b"), col("c"), col("d")]);
    assert_eq!(column_set_powerset(&cols).count(), 16);
}

// PGC-410: covering classes come from whichever side is smaller — the
// powerset of new's columns, or the class map filtered by subset.

#[test]
fn test_column_set_is_subset_of() {
    let empty = ColumnSet::new(vec![]);
    let ab = ColumnSet::new(vec![col("a"), col("b")]);
    let abd = ColumnSet::new(vec![col("a"), col("b"), col("d")]);
    let ad = ColumnSet::new(vec![col("a"), col("d")]);
    let bc = ColumnSet::new(vec![col("b"), col("c")]);

    assert!(empty.is_subset_of(&empty));
    assert!(empty.is_subset_of(&ab));
    assert!(!ab.is_subset_of(&empty));
    assert!(ab.is_subset_of(&ab));
    assert!(ab.is_subset_of(&abd));
    assert!(!abd.is_subset_of(&ab));
    // The walk must skip `b` in the superset to find `d`.
    assert!(ad.is_subset_of(&abd));
    // Shares `b` but `c` is absent.
    assert!(!bc.is_subset_of(&abd));
}

#[test]
fn test_wide_new_query_finds_parents_via_class_walk() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("c00", int(5))]));
    idx.insert(fp(2), &ranges(&[eq("c00", int(5)), gt("c01", int(0))]));
    idx.insert(fp(3), &ranges(&[eq("c00", int(6))]));
    idx.insert(fp(4), &ranges(&[]));

    // 40 constrained columns: 2^40 subsets would be unenumerable (and the
    // u32 mask would overflow); the class walk costs 4 × 40 comparisons.
    let mut new = vec![eq("c00", int(5))];
    new.extend((1..40).map(|i| gt(&format!("c{i:02}"), int(1))));
    assert_eq!(idx.candidates(&ranges(&new)), fps([1, 2, 4]));
}

#[test]
fn test_narrow_new_query_against_many_classes_uses_powerset() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // 20 single-column classes: 2^2 = 4 subsets is the smaller side.
    for i in 0..20u64 {
        idx.insert(fp(i), &ranges(&[eq(&format!("c{i:02}"), int(1))]));
    }
    let new = vec![eq("c03", int(1)), eq("c17", int(1))];
    assert_eq!(idx.candidates(&ranges(&new)), fps([3, 17]));
    // Same shape, one value off: only the matching class hits.
    let new = vec![eq("c03", int(1)), eq("c17", int(2))];
    assert_eq!(idx.candidates(&ranges(&new)), fps([3]));
}

// Regression: unconstrained parents must be findable by *complex* new
// queries (range, IN, NOT IN). The fix was probing the empty-subset
// equality bucket regardless of whether new is equality-pure.

#[test]
fn test_unconstrained_parent_subsumes_complex_new_range() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[])); // unconstrained — class {}

    // New has a range constraint, not equality. Classified as Complex.
    let candidates = idx.candidates(&ranges(&[gt("id", int(10))]));
    assert!(
        candidates.contains(&fp(1)),
        "unconstrained parent should subsume any range query"
    );
}

#[test]
fn test_unconstrained_parent_subsumes_complex_new_inset() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[]));

    let candidates = idx.candidates(&ranges(&[any_of("id", vec![int(1), int(2), int(3)])]));
    assert!(
        candidates.contains(&fp(1)),
        "unconstrained parent should subsume any IN-set query"
    );
}

#[test]
fn test_unconstrained_parent_subsumes_mixed_new() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[]));

    // Mix of equality and non-equality across columns. Classified Complex
    // (any non-equality constraint demotes the whole query to Complex).
    let candidates = idx.candidates(&ranges(&[eq("a", int(5)), gt("b", int(10))]));
    assert!(
        candidates.contains(&fp(1)),
        "unconstrained parent should subsume mixed new queries"
    );
}

#[test]
fn test_unconstrained_new_finds_unconstrained_parent() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[]));
    idx.insert(fp(2), &ranges(&[eq("id", int(42))]));

    let candidates = idx.candidates(&ranges(&[]));
    assert_eq!(candidates, fps([1]));
}

// Idempotency: re-inserting the same fingerprint should replace the
// previous indexing (not double-count).

#[test]
fn test_reinsert_same_fingerprint_replaces() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("id", int(5))]));
    // Same fingerprint, different value — lookup of old value misses.
    idx.insert(fp(1), &ranges(&[eq("id", int(10))]));

    assert!(idx.candidates(&ranges(&[eq("id", int(5))])).is_empty());
    assert_eq!(idx.candidates(&ranges(&[eq("id", int(10))])), fps([1]));
}

#[test]
fn test_reinsert_changing_shape_replaces() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Start as Equality-pure on {id}.
    idx.insert(fp(1), &ranges(&[eq("id", int(5))]));
    // Re-insert with a range — now Complex on {id}.
    idx.insert(fp(1), &ranges(&[gt("id", int(0))]));

    // Lookup of id=42: equality bucket has no (42,) entry (we replaced
    // the (5,) entry with a complex one), but the complex bucket is
    // always scanned for visited subsets, so the range parent is found.
    let candidates = idx.candidates(&ranges(&[eq("id", int(42))]));
    assert_eq!(candidates, fps([1]));
    // The (5,) equality bucket should be gone (no entry for fp=1 in it).
    // Confirm by counting classes — there's only the {id} class with one
    // complex entry, no leftover empty equality buckets.
    assert_eq!(idx.classes_len(), 1);
}

#[test]
fn test_remove_unconstrained_drops_empty_class() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[]));
    idx.remove(fp(1));

    assert_eq!(idx.classes_len(), 0);
    assert!(idx.candidates(&ranges(&[])).is_empty());
}

// PGC-412: the equality probe is decided per subset class, from the new
// query's per-column ranges on that subset — not from whether the new query
// is equality-pure overall. A parent in a non-empty equality bucket is found
// whenever new reduces to its value tuple on the class columns, whatever new
// does on other columns.

#[test]
fn test_equality_parent_found_by_complex_new_range() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Parent: WHERE a = 5 — lives in class {a}.equality[(5,)]
    idx.insert(fp(1), &ranges(&[eq("a", int(5))]));

    // New: WHERE a = 5 AND b > 10 — Complex overall, columns {a, b}
    let new = vec![eq("a", int(5)), gt("b", int(10))];
    assert_eq!(idx.candidates(&ranges(&new)), fps([1]));
}

#[test]
fn test_equality_parent_found_by_complex_new_inset() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("a", int(5))]));

    let new = vec![eq("a", int(5)), any_of("b", vec![int(1), int(2)])];
    assert_eq!(idx.candidates(&ranges(&new)), fps([1]));
}

#[test]
fn test_equality_parent_found_by_complex_new_cast() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("a", int(5))]));

    let new = vec![eq("a", int(5)), cast_eq("b", CastTarget::Text, text("x"))];
    assert_eq!(idx.candidates(&ranges(&new)), fps([1]));
}

#[test]
fn test_multi_column_equality_parent_found_via_subset_of_complex_new() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Parent: WHERE a = 5 AND b = 6 — class {a, b}.equality[(5, 6)]
    idx.insert(fp(1), &ranges(&[eq("a", int(5)), eq("b", int(6))]));

    // New: WHERE a = 5 AND b = 6 AND c > 1 — found via the {a, b} subset.
    let new = vec![eq("a", int(5)), eq("b", int(6)), gt("c", int(1))];
    assert_eq!(idx.candidates(&ranges(&new)), fps([1]));
}

#[test]
fn test_equality_parent_excluded_by_complex_new_with_different_value() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("a", int(5))]));

    let new = vec![eq("a", int(6)), gt("b", int(1))];
    assert!(idx.candidates(&ranges(&new)).is_empty());
}

/// Mirrors `docs/walkthroughs/subsumption-index.md`: two parents on `orders`,
/// four new queries. Keep the prose and this test in step.
#[test]
fn test_walkthrough_two_parents_four_queries() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Parent A: WHERE tenant_id = 7 — class {tenant_id}, equality bucket.
    idx.insert(fp(1), &ranges(&[eq("tenant_id", int(7))]));
    // Parent B: WHERE tenant_id = 7 AND created_at > 100 — class
    // {created_at, tenant_id}, complex bucket.
    idx.insert(
        fp(2),
        &ranges(&[eq("tenant_id", int(7)), gt("created_at", int(100))]),
    );

    // Query 1: equality-pure. The {tenant_id} subset finds A; B's class is
    // not a subset of {status, tenant_id}.
    let q1 = idx.candidates(&ranges(&[
        eq("tenant_id", int(7)),
        eq("status", text("open")),
    ]));
    assert_eq!(q1, fps([1]));

    // Query 2: complex. A is found via the {tenant_id} class's equality
    // bucket (new reduces to Equal(7) on that subset); B via the
    // {created_at, tenant_id} class's complex index.
    let q2 = idx.candidates(&ranges(&[
        eq("tenant_id", int(7)),
        gt("created_at", int(150)),
    ]));
    assert_eq!(q2, fps([1, 2]));

    // Query 3: B's lower bound 100 is above 50, so the created_at column
    // returns nothing and the per-column intersection is empty. A is still
    // found via {tenant_id}.
    let q3 = idx.candidates(&ranges(&[
        eq("tenant_id", int(7)),
        gt("created_at", int(50)),
    ]));
    assert_eq!(q3, fps([1]));

    // Query 4: only B registered. The new query's classes {} and {tenant_id}
    // don't exist, so B (narrower) is never a candidate.
    let mut only_b = ConstraintIndex::<Fingerprint>::new();
    only_b.insert(
        fp(2),
        &ranges(&[eq("tenant_id", int(7)), gt("created_at", int(100))]),
    );
    assert!(
        only_b
            .candidates(&ranges(&[eq("tenant_id", int(7))]))
            .is_empty()
    );
}

// PGC-182: CastComparison constraints route through Complex classification
// so the equality-pure fast-bucket doesn't try to index them by raw value
// (their values live in the cast-output domain, not the column domain).

#[test]
fn test_cast_comparison_classifies_as_complex() {
    let constraint = cast_eq("name", CastTarget::Int4, int(42));
    let class = classify(&ranges(&[constraint]));
    assert!(matches!(class, Classification::Complex { .. }));
}

#[test]
fn test_cast_comparison_alongside_equality_classifies_as_complex() {
    // Mixed: a bare equality + a cast comparison. Cast presence forces Complex.
    let constraints = vec![eq("id", int(1)), cast_eq("name", CastTarget::Int4, int(42))];
    let class = classify(&ranges(&constraints));
    assert!(matches!(class, Classification::Complex { .. }));
}

// PGC-129: complex-bucket subsumption contract. These assert that a
// genuine subsumer is *returned* by `candidates()` — the invariant V1's
// within-class index must preserve. V0 returns the whole complex bucket,
// so they pass trivially today; they guard against V1 dropping a true
// candidate. Precision (non-subsumers excluded) is asserted separately
// once the V1 index lands, since V0 cannot satisfy it.

#[test]
fn test_range_parent_subsumes_equality_in_range() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(100))]));

    // New: WHERE id = 200 — inside the parent's (100, +inf) range.
    let candidates = idx.candidates(&ranges(&[eq("id", int(200))]));
    assert!(candidates.contains(&fp(1)));
}

#[test]
fn test_range_parent_subsumes_narrower_range() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0))]));

    // New: WHERE id > 50 — narrower than the parent's id > 0.
    let candidates = idx.candidates(&ranges(&[gt("id", int(50))]));
    assert!(candidates.contains(&fp(1)));
}

#[test]
fn test_inset_parent_subsumes_member_equality() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(
        fp(1),
        &ranges(&[any_of(
            "status",
            vec![
                LiteralValue::String("a".into()),
                LiteralValue::String("b".into()),
            ],
        )]),
    );

    // New: WHERE status = 'a' — a member of the parent's set.
    let candidates = idx.candidates(&ranges(&[eq("status", LiteralValue::String("a".into()))]));
    assert!(candidates.contains(&fp(1)));
}

#[test]
fn test_multi_column_complex_class_subsumer_returned() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Parent: id > 10 AND region = 5 — class {id, region}, Complex.
    idx.insert(fp(1), &ranges(&[gt("id", int(10)), eq("region", int(5))]));

    // New: id > 20 AND region = 5 — narrower on id, same region.
    let candidates = idx.candidates(&ranges(&[gt("id", int(20)), eq("region", int(5))]));
    assert!(candidates.contains(&fp(1)));
}

#[test]
fn test_range_parent_in_subset_class_returned() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Parent constrains only category — class {category}, Complex.
    idx.insert(fp(1), &ranges(&[gt("category", int(5))]));

    // New constrains category AND status — class {category, status}.
    // Subset enumeration must reach {category} and return the parent.
    let new = vec![
        gt("category", int(10)),
        eq("status", LiteralValue::String("x".into())),
    ];
    let candidates = idx.candidates(&ranges(&new));
    assert!(candidates.contains(&fp(1)));
}

// PGC-129 V1 precision: the per-column index returns a *tight* candidate
// set. These assert non-subsumers are *excluded* — V0's whole-bucket
// scan could not satisfy them, so they land with the V1 index.

#[test]
fn test_range_parent_excludes_out_of_range_equality() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(100))]));

    // New: WHERE id = 50 — below the parent's (100, +inf) range.
    let candidates = idx.candidates(&ranges(&[eq("id", int(50))]));
    assert!(!candidates.contains(&fp(1)));
}

#[test]
fn test_range_parent_excludes_broader_range() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(50))]));

    // New: WHERE id > 10 — broader than the parent's id > 50.
    let candidates = idx.candidates(&ranges(&[gt("id", int(10))]));
    assert!(!candidates.contains(&fp(1)));
}

#[test]
fn test_upper_range_parent_bounds_both_ways() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[lt("id", int(100))]));

    assert!(
        idx.candidates(&ranges(&[eq("id", int(50))]))
            .contains(&fp(1))
    );
    assert!(
        !idx.candidates(&ranges(&[eq("id", int(200))]))
            .contains(&fp(1))
    );
}

#[test]
fn test_inset_parent_excludes_non_member() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(
        fp(1),
        &ranges(&[any_of("status", vec![text("a"), text("b")])]),
    );

    assert!(
        idx.candidates(&ranges(&[eq("status", text("b"))]))
            .contains(&fp(1))
    );
    assert!(
        !idx.candidates(&ranges(&[eq("status", text("c"))]))
            .contains(&fp(1))
    );
}

#[test]
fn test_inset_parent_subsumes_subset_inset_only() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(
        fp(1),
        &ranges(&[any_of("status", vec![text("a"), text("b"), text("c")])]),
    );

    // Subset IN — subsumed.
    assert!(
        idx.candidates(&ranges(&[any_of("status", vec![text("a"), text("b")])]))
            .contains(&fp(1))
    );
    // IN with a non-member — not subsumed.
    assert!(
        !idx.candidates(&ranges(&[any_of("status", vec![text("a"), text("d")])]))
            .contains(&fp(1))
    );
}

#[test]
fn test_multi_column_excludes_when_one_column_misses() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    // Parent: id > 10 AND region = 5.
    idx.insert(fp(1), &ranges(&[gt("id", int(10)), eq("region", int(5))]));

    // id is covered (20 > 10) but region mismatches — must be excluded.
    let candidates = idx.candidates(&ranges(&[gt("id", int(20)), eq("region", int(9))]));
    assert!(!candidates.contains(&fp(1)));
}

#[test]
fn test_two_sided_range_avoids_opaque_fallback() {
    // PGC-189: two-sided range parents go into `range_both`, not the
    // linear fallback. `complex_fallback_total` stays at zero.
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0)), lt("id", int(100))]));

    assert_eq!(idx.complex_total(), 1);
    assert_eq!(idx.complex_fallback_total(), 0);
    assert!(
        idx.candidates(&ranges(&[eq("id", int(50))]))
            .contains(&fp(1))
    );
}

#[test]
fn test_single_sided_range_avoids_fallback() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0))]));

    assert_eq!(idx.complex_total(), 1);
    assert_eq!(idx.complex_fallback_total(), 0);
}

#[test]
fn test_remove_clears_range_parent() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(100))]));
    idx.remove(fp(1));

    assert!(idx.candidates(&ranges(&[eq("id", int(200))])).is_empty());
    assert_eq!(idx.complex_total(), 0);
    assert_eq!(idx.classes_len(), 0);
}

#[test]
fn test_remove_one_range_parent_keeps_sibling() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(10))]));
    idx.insert(fp(2), &ranges(&[gt("id", int(20))]));
    idx.remove(fp(1));

    let candidates = idx.candidates(&ranges(&[eq("id", int(30))]));
    assert!(!candidates.contains(&fp(1)));
    assert!(candidates.contains(&fp(2)));
    assert_eq!(idx.complex_total(), 1);
}

#[test]
fn test_two_sided_column_does_not_mask_sibling() {
    // Parent: two-sided range on `id` (range_both), clean equality on
    // `region`. Region's precise filter must still apply across columns.
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(
        fp(1),
        &ranges(&[gt("id", int(0)), lt("id", int(100)), eq("region", int(5))]),
    );

    let hit = idx.candidates(&ranges(&[eq("id", int(50)), eq("region", int(5))]));
    assert!(hit.contains(&fp(1)));
    let miss = idx.candidates(&ranges(&[eq("id", int(50)), eq("region", int(9))]));
    assert!(!miss.contains(&fp(1)));
}

// PGC-189: two-sided range parents have their own sub-index. Precision
// tests for the `range_both` code paths.

#[test]
fn test_two_sided_parent_subsumes_interior_equality() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0)), lt("id", int(100))]));

    // Inside the interval — covered.
    assert!(
        idx.candidates(&ranges(&[eq("id", int(50))]))
            .contains(&fp(1))
    );
}

#[test]
fn test_two_sided_parent_excludes_outside_equality() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0)), lt("id", int(100))]));

    // Outside on either side — not covered.
    assert!(
        !idx.candidates(&ranges(&[eq("id", int(200))]))
            .contains(&fp(1))
    );
    assert!(
        !idx.candidates(&ranges(&[eq("id", int(-10))]))
            .contains(&fp(1))
    );
}

#[test]
fn test_two_sided_parent_subsumes_narrower_two_sided_query() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0)), lt("id", int(100))]));

    // Narrower interval — covered.
    let narrower = vec![gt("id", int(10)), lt("id", int(90))];
    assert!(idx.candidates(&ranges(&narrower)).contains(&fp(1)));
}

#[test]
fn test_two_sided_parent_excludes_broader_two_sided_query() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(10)), lt("id", int(90))]));

    // Broader interval (parent narrower than query) — not covered.
    let broader = vec![gt("id", int(0)), lt("id", int(100))];
    assert!(!idx.candidates(&ranges(&broader)).contains(&fp(1)));
}

#[test]
fn test_two_sided_parent_excludes_partial_overlap() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0)), lt("id", int(100))]));

    // Overlaps on the right but extends past the parent — not covered.
    let shifted_right = vec![gt("id", int(50)), lt("id", int(200))];
    assert!(!idx.candidates(&ranges(&shifted_right)).contains(&fp(1)));

    // Overlaps on the left but extends past the parent — not covered.
    let shifted_left = vec![gt("id", int(-50)), lt("id", int(50))];
    assert!(!idx.candidates(&ranges(&shifted_left)).contains(&fp(1)));
}

#[test]
fn test_two_sided_parent_does_not_cover_single_sided_query() {
    // A finite-bound parent cannot cover a half-infinite query interval.
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0)), lt("id", int(100))]));

    // Query (50, +inf): parent's upper=100 < +inf — not covered.
    assert!(
        !idx.candidates(&ranges(&[gt("id", int(50))]))
            .contains(&fp(1))
    );
    // Query (-inf, 50): parent's lower=0 > -inf — not covered.
    assert!(
        !idx.candidates(&ranges(&[lt("id", int(50))]))
            .contains(&fp(1))
    );
}

#[test]
fn test_two_sided_remove_clears_parent() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0)), lt("id", int(100))]));
    idx.remove(fp(1));

    assert!(idx.candidates(&ranges(&[eq("id", int(50))])).is_empty());
    assert_eq!(idx.complex_total(), 0);
    assert_eq!(idx.classes_len(), 0);
}

#[test]
fn test_two_sided_remove_one_keeps_sibling() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0)), lt("id", int(50))]));
    idx.insert(fp(2), &ranges(&[gt("id", int(0)), lt("id", int(100))]));
    idx.remove(fp(1));

    // Query at id=75 — only parent 2 (which has upper=100) covers it.
    let candidates = idx.candidates(&ranges(&[eq("id", int(75))]));
    assert!(!candidates.contains(&fp(1)));
    assert!(candidates.contains(&fp(2)));
    assert_eq!(idx.complex_total(), 1);
}

#[test]
fn test_two_sided_mixed_with_single_sided_class() {
    // Two-sided and single-sided parents coexisting on the same column.
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("id", int(0)), lt("id", int(100))])); // (0, 100)
    idx.insert(fp(2), &ranges(&[gt("id", int(20))])); // (20, +inf)

    // id=50 covered by both.
    let mid = idx.candidates(&ranges(&[eq("id", int(50))]));
    assert!(mid.contains(&fp(1)));
    assert!(mid.contains(&fp(2)));

    // id=200 covered only by the single-sided parent.
    let high = idx.candidates(&ranges(&[eq("id", int(200))]));
    assert!(!high.contains(&fp(1)));
    assert!(high.contains(&fp(2)));
}

// Option A: `Integer(n)` and `Float(n)` collapse to one canonical key, so
// the index returns cross-variant numeric candidates (no under-return).

#[test]
fn test_numeric_unification_equality_cross_variant() {
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[eq("id", int(200))]));
    assert!(
        idx.candidates(&ranges(&[eq("id", float_lit(200.0))]))
            .contains(&fp(1)),
        "Float(200.0) probe must find an Integer(200) entry"
    );

    let mut idx2 = ConstraintIndex::<Fingerprint>::new();
    idx2.insert(fp(2), &ranges(&[eq("id", float_lit(200.0))]));
    assert!(
        idx2.candidates(&ranges(&[eq("id", int(200))]))
            .contains(&fp(2)),
        "Integer(200) probe must find a Float(200.0) entry"
    );
}

#[test]
fn test_numeric_unification_range_cross_variant() {
    // Integer lower-bound range, Float point probe.
    let mut idx = ConstraintIndex::<Fingerprint>::new();
    idx.insert(fp(1), &ranges(&[gt("price", int(10))]));
    assert!(
        idx.candidates(&ranges(&[eq("price", float_lit(50.0))]))
            .contains(&fp(1))
    );
    assert!(
        !idx.candidates(&ranges(&[eq("price", float_lit(5.0))]))
            .contains(&fp(1))
    );

    // Float upper-bound range, Integer point probe.
    let mut idx2 = ConstraintIndex::<Fingerprint>::new();
    idx2.insert(fp(2), &ranges(&[lt("price", float_lit(100.0))]));
    assert!(
        idx2.candidates(&ranges(&[eq("price", int(50))]))
            .contains(&fp(2))
    );
    assert!(
        !idx2
            .candidates(&ranges(&[eq("price", int(200))]))
            .contains(&fp(2))
    );
}

#[cfg(feature = "proxy")]
mod point {
    use postgres_types::Type;

    use super::*;
    use crate::catalog::{
        ColumnCollation, ColumnMetadata, ColumnPosition, TableMetadata, TextOrder, TypeModifier,
    };
    use crate::oid::TypeOid;
    use crate::pg::protocol::ByteString;
    use crate::query::constraint_index::point::{ColumnForms, ProbeRow, row_value_forms};
    use crate::query::constraints::ColumnRange;
    use crate::query::typed_compare::ColumnCompare;

    fn bs(s: &str) -> Option<ByteString> {
        Some(ByteString::from_utf8(bytes::Bytes::copy_from_slice(s.as_bytes())).expect("utf8"))
    }

    /// `[id int4 (pk), name text, active bool]` — row layout `[id, name, active]`.
    fn point_table() -> TableMetadata {
        let columns = [
            ColumnMetadata {
                name: "id".into(),
                position: ColumnPosition::from_raw(1),
                type_oid: TypeOid::from_raw(23),
                data_type: Type::INT4,
                type_name: "integer".into(),
                cache_type_name: "int4".into(),
                type_modifier: TypeModifier::NONE,
                is_primary_key: true,
                collation: ColumnCollation::BYTES,
            },
            ColumnMetadata {
                name: "name".into(),
                position: ColumnPosition::from_raw(2),
                type_oid: TypeOid::from_raw(25),
                data_type: Type::TEXT,
                type_name: "text".into(),
                cache_type_name: "text".into(),
                type_modifier: TypeModifier::NONE,
                is_primary_key: false,
                collation: ColumnCollation::BYTES,
            },
            ColumnMetadata {
                name: "active".into(),
                position: ColumnPosition::from_raw(3),
                type_oid: TypeOid::from_raw(16),
                data_type: Type::BOOL,
                type_name: "boolean".into(),
                cache_type_name: "bool".into(),
                type_modifier: TypeModifier::NONE,
                is_primary_key: false,
                collation: ColumnCollation::BYTES,
            },
        ];
        TableMetadata::for_test("t", 1, columns)
    }

    // Point probe: the row is an `Equal`-on-every-column degenerate query.

    /// The point probe returns both null-test entries for an unknown row
    /// value, a NULL one and a present one: the precise matcher decides
    /// (never under-returns).
    #[test]
    fn test_point_probe_returns_null_test_entries() {
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        idx.insert(fp(1), &ranges(&[null_test("name", NullTest::IsNull)]));
        idx.insert(fp(2), &ranges(&[null_test("name", NullTest::IsNotNull)]));
        idx.insert(fp(3), &ranges(&[eq("name", text("x"))]));

        let unknown = idx.candidates_point(|_| [Some(ColumnRange::Unknown), None, None]);
        assert_eq!(unknown, fps([1, 2, 3]));

        let null = idx.candidates_point(|_| [Some(ColumnRange::Null), None, None]);
        assert_eq!(null, fps([1, 2]), "no value equals NULL");

        let present = idx.candidates_point(|c| match c {
            "name" => [Some(ColumnRange::Equal(text("y").into())), None, None],
            _ => [Some(ColumnRange::Unknown), None, None],
        });
        assert!(present.contains(&fp(1)));
        assert!(present.contains(&fp(2)));
        assert!(!present.contains(&fp(3)));
    }

    #[test]
    fn test_point_probe_basic() {
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        idx.insert(fp(1), &ranges(&[eq("id", int(200))]));
        idx.insert(fp(2), &ranges(&[eq("id", int(999))]));
        idx.insert(fp(3), &ranges(&[])); // unconstrained — matches every row

        let got = idx.candidates_point(|c| match c {
            "id" => [Some(ColumnRange::Equal(int(200).into())), None, None],
            _ => [Some(ColumnRange::Unknown), None, None],
        });
        assert!(got.contains(&fp(1)));
        assert!(got.contains(&fp(3)));
        assert!(
            !got.contains(&fp(2)),
            "id=999 must be excluded for a id=200 row"
        );
    }

    #[test]
    fn test_point_probe_unknown_is_conservative() {
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        idx.insert(fp(1), &ranges(&[eq("id", int(200))])); // equality-pure bucket
        idx.insert(fp(2), &ranges(&[gt("id", int(100))])); // complex bucket

        // An `Unknown` column (one the row image does not know) must return
        // every entry constraining it — both buckets — never drop one.
        let got = idx.candidates_point(|_| [Some(ColumnRange::Unknown), None, None]);
        assert!(
            got.contains(&fp(1)),
            "equality-pure entry must not be dropped under Unknown"
        );
        assert!(
            got.contains(&fp(2)),
            "complex entry must not be dropped under Unknown"
        );
    }

    #[test]
    fn test_point_probe_partial_unknown_filters_known_columns() {
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        // Two-column equality-pure entries on {id, region}.
        idx.insert(fp(1), &ranges(&[eq("id", int(1)), eq("region", int(5))]));
        idx.insert(fp(2), &ranges(&[eq("id", int(2)), eq("region", int(5))]));

        // region pinned to 5, id unknown: both match on the pinned column.
        let got = idx.candidates_point(|c| match c {
            "region" => [Some(ColumnRange::Equal(int(5).into())), None, None],
            _ => [Some(ColumnRange::Unknown), None, None],
        });
        assert!(got.contains(&fp(1)));
        assert!(got.contains(&fp(2)));

        // region pinned to a non-matching value excludes both.
        let none = idx.candidates_point(|c| match c {
            "region" => [Some(ColumnRange::Equal(int(9).into())), None, None],
            _ => [Some(ColumnRange::Unknown), None, None],
        });
        assert!(none.is_empty());
    }

    /// `[id int4 (pk), at timestamp, price numeric, day date, ref uuid]` —
    /// row layout `[id, at, price, day, ref]`.
    fn typed_table() -> TableMetadata {
        let column = |name: &str, position: i16, data_type: Type, type_name: &str| ColumnMetadata {
            name: name.into(),
            position: ColumnPosition::from_raw(position),
            type_oid: TypeOid::from_type(&data_type),
            data_type,
            type_name: type_name.into(),
            cache_type_name: type_name.into(),
            type_modifier: TypeModifier::NONE,
            is_primary_key: position == 1,
            collation: ColumnCollation::BYTES,
        };
        TableMetadata::for_test(
            "typed",
            777,
            [
                column("id", 1, Type::INT4, "int4"),
                column("at", 2, Type::TIMESTAMP, "timestamp"),
                column("price", 3, Type::NUMERIC, "numeric"),
                column("day", 4, Type::DATE, "date"),
                column("ref", 5, Type::UUID, "uuid"),
            ],
        )
    }

    /// PGC-478: entries holding their literal as the column's value are
    /// found by a row whose wire text spells the same value differently; an
    /// unparseable literal is routed to the wildcard class and still returned.
    #[test]
    fn test_point_probe_matches_typed_literals_across_spellings() {
        let t = typed_table();
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        let value = |column: &str, literal: &str| {
            let metadata = t.columns.get(column).expect("a column of the table");
            ConstraintValue::of_column(ColumnCompare::of_column(metadata), text(literal))
        };
        idx.insert(fp(1), &ranges(&[eq("at", value("at", "2024-01-15 10:00"))]));
        idx.insert(fp(2), &ranges(&[eq("price", value("price", "10.500"))]));
        idx.insert(
            fp(3),
            &ranges(&[gt("day", value("day", "2024-01-10 00:00"))]),
        );
        idx.insert(fp(4), &ranges(&[eq("at", value("at", "Jan 15 2024"))]));
        idx.insert(fp(5), &ranges(&[eq("at", value("at", "2024-01-16 10:00"))]));
        idx.insert(
            fp(6),
            &ranges(&[eq(
                "ref",
                value("ref", "{A0EEBC999C0B4EF8BB6D6BB9BD380A11}"),
            )]),
        );
        idx.insert(
            fp(7),
            &ranges(&[eq(
                "ref",
                value("ref", "b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
            )]),
        );

        let row = [
            bs("1"),
            bs("2024-01-15 10:00:00"),
            bs("10.5"),
            bs("2024-01-15"),
            bs("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        ];
        let found = idx.candidates_point(|c| row_value_forms(&t, ProbeRow::Complete(&row), c));
        assert!(found.contains(&fp(1)), "timestamp without seconds");
        assert!(found.contains(&fp(2)), "numeric with trailing zeros");
        assert!(found.contains(&fp(3)), "date range bound with a time part");
        assert!(found.contains(&fp(4)), "unparseable literal is a wildcard");
        assert!(
            !found.contains(&fp(5)),
            "a different instant is not returned"
        );
        assert!(found.contains(&fp(6)), "uuid in braces without hyphens");
        assert!(!found.contains(&fp(7)), "a different uuid is not returned");

        // A value the column's parser does not read (a year past 9999) has
        // no key: it reaches every entry on the column, whatever its bound.
        idx.insert(
            fp(8),
            &ranges(&[lt("day", value("day", "2030-01-01 00:00"))]),
        );
        let far = [
            bs("1"),
            bs("2024-01-15 10:00:00"),
            bs("10.5"),
            bs("10000-01-01"),
            bs("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"),
        ];
        let found = idx.candidates_point(|c| row_value_forms(&t, ProbeRow::Complete(&far), c));
        assert!(found.contains(&fp(3)), "a lower bound");
        assert!(found.contains(&fp(8)), "an upper bound");

        // The region probe keys the new query's value the same way.
        let region = idx.candidates(&ranges(&[eq("at", value("at", "2024-01-15T10:00:00"))]));
        assert!(region.contains(&fp(1)));
        assert!(region.contains(&fp(4)));
        assert!(!region.contains(&fp(5)));
    }

    // `row_value_forms`: every keyable interpretation of the wire text.

    fn has_str_form(forms: &ColumnForms, s: &str) -> bool {
        forms
            .iter()
            .flatten()
            .any(|r| matches!(r, ColumnRange::Equal(ConstraintValue::Raw(LiteralValue::String(v))) if v == s))
    }
    fn has_num_form(forms: &ColumnForms, x: f64) -> bool {
        forms.iter().flatten().any(
            |r| matches!(r, ColumnRange::Equal(ConstraintValue::Raw(LiteralValue::Float(n))) if *n == NotNan::new(x).unwrap()),
        )
    }

    /// What a row image knows of a column decides how it probes: a NULL it
    /// knows of as `Null`, a column it does not know as the wildcard.
    #[test]
    fn test_row_value_forms_follow_what_the_image_knows() {
        let t = point_table();
        let row = [bs("7"), None, bs("t")];
        let null = |forms: ColumnForms| matches!(forms, [Some(ColumnRange::Null), None, None]);
        let unknown =
            |forms: ColumnForms| matches!(forms, [Some(ColumnRange::Unknown), None, None]);

        assert!(null(row_value_forms(&t, ProbeRow::Complete(&row), "name")));
        assert!(
            unknown(row_value_forms(&t, ProbeRow::Complete(&row[..2]), "active")),
            "a row narrower than the table does not know the column"
        );

        let partial = ProbeRow::Partial {
            row: &row,
            known: &[1],
        };
        assert!(null(row_value_forms(&t, partial, "name")));
        assert!(unknown(row_value_forms(&t, partial, "id")));
        assert!(unknown(row_value_forms(&t, partial, "active")));

        let key_only = ProbeRow::KeyOnly(&row);
        assert!(has_num_form(&row_value_forms(&t, key_only, "id"), 7.0));
        assert!(unknown(row_value_forms(&t, key_only, "name")));
        assert!(unknown(row_value_forms(&t, key_only, "active")));
    }

    /// A NULL the row image knows of reaches only the entries no comparison
    /// placed, since every comparison is false on it; a column the image does
    /// not know still reaches every entry constraining it.
    #[test]
    fn test_point_probe_null_matches_no_comparison() {
        let t = point_table();
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        let name_is_null = || null_test("name", NullTest::IsNull);
        // A bound of a byte-ordered column, so the range is placed by value.
        let after_a = || {
            let bound = ConstraintValue::of_column(
                ColumnCompare::new(&Type::TEXT, TextOrder::Bytes),
                text("a"),
            );
            gt("name", bound)
        };
        idx.insert(fp(1), &ranges(&[eq("name", text("x"))]));
        idx.insert(
            fp(2),
            &ranges(&[any_of("name", vec![text("x"), text("y")])]),
        );
        idx.insert(fp(3), &ranges(&[after_a()]));
        idx.insert(fp(4), &ranges(&[eq("id", int(7)), eq("name", text("x"))]));
        idx.insert(fp(5), &ranges(&[eq("id", int(7)), after_a()]));
        idx.insert(fp(6), &ranges(&[name_is_null()]));
        idx.insert(fp(7), &ranges(&[eq("id", int(7)), name_is_null()]));
        idx.insert(
            fp(8),
            &ranges(&[cast_eq("name", CastTarget::Int4, int(42))]),
        );
        idx.insert(fp(9), &ranges(&[eq("id", int(7))]));
        idx.insert(fp(10), &ranges(&[]));
        idx.insert(fp(11), &ranges(&[eq("id", int(8)), name_is_null()]));

        let row = [bs("7"), None, bs("t")];
        let null = idx.candidates_point(|c| row_value_forms(&t, ProbeRow::Complete(&row), c));
        assert_eq!(null, fps([6, 7, 8, 9, 10]));

        let name_unknown = ProbeRow::Partial {
            row: &row,
            known: &[0],
        };
        let unknown = idx.candidates_point(|c| row_value_forms(&t, name_unknown, c));
        assert_eq!(unknown, fps([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]));
    }

    #[test]
    fn test_row_value_forms_coercion() {
        let t = point_table();
        let row = [bs("200"), bs("alice"), bs("t")];

        // numeric column "200" → BOTH the String and Float forms (an entry may
        // be keyed under either, e.g. `id = 200` vs `id::text = '200'`).
        let id = row_value_forms(&t, ProbeRow::Complete(&row), "id");
        assert!(has_str_form(&id, "200"));
        assert!(has_num_form(&id, 200.0));

        // text column "alice" → String form only (not numerically parseable).
        let name = row_value_forms(&t, ProbeRow::Complete(&row), "name");
        assert!(has_str_form(&name, "alice"));
        assert!(!name.iter().flatten().any(|r| matches!(
            r,
            ColumnRange::Equal(ConstraintValue::Raw(LiteralValue::Float(_)))
        )));

        // bool column "t" → String("t") plus Boolean(true).
        let active = row_value_forms(&t, ProbeRow::Complete(&row), "active");
        assert!(has_str_form(&active, "t"));
        assert!(active.iter().flatten().any(|r| matches!(
            r,
            ColumnRange::Equal(ConstraintValue::Raw(LiteralValue::Boolean(true)))
        )));

        // A column the table does not have → [Unknown] (wildcard).
        assert!(matches!(
            row_value_forms(&t, ProbeRow::Complete(&row), "nope"),
            [Some(ColumnRange::Unknown), None, None]
        ));

        // Text the column's type does not read has no key → [Unknown].
        let bad_row = [bs("abc"), bs("bob"), bs("f")];
        assert!(matches!(
            row_value_forms(&t, ProbeRow::Complete(&bad_row), "id"),
            [Some(ColumnRange::Unknown), None, None]
        ));
    }

    #[test]
    fn test_row_value_forms_drives_point_probe() {
        let t = point_table();
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        idx.insert(fp(1), &ranges(&[eq("id", int(200))]));
        idx.insert(fp(2), &ranges(&[eq("id", int(7))]));

        let row = [bs("200"), bs("alice"), bs("t")];
        let got = idx.candidates_point(|c| row_value_forms(&t, ProbeRow::Complete(&row), c));
        assert!(got.contains(&fp(1)));
        assert!(!got.contains(&fp(2)));
    }

    // Regression: a numeric column can hold a String-literal constraint via an
    // identity `::text` cast (`val::text = '42'` → `Comparison(val, Eq,
    // String("42"))`). The point probe must find it through the String form,
    // while still finding ordinary `Num`-keyed entries through the Float form.

    #[test]
    fn test_point_probe_numeric_column_string_literal_equality() {
        let t = point_table();
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        idx.insert(fp(1), &ranges(&[eq("id", text("200"))])); // id::text = '200' → String
        idx.insert(fp(2), &ranges(&[eq("id", int(200))])); // id = 200 → Num
        idx.insert(fp(3), &ranges(&[eq("id", text("7"))])); // non-matching String

        let row = [bs("200"), bs("alice"), bs("t")];
        let got = idx.candidates_point(|c| row_value_forms(&t, ProbeRow::Complete(&row), c));
        assert!(
            got.contains(&fp(1)),
            "String('200') entry found via the String form"
        );
        assert!(
            got.contains(&fp(2)),
            "Integer(200) entry found via the Float form"
        );
        assert!(
            !got.contains(&fp(3)),
            "String('7') entry must not match a '200' row"
        );
    }

    /// A plain string bound's order is its collation's, not its bytes'
    /// (PGC-446): the range is opaque to the probe, so a row on either side
    /// of the bound in byte order stays a candidate for the precise check.
    #[test]
    fn test_point_probe_string_range_is_never_excluded_by_bytes() {
        let t = point_table();
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        idx.insert(fp(1), &ranges(&[lt("name", text("B"))])); // name < 'B'

        for name in ["A", "a", "C"] {
            let row = [bs("1"), bs(name), bs("t")];
            let got = idx.candidates_point(|c| row_value_forms(&t, ProbeRow::Complete(&row), c));
            assert!(got.contains(&fp(1)), "{name:?} must stay a candidate");
        }
    }

    /// A bound that is a value of a byte-ordered column orders by bytes, so
    /// the probe walks the `Str` region and excludes by them.
    #[test]
    fn test_point_probe_ordered_text_range_excludes_by_bytes() {
        let t = point_table();
        let mut idx = ConstraintIndex::<Fingerprint>::new();
        let bound = ConstraintValue::of_column(
            ColumnCompare::new(&Type::TEXT, TextOrder::Bytes),
            text("B"),
        );
        idx.insert(fp(1), &ranges(&[lt("name", bound)])); // name < 'B'

        let row = [bs("1"), bs("A"), bs("t")];
        let got = idx.candidates_point(|c| row_value_forms(&t, ProbeRow::Complete(&row), c));
        assert!(got.contains(&fp(1)), "'A' < 'B' in bytes");

        let row_hi = [bs("1"), bs("a"), bs("t")];
        let got_hi = idx.candidates_point(|c| row_value_forms(&t, ProbeRow::Complete(&row_hi), c));
        assert!(!got_hi.contains(&fp(1)), "'a' > 'B' in bytes");
    }
}
