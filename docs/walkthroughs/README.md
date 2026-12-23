# Walkthroughs

Worked examples that trace one subsystem end to end on concrete inputs. They complement the ADRs (`../../ADR/`), which record *why* a design was chosen and deliberately stay free of implementation narrative. A walkthrough shows *how* the pieces act on a small example, with the intermediate state spelled out.

Conventions:

- One file per walkthrough, named for the subsystem.
- Each walkthrough names the test that mirrors its example, so a behavior change fails the test and flags the prose for update.
- Link the walkthrough from the Implementation Notes of the ADRs it illustrates.

| Walkthrough | Subsystem | Mirrored by |
|---|---|---|
| [subsumption-index.md](subsumption-index.md) | Constraint-containment index, region probe, precise subsumption check (ADR-024/029/030/037) | `test_walkthrough_two_parents_four_queries` in `src/query/constraint_index/tests.rs` |
| [query-tree.md](query-tree.md) | The rope query tree: conversion, views, bindings and a rewrite (ADR-057) | `test_positions_follow_pre_order_lengths` and `test_same_shape_rewrite_shares_every_other_node` in `src/query/ast/rope/tests.rs` |
| [extended-protocol-unit.md](extended-protocol-unit.md) | Extended protocol: a prepare and its execution in two writes, through the exchange queue, the session and the unit plan (ADR-075) | `test_unnamed_statement_described_before_a_flush_hits` in `tests/unnamed_statement_test.rs` |
| [long-portal.md](long-portal.md) | A paged read in a block over a result the cache holds part of, whose first rows the cache stores and whose rest origin's portal answers: the prefix, the two probes, the first page's proof, the handover (ADR-076/077) | `test_long_portal_is_answered_from_kept_rows_then_by_origin` in `tests/stored_portal_test.rs` |
