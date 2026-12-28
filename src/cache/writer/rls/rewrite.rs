//! The tree rewrite: each secured reference's predicate ANDed onto the
//! WHERE of the SELECT it belongs to.

use std::collections::HashMap;

use ecow::EcoString;

use super::{InlinedPolicy, ReferencePredicate, rls_refusal, tree_emit_mapped};
use crate::cache::{CacheError, CacheResult};
use crate::query::ast::rope::{
    Body, NodeKind, NodeRef, QueryTree, Select, Source, TreeBuilder, View, Where,
};
use crate::query::ast::{BinaryOp, JoinType, LiteralValue, NodeId};
use crate::query::resolve::ResolvedQuery;

/// `bound` with each reference's predicate ANDed onto the WHERE of the
/// SELECT it belongs to.
pub(super) fn rls_rewrite(
    bound: &ResolvedQuery,
    predicates: &HashMap<NodeId, ReferencePredicate>,
) -> CacheResult<QueryTree> {
    let plan = select_plan(bound.tree(), predicates)?;
    let mut inliner = Inliner {
        builder: TreeBuilder::over(bound.tree()),
        plan: &plan,
        predicates,
    };
    inliner.emit(bound.tree().root().node_ref());
    Ok(inliner.builder.finish().0)
}

/// Which SELECT each secured reference belongs to, and so takes its
/// predicate in its WHERE. A reference on the nullable side of an outer
/// join cannot take it there (origin filters the relation before the join
/// preserves the other side's rows), so such a read is refused.
fn select_plan(
    tree: &QueryTree,
    predicates: &HashMap<NodeId, ReferencePredicate>,
) -> CacheResult<HashMap<NodeId, Vec<NodeId>>> {
    let mut plan: HashMap<NodeId, Vec<NodeId>> = HashMap::new();
    let selects = tree
        .root()
        .node_ref()
        .subtree()
        .filter(|node| matches!(node.kind(), NodeKind::Select { .. }));
    for node in selects {
        let select = Select::from_ref(node);
        let secured = select_secured_references(select, predicates)?;
        if !secured.is_empty() {
            plan.insert(select.id(), secured);
        }
    }
    Ok(plan)
}

/// The references in `select`'s own FROM that take a predicate.
fn select_secured_references(
    select: Select<'_>,
    predicates: &HashMap<NodeId, ReferencePredicate>,
) -> CacheResult<Vec<NodeId>> {
    let mut references = Vec::new();
    for source in select.from() {
        source_references(source, false, &mut references);
    }
    let mut secured = Vec::new();
    for (reference, nullable) in references {
        if !predicates.contains_key(&reference) {
            continue;
        }
        if nullable {
            return Err(rls_refusal(CacheError::RlsUnsupported {
                reason: "a secured relation on the nullable side of an outer join",
            }));
        }
        secured.push(reference);
    }
    Ok(secured)
}

/// The base table references under `source` with whether each sits on a
/// side an outer join can null.
fn source_references(source: Source<'_>, nullable: bool, out: &mut Vec<(NodeId, bool)>) {
    match source {
        Source::Table(table) => out.push((table.id(), nullable)),
        Source::Join(join) => {
            let (left_nullable, right_nullable) = match join.join_type() {
                JoinType::Inner => (false, false),
                JoinType::Left => (false, true),
                JoinType::Right => (true, false),
                JoinType::Full => (true, true),
            };
            source_references(join.left(), nullable || left_nullable, out);
            source_references(join.right(), nullable || right_nullable, out);
        }
        // A derived table's own SELECT is planned on its own.
        Source::Subquery(_) | Source::CteRef(_) => {}
    }
}

/// The rewrite: the base tree with each planned SELECT re-emitted, its
/// WHERE extended by the predicates of the secured references it holds.
struct Inliner<'t, 'p> {
    builder: TreeBuilder<'t>,
    plan: &'p HashMap<NodeId, Vec<NodeId>>,
    predicates: &'p HashMap<NodeId, ReferencePredicate>,
}

impl<'t> Inliner<'t, '_> {
    fn emit(&mut self, node: NodeRef<'t>) {
        if let Some(references) = self.plan.get(&node.id()) {
            self.select_emit(Select::from_ref(node), references);
        } else if !self.plan_within(node) {
            self.builder.keep(node.id());
        } else {
            let open = self.builder.open(node.kind().clone());
            for child in node.children() {
                self.emit(child);
            }
            self.builder.close(open);
        }
    }

    /// Whether a planned SELECT lies under `node`.
    fn plan_within(&self, node: NodeRef<'t>) -> bool {
        let start = node.id().index();
        let end = node.end() as usize;
        self.plan
            .keys()
            .any(|select| select.index() > start && select.index() < end)
    }

    fn select_emit(&mut self, select: Select<'t>, references: &[NodeId]) {
        let mut kind = select.node_ref().kind().clone();
        if let NodeKind::Select { has_where, .. } = &mut kind {
            *has_where = true;
        }
        let open = self.builder.open(kind);
        for item in select.items().into_iter().flatten() {
            self.emit(item.node_ref());
        }
        for source in select.from() {
            self.emit(source.node_ref());
        }
        let existing = select.where_clause();
        let count = usize::from(existing.is_some()) + references.len();
        self.where_chain_emit(existing, references, count);
        for column in select.group_by() {
            self.emit(column.node_ref());
        }
        if let Some(having) = select.having() {
            self.emit(having.node_ref());
        }
        self.builder.close(open);
    }

    /// The first `count` conjuncts (the existing WHERE, then one predicate
    /// per reference) as a left-associated AND chain.
    fn where_chain_emit(
        &mut self,
        existing: Option<Where<'t>>,
        references: &[NodeId],
        count: usize,
    ) {
        if count > 1 {
            let open = self.builder.open(NodeKind::Binary { op: BinaryOp::And });
            self.where_chain_emit(existing, references, count - 1);
            self.conjunct_emit(existing, references, count - 1);
            self.builder.close(open);
        } else {
            self.conjunct_emit(existing, references, 0);
        }
    }

    /// Conjunct `index`: 0 is the existing WHERE when there is one, the
    /// rest the references' predicates in order.
    fn conjunct_emit(&mut self, existing: Option<Where<'t>>, references: &[NodeId], index: usize) {
        let reference = match existing {
            Some(existing) if index == 0 => {
                self.emit(existing.node_ref());
                return;
            }
            Some(_) => index - 1,
            None => index,
        };
        let Some(predicate) = references
            .get(reference)
            .and_then(|reference| self.predicates.get(reference))
        else {
            debug_assert!(false, "every planned reference has a predicate");
            self.builder
                .leaf(NodeKind::Literal(LiteralValue::Boolean(true)));
            return;
        };
        self.predicate_emit(predicate);
    }

    /// `(p1 OR p2 …) AND r1 AND r2 …`: the permissive policies ORed, the
    /// restrictive ones ANDed on, as origin combines them.
    fn predicate_emit(&mut self, predicate: &ReferencePredicate) {
        let permissive: Vec<&InlinedPolicy> = predicate.permissive.iter().collect();
        let restrictive: Vec<&InlinedPolicy> = predicate.restrictive.iter().collect();
        let mut opens = Vec::with_capacity(restrictive.len());
        for _ in &restrictive {
            opens.push(self.builder.open(NodeKind::Binary { op: BinaryOp::And }));
        }
        self.policies_chain_emit(&permissive, BinaryOp::Or, &predicate.qualifier);
        for (policy, open) in restrictive.iter().zip(opens.into_iter().rev()) {
            self.policy_emit(policy, &predicate.qualifier);
            self.builder.close(open);
        }
    }

    fn policies_chain_emit(
        &mut self,
        policies: &[&InlinedPolicy],
        op: BinaryOp,
        qualifier: &EcoString,
    ) {
        let Some((last, init)) = policies.split_last() else {
            return;
        };
        if init.is_empty() {
            self.policy_emit(last, qualifier);
            return;
        }
        let open = self.builder.open(NodeKind::Binary { op });
        self.policies_chain_emit(init, op, qualifier);
        self.policy_emit(last, qualifier);
        self.builder.close(open);
    }

    /// A policy's WHERE, its own column references qualified by the
    /// reference's name. A source inside the policy (a subquery's table or
    /// alias) spelled like that name would capture them, so such a source
    /// is renamed, with the references to it, before the policy is emitted.
    fn policy_emit(&mut self, policy: &InlinedPolicy, qualifier: &EcoString) {
        let Body::Select(select) = policy.tree.root().body() else {
            debug_assert!(false, "a policy qual is parsed as a SELECT");
            return;
        };
        let Some(where_clause) = select.where_clause() else {
            debug_assert!(false, "a policy qual is parsed with a WHERE");
            return;
        };
        let shadowed = where_clause
            .node_ref()
            .subtree()
            .any(|node| source_qualifier(node.kind()).is_some_and(|name| name == qualifier));
        let respell = PolicyRespell {
            policy,
            qualifier,
            shadowed,
            renamed: EcoString::from(SHADOW_RENAME),
        };
        tree_emit_mapped(&mut self.builder, where_clause.node_ref(), &|node| {
            respell.kind_of(node)
        });
    }
}

/// How a policy's nodes are respelled under a reference's qualifier.
struct PolicyRespell<'a> {
    policy: &'a InlinedPolicy,
    qualifier: &'a EcoString,
    /// A source inside the policy is spelled like the qualifier.
    shadowed: bool,
    renamed: EcoString,
}

impl PolicyRespell<'_> {
    fn kind_of(&self, node: NodeRef<'_>) -> Option<NodeKind> {
        self.own_column_qualified(node)
            .or_else(|| self.shadow_renamed(node.kind()))
    }

    fn own_column_qualified(&self, node: NodeRef<'_>) -> Option<NodeKind> {
        let NodeKind::Column { column, .. } = node.kind() else {
            return None;
        };
        self.policy
            .own_columns
            .contains(&node.id())
            .then(|| NodeKind::Column {
                table: Some(self.qualifier.clone()),
                column: column.clone(),
            })
    }

    /// The shadowing source, or a reference to it, under the rename.
    fn shadow_renamed(&self, kind: &NodeKind) -> Option<NodeKind> {
        if !self.shadowed {
            return None;
        }
        if let NodeKind::Column {
            table: Some(table),
            column,
        } = kind
            && table == self.qualifier
        {
            return Some(NodeKind::Column {
                table: Some(self.renamed.clone()),
                column: column.clone(),
            });
        }
        if source_qualifier(kind) != Some(self.qualifier) {
            return None;
        }
        source_renamed(kind, &self.renamed)
    }
}

/// The alias a source inside a policy is renamed to when it would shadow
/// the outer reference's qualifier. Not an identifier a client would write.
const SHADOW_RENAME: &str = "__pgcache_rls";

/// The name a FROM source's columns are qualified by, when the node is one.
fn source_qualifier(kind: &NodeKind) -> Option<&EcoString> {
    if let NodeKind::Table { name, alias, .. } = kind {
        return Some(if alias.is_empty() { name } else { alias });
    }
    if let NodeKind::Subquery { alias, .. } | NodeKind::CteRef { alias, .. } = kind {
        return alias.as_ref();
    }
    None
}

/// A FROM source under the alias `renamed`; `None` for any other node.
fn source_renamed(kind: &NodeKind, renamed: &EcoString) -> Option<NodeKind> {
    if let NodeKind::Table {
        schema,
        name,
        alias_column_count,
        ..
    } = kind
    {
        return Some(NodeKind::Table {
            schema: schema.clone(),
            name: name.clone(),
            alias: renamed.clone(),
            alias_column_count: *alias_column_count,
        });
    }
    if let NodeKind::Subquery {
        lateral,
        alias_column_count,
        kind: subquery_kind,
        ..
    } = kind
    {
        return Some(NodeKind::Subquery {
            lateral: *lateral,
            alias: Some(renamed.clone()),
            alias_column_count: *alias_column_count,
            kind: *subquery_kind,
        });
    }
    if let NodeKind::CteRef {
        cte_name,
        column_alias_count,
        materialization,
        alias_column_count,
        ..
    } = kind
    {
        return Some(NodeKind::CteRef {
            cte_name: cte_name.clone(),
            column_alias_count: *column_alias_count,
            materialization: *materialization,
            alias: Some(renamed.clone()),
            alias_column_count: *alias_column_count,
        });
    }
    None
}
