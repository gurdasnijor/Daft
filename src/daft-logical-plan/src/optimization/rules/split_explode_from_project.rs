use common_error::DaftResult;
use common_treenode::{Transformed, TreeNode, TreeNodeRecursion};
use daft_dsl::{Expr, ExprRef, functions::scalar::ScalarFn, resolved_col};

use crate::{
    LogicalPlan, LogicalPlanRef,
    ops::{Explode, Project},
    optimization::rules::OptimizerRule,
};

#[derive(Debug)]
pub struct SplitExplodeFromProject {}

impl SplitExplodeFromProject {
    pub fn new() -> Self {
        Self {}
    }
}

fn is_explode(expr: &ExprRef) -> bool {
    matches!(expr.as_ref(), Expr::ScalarFn(ScalarFn::Builtin(sf)) if sf.is_function_type::<daft_functions_list::Explode>())
}

/// Whether an explode sits inside a larger expression, such as `explode(a) + 1`.
fn explodes_inside(expr: &ExprRef) -> bool {
    let mut unaliased = expr;
    while let Expr::Alias(inner, _) = unaliased.as_ref() {
        unaliased = inner;
    }
    !is_explode(unaliased) && unaliased.exists(is_explode)
}

/// Splits a projection in which an explode sits inside a larger expression.
///
/// The lists are computed first under names of their own, then exploded, and
/// the expressions around them are evaluated on the exploded rows. `None`
/// when the explodes cannot share one Explode, which leaves the plan as it was.
fn split_explodes_inside(projection: &Project) -> DaftResult<Option<LogicalPlanRef>> {
    let input_schema = projection.input.schema();
    let mut ignore_empty_and_null: Option<bool> = None;
    let mut lists: Vec<ExprRef> = Vec::new();
    let mut supported = true;
    let mut rewritten = Vec::with_capacity(projection.projection.len());
    for expr in &projection.projection {
        let name = expr.get_name(&input_schema)?;
        let around = expr.clone().transform_down(|e| {
            let Expr::ScalarFn(ScalarFn::Builtin(sf)) = e.as_ref() else {
                return Ok(Transformed::no(e));
            };
            if !sf.is_function_type::<daft_functions_list::Explode>() {
                return Ok(Transformed::no(e));
            }
            let flag = match sf.inputs.iter().nth(1) {
                None => Some(false),
                Some(arg) => arg.inner().as_literal().and_then(|l| l.as_bool()),
            };
            if flag.is_none() || ignore_empty_and_null.is_some_and(|seen| Some(seen) != flag) {
                supported = false;
                return Ok(Transformed::new(e, false, TreeNodeRecursion::Stop));
            }
            ignore_empty_and_null = flag;
            let column = format!("__explode_{}", lists.len());
            let list = sf
                .inputs
                .first()
                .expect("explode should have exactly one input argument");
            lists.push(list.alias(column.clone()));
            // The list is computed below the Explode, so nothing inside it is visited here.
            Ok(Transformed::new(
                resolved_col(column),
                true,
                TreeNodeRecursion::Jump,
            ))
        })?;
        rewritten.push((around.data, around.transformed, name));
    }
    if !supported {
        return Ok(None);
    }

    let to_explode = (0..lists.len())
        .map(|i| resolved_col(format!("__explode_{i}")))
        .collect();
    let columns = input_schema.field_names().map(resolved_col);
    let with_lists = Project::try_new(projection.input.clone(), columns.chain(lists).collect())?;
    let exploded: LogicalPlanRef = Explode::try_new(
        with_lists.into(),
        to_explode,
        ignore_empty_and_null.unwrap_or(false),
        None,
    )?
    .into();
    let exploded_schema = exploded.schema();
    let around = rewritten
        .into_iter()
        .map(|(expr, changed, name)| {
            // An unnamed expression took its name from a column inside the explode.
            Ok(if changed && expr.get_name(&exploded_schema)? != name {
                expr.alias(name)
            } else {
                expr
            })
        })
        .collect::<DaftResult<Vec<_>>>()?;
    Ok(Some(Project::try_new(exploded, around)?.into()))
}

impl OptimizerRule for SplitExplodeFromProject {
    fn try_optimize(&self, plan: LogicalPlanRef) -> DaftResult<Transformed<LogicalPlanRef>> {
        plan.transform_down(|node| {
            let LogicalPlan::Project(projection) = node.as_ref() else {
                return Ok(Transformed::no(node));
            };

            if projection.projection.iter().any(explodes_inside) {
                return Ok(match split_explodes_inside(projection)? {
                    Some(split) => Transformed::yes(split),
                    None => Transformed::no(node),
                });
            }

            let input_schema = projection.input.schema();

            let mut ignore_empty_and_null: Option<bool> = None;
            let mut to_explode = Vec::new();
            let new_projection = projection
                .projection
                .iter()
                .map(|expr| {
                    let name = expr.get_name(&input_schema)?;
                    let mut unaliased_expr = expr;
                    while let Expr::Alias(inner, _) = unaliased_expr.as_ref() {
                        unaliased_expr = inner;
                    }

                    if let Expr::ScalarFn(ScalarFn::Builtin(sf)) = unaliased_expr.as_ref()
                        && sf.is_function_type::<daft_functions_list::Explode>()
                    {
                        let current_ignore_empty_and_null = if sf.inputs.len() == 2 {
                            match sf
                                .inputs
                                .iter()
                                .nth(1)
                                .unwrap()
                                .inner()
                                .as_literal()
                                .and_then(|l| l.as_bool())
                            {
                                Some(b) => b,
                                None => return Ok(expr.clone()), // Cannot optimize non-literal ignore_empty_and_null
                            }
                        } else {
                            false
                        };

                        if let Some(d) = ignore_empty_and_null {
                            if d != current_ignore_empty_and_null {
                                // Conflicting ignore_empty_and_null flags, cannot optimize into single Explode
                                return Ok(expr.clone());
                            }
                        } else {
                            ignore_empty_and_null = Some(current_ignore_empty_and_null);
                        }

                        let inner = sf
                            .inputs
                            .first()
                            .expect("explode should have exactly one input argument");

                        let inner = if inner.get_name(&input_schema)? != name {
                            inner.alias(name.clone())
                        } else {
                            inner.clone()
                        };

                        to_explode.push(resolved_col(name));

                        Ok(inner)
                    } else {
                        Ok(expr.clone())
                    }
                })
                .collect::<DaftResult<Vec<_>>>()?;

            if to_explode.is_empty() {
                Ok(Transformed::no(node))
            } else {
                // Explode columns with inconsistent `ignore_empty_and_null` flags are skipped (kept as scalar
                // functions in the projection). Only columns with consistent `ignore_empty_and_null` are
                // extracted into the Explode operator.
                let ignore_empty_and_null = ignore_empty_and_null.unwrap_or(false);

                Ok(Transformed::yes(
                    Explode::try_new(
                        Project::try_new(projection.input.clone(), new_projection)?.into(),
                        to_explode,
                        ignore_empty_and_null,
                        None,
                    )?
                    .into(),
                ))
            }
        })
    }
}
