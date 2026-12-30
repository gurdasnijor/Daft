//! Which materialized views read which, and running work over them in that order.

use std::{
    collections::BTreeMap,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::mpsc,
};

use indexmap::IndexMap;
use petgraph::{Direction, graphmap::DiGraphMap};

/// The stack of a thread that runs work over a view.
///
/// Planning a view's query recurses as deep as the query nests. A view refreshed
/// alone is planned by the thread that called `sql`, usually on the main
/// thread's 8 MiB. Rust gives a new thread 2 MiB, on which a query that
/// refreshes alone can overflow when it is refreshed with other views.
const STACK_BYTES: usize = 8 * 1024 * 1024;

/// The views of one refresh, by their position in the map they came from. An
/// edge leads from a view to a view that reads it.
pub(crate) struct ViewGraph {
    reads: DiGraphMap<usize, ()>,
}

impl ViewGraph {
    /// `views` is keyed by qualified name, and `sources` gives the qualified
    /// names a view's query reads. A source that is not one of the views is a
    /// table, or a view outside this refresh, and adds no edge.
    pub fn new<T>(
        views: &IndexMap<String, T>,
        sources: impl Fn(&T) -> &BTreeMap<String, Option<String>>,
    ) -> Self {
        let mut reads = DiGraphMap::new();
        for view in 0..views.len() {
            reads.add_node(view);
        }
        for (view, value) in views.values().enumerate() {
            for source in sources(value).keys() {
                if let Some(source) = views.get_index_of(source) {
                    reads.add_edge(source, view, ());
                }
            }
        }
        Self { reads }
    }

    /// Runs `run` for each view once the views it reads have finished, and
    /// for views that do not read each other at the same time.
    ///
    /// `run` is told the name of a view it reads whose result `blocks`, when
    /// there is one. The results come back in the order the views finished. A
    /// view on a cycle, or that reads one, is never ready: those follow, as
    /// they went in.
    pub fn run<T: Send, R: Send>(
        &self,
        views: IndexMap<String, T>,
        run: impl Fn(&str, T, Option<&str>) -> R + Sync,
        blocks: impl Fn(&R) -> bool + Sync,
    ) -> Vec<(String, Result<R, T>)> {
        let (names, mut waiting_views): (Vec<String>, Vec<Option<T>>) = views
            .into_iter()
            .map(|(name, view)| (name, Some(view)))
            .unzip();
        // The views each view still waits for.
        let mut unfinished: Vec<usize> = (0..names.len())
            .map(|view| {
                self.reads
                    .neighbors_directed(view, Direction::Incoming)
                    .count()
            })
            .collect();
        let mut results: Vec<Option<R>> = names.iter().map(|_| None).collect();
        let mut finished_order = vec![];

        if let ([name], [0]) = (names.as_slice(), unfinished.as_slice()) {
            // One view needs no other thread.
            results[0] = waiting_views[0].take().map(|view| run(name, view, None));
            finished_order.push(0);
        } else {
            let in_order = || {
                std::thread::scope(|scope| {
                    let (finished, finishes) = mpsc::channel();
                    let mut blocked_by: Vec<Option<usize>> = vec![None; names.len()];
                    let mut ready: Vec<usize> = (0..names.len())
                        .filter(|view| unfinished[*view] == 0)
                        .collect();
                    let mut running = 0;
                    loop {
                        for view in ready.drain(..) {
                            let Some(waiting) = waiting_views[view].take() else {
                                continue;
                            };
                            let name = names[view].as_str();
                            let blocked = blocked_by[view].map(|source| names[source].as_str());
                            let (finished, run) = (finished.clone(), &run);
                            let work = move || {
                                let result =
                                    catch_unwind(AssertUnwindSafe(|| run(name, waiting, blocked)));
                                // The receiver outlives every refresh it started.
                                let _ = finished.send((view, result));
                            };
                            std::thread::Builder::new()
                                .stack_size(STACK_BYTES)
                                .spawn_scoped(scope, work)
                                .expect("failed to spawn thread");
                            running += 1;
                        }
                        if running == 0 {
                            break;
                        }
                        let Ok((view, result)) = finishes.recv() else {
                            break;
                        };
                        running -= 1;
                        let result = result.unwrap_or_else(|panic| resume_unwind(panic));
                        let blocking = blocks(&result);
                        results[view] = Some(result);
                        finished_order.push(view);
                        for reader in self.reads.neighbors_directed(view, Direction::Outgoing) {
                            if blocking && blocked_by[reader].is_none() {
                                blocked_by[reader] = Some(view);
                            }
                            unfinished[reader] -= 1;
                            if unfinished[reader] == 0 {
                                ready.push(reader);
                            }
                        }
                    }
                });
            };
            without_interpreter(in_order);
        }

        let mut names: Vec<Option<String>> = names.into_iter().map(Some).collect();
        let finished = finished_order
            .into_iter()
            .filter_map(|view| Some((names[view].take()?, Ok(results[view].take()?))));
        let mut in_order: Vec<_> = finished.collect();
        let not_run = names.into_iter().zip(waiting_views);
        in_order.extend(not_run.filter_map(|(name, view)| Some((name?, Err(view?)))));
        in_order
    }
}

/// Waits without holding the Python interpreter, which the work being waited for calls into.
pub(crate) fn without_interpreter<R: Send>(wait: impl FnOnce() -> R + Send) -> R {
    #[cfg(feature = "python")]
    {
        pyo3::Python::attach(|py| py.detach(wait))
    }
    #[cfg(not(feature = "python"))]
    {
        wait()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn views(reads: &[(&str, &[&str])]) -> IndexMap<String, BTreeMap<String, Option<String>>> {
        reads
            .iter()
            .map(|(name, sources)| {
                let sources = sources.iter().map(|s| ((*s).to_string(), None)).collect();
                ((*name).to_string(), sources)
            })
            .collect()
    }

    /// Runs every view, recording the order they finished in. `fails` names the views whose result blocks.
    fn finish_order(
        reads: &[(&str, &[&str])],
        fails: &[&str],
    ) -> (Vec<String>, Vec<(String, Result<Option<String>, ()>)>) {
        let views = views(reads);
        let graph = ViewGraph::new(&views, |sources| sources);
        let order = Mutex::new(vec![]);
        let results = graph.run(
            views,
            |name, _, blocked| {
                order.lock().unwrap().push(name.to_string());
                if fails.contains(&name) {
                    Some(name.to_string())
                } else {
                    blocked.map(str::to_string)
                }
            },
            Option::is_some,
        );
        let results = results
            .into_iter()
            .map(|(name, result)| (name, result.map_err(|_| ())))
            .collect();
        (order.into_inner().unwrap(), results)
    }

    #[test]
    fn a_view_runs_after_the_views_it_reads() {
        let (order, results) = finish_order(
            &[
                ("top", &["mid", "table"]),
                ("mid", &["base"]),
                ("base", &["table"]),
            ],
            &[],
        );
        assert_eq!(order, ["base", "mid", "top"]);
        // Results come back in the order the views finished.
        let names: Vec<_> = results.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, ["base", "mid", "top"]);
        assert!(results.iter().all(|(_, result)| *result == Ok(None)));
    }

    #[test]
    fn unrelated_views_run_at_the_same_time() {
        let views = views(&[("a", &["table"]), ("b", &["table"])]);
        let graph = ViewGraph::new(&views, |sources| sources);
        // Each view waits for the other to arrive, so one at a time would never finish.
        let meeting = std::sync::Barrier::new(2);
        let results = graph.run(views, |_, _, _| meeting.wait().is_leader(), |_| false);
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn a_blocking_result_is_passed_to_the_views_that_read_it() {
        let (_, results) = finish_order(
            &[
                ("base", &[]),
                ("mid", &["base"]),
                ("top", &["mid"]),
                ("other", &[]),
            ],
            &["base"],
        );
        let blocked: BTreeMap<_, _> = results
            .iter()
            .map(|(name, result)| (name.as_str(), result.clone().unwrap()))
            .collect();
        // `top` is blocked by `mid`, which `base` blocked.
        let expected = [
            ("base", Some("base".to_string())),
            ("mid", Some("base".to_string())),
            ("other", None),
            ("top", Some("mid".to_string())),
        ];
        assert_eq!(blocked, BTreeMap::from(expected));
    }

    #[test]
    fn views_on_a_cycle_and_their_readers_are_not_run() {
        let (order, results) = finish_order(
            &[
                ("a", &["b"]),
                ("b", &["a"]),
                ("reader", &["a"]),
                ("free", &[]),
            ],
            &[],
        );
        assert_eq!(order, ["free"]);
        let not_run: Vec<_> = results
            .iter()
            .filter(|(_, result)| result.is_err())
            .map(|(name, _)| name.as_str())
            .collect();
        assert_eq!(not_run, ["a", "b", "reader"]);
    }
}
