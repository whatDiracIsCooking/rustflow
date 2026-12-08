//! Acceptance cases for
//! [`Executor::scope_graph`](rustflow::Executor::scope_graph), issue #476.
//!
//! No `//!` provenance line: upstream's own idiom here is a stack
//! `tf::Taskflow` plus `corun`, whose captures are the caller's to keep alive,
//! and nothing in upstream's suite tests a join it does not make. These cases
//! sit beside `tests/executor_scope.rs`, which holds
//! [`Executor::scope`](rustflow::Executor::scope)'s, and answer the issue's
//! own list: borrowed state split across the tasks with the edges honoured,
//! the call made from a graph task and from an async task, `NotAWorker` off a
//! worker with the builder never called, a panicking task against the
//! successors it leaves unstarted, a panic in the builder itself, a nested
//! call, a cancelled outer run, conditioners, the observers and the dump.

use std::fmt::Write as _;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rustflow::observer::chrome::ChromeObserver;
use rustflow::prelude::*;
use rustflow::{CorunError, Executor};

#[path = "common/cancel.rs"]
mod cancel;
#[path = "common/panics.rs"]
mod panics;
#[path = "common/spin.rs"]
mod spin;

use cancel::spin_until_cancelled;
use panics::assert_panicked_with;
use spin::spin_until;

/// A value whose [`Drop`] **writes through a borrow of the scoped graph's own
/// frame**, as `tests/executor_scope.rs`'s own does: a task skipped by the
/// cancellation a panicking sibling starts never calls its body, but the
/// graph's disposal drops that body, and this write has to have landed by the
/// time `scope_graph` is done with the frame.
struct FrameGuard<'a>(&'a mut usize);

impl Drop for FrameGuard<'_> {
    fn drop(&mut self) {
        *self.0 += 1;
    }
}

/// What one call of [`stages`] observed, so the assertions can be made off
/// the worker that ran it.
struct Observed {
    /// The order the stages ran in, one name per task body entered.
    order: Vec<String>,
    /// What the reduce stage wrote through its `&mut` borrow of the frame.
    total: u64,
    /// The per-task chunks of the caller's `&mut` slice.
    scratch: Vec<u64>,
}

/// The issue's own motivating shape, as library code several frames below a
/// task body: one broadcast task, one task per chunk, one reduce task, and
/// every one of them borrowing from this frame alone.
///
/// Three kinds of borrow, each where Rust puts it. `inputs` and `factor` are
/// read by more than one stage, so the one of them that is written travels as
/// an atomic; `scratch` is split into one disjoint `&mut` per middle task;
/// and `total` is written by the reduce task only, so a plain `&mut` into
/// this frame is all that stage needs.
fn stages(executor: &Executor, inputs: &[u64], chunk: usize) -> Observed {
    let order = Mutex::new(Vec::new());
    let factor = AtomicU64::new(0);
    let sums: Vec<AtomicU64> = inputs.iter().map(|_| AtomicU64::new(0)).collect();
    let mut scratch = vec![0u64; inputs.len()];
    let mut total = 0u64;

    {
        let (order, factor, sums) = (&order, &factor, &sums[..]);
        executor
            .scope_graph(|g| {
                let before = g.emplace(move || {
                    order.lock().unwrap().push(String::from("broadcast"));
                    factor.store(2, Ordering::Relaxed);
                });
                g.name(before, "broadcast");

                let middle: Vec<Task> = scratch
                    .chunks_mut(chunk)
                    .enumerate()
                    .map(|(index, part)| {
                        let task = g.emplace(move || {
                            order.lock().unwrap().push(format!("middle{index}"));
                            // The broadcast's write, which only the edge
                            // below makes visible in time.
                            let factor = factor.load(Ordering::Relaxed);
                            for (offset, slot) in part.iter_mut().enumerate() {
                                let input = inputs[index * chunk + offset];
                                *slot = input * factor;
                                sums[index * chunk + offset].store(*slot, Ordering::Relaxed);
                            }
                        });
                        g.name(task, format!("middle{index}"));
                        task
                    })
                    .collect();

                let after = g.emplace(|| {
                    order.lock().unwrap().push(String::from("reduce"));
                    total = sums.iter().map(|slot| slot.load(Ordering::Relaxed)).sum();
                });
                g.name(after, "reduce");

                g.precede(before, middle.iter().copied());
                g.succeed(after, middle.iter().copied());
            })
            .expect("called from a worker of this executor");
    }

    Observed {
        order: order.into_inner().unwrap(),
        total,
        scratch,
    }
}

/// Asserts `observed` is what [`stages`] over `inputs` must produce: the
/// edges honoured -- the broadcast first, the reduce last -- and every borrow
/// written back through.
fn assert_staged(observed: &Observed, inputs: &[u64], chunk: usize, context: &str) {
    let middles = inputs.len().div_ceil(chunk);
    assert_eq!(
        observed.order.len(),
        middles + 2,
        "{context}: every stage ran"
    );
    assert_eq!(
        observed.order.first().map(String::as_str),
        Some("broadcast"),
        "{context}: the broadcast ran before every middle task: {:?}",
        observed.order
    );
    assert_eq!(
        observed.order.last().map(String::as_str),
        Some("reduce"),
        "{context}: the reduce ran after every middle task: {:?}",
        observed.order
    );
    let mut seen: Vec<&str> = observed.order[1..=middles]
        .iter()
        .map(String::as_str)
        .collect();
    seen.sort_unstable();
    let expected: Vec<String> = (0..middles).map(|index| format!("middle{index}")).collect();
    assert_eq!(seen, expected, "{context}: one middle task per chunk");

    let doubled: Vec<u64> = inputs.iter().map(|input| input * 2).collect();
    assert_eq!(observed.scratch, doubled, "{context}: the `&mut` chunks");
    assert_eq!(
        observed.total,
        doubled.iter().sum::<u64>(),
        "{context}: the reduce wrote through its `&mut` borrow"
    );
}

/// The whole of the issue's first case: borrowed state split across the task
/// closures with the edges honoured, from the two places a worker runs user
/// code without a [`Runtime`] -- a plain task of a taskflow and an async task
/// -- on one to four workers, so the one-worker shape, where the calling
/// worker's own corun runs every task, is one of the four.
#[test]
fn a_scoped_graph_honours_its_edges_over_state_borrowed_from_the_calling_frame() {
    const INPUTS: [u64; 12] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];

    for workers in 1..=4 {
        let executor = Arc::new(Executor::new(workers));

        let mut taskflow = Taskflow::new();
        let from_graph = Arc::new(Mutex::new(None));
        taskflow.emplace({
            let executor = Arc::clone(&executor);
            let from_graph = Arc::clone(&from_graph);
            move || {
                let observed = stages(&executor, &INPUTS, 3);
                *from_graph.lock().unwrap() = Some(observed);
            }
        });
        executor.run(&taskflow).wait().expect("no task panicked");
        let observed = from_graph.lock().unwrap().take().expect("the task ran");
        assert_staged(
            &observed,
            &INPUTS,
            3,
            &format!("{workers} workers, graph task"),
        );

        let observed = executor
            .spawn({
                let executor = Arc::clone(&executor);
                move || stages(&executor, &INPUTS, 3)
            })
            .wait()
            .expect("no task panicked");
        assert_staged(
            &observed,
            &INPUTS,
            3,
            &format!("{workers} workers, async task"),
        );
    }
}

/// The builder's own return value comes back through the `Ok`, and a graph
/// with no tasks at all is a call that runs nothing and still returns it.
#[test]
fn a_scoped_graph_returns_the_builders_value_and_an_empty_graph_runs_nothing() {
    let executor = Arc::new(Executor::new(2));
    let answer = executor
        .spawn({
            let executor = Arc::clone(&executor);
            move || {
                let mut ran = 0usize;
                let answer = executor
                    .scope_graph(|g| {
                        let a = g.emplace(|| ran += 1);
                        g.linearize([a]);
                        "done"
                    })
                    .expect("called from a worker");
                assert_eq!(ran, 1);
                // An empty builder: nothing to schedule, and the value still
                // comes back.
                let empty = executor.scope_graph(|_| 7u8).expect("called from a worker");
                (answer, empty)
            }
        })
        .wait()
        .expect("no task panicked");
    assert_eq!(answer, ("done", 7));
}

/// Off a worker there is nothing to corun on: the call is
/// [`CorunError::NotAWorker`] and the builder is never called -- from the
/// thread that owns the executor, from a plain thread, and from a worker of a
/// *different* executor.
#[test]
fn a_scoped_graph_off_a_worker_is_not_a_worker_and_never_calls_its_builder() {
    let executor = Arc::new(Executor::new(2));
    let called = Arc::new(AtomicBool::new(false));

    let error = executor
        .scope_graph(|_| called.store(true, Ordering::Relaxed))
        .expect_err("the test thread is no worker");
    assert!(matches!(error, CorunError::NotAWorker));

    std::thread::scope(|threads| {
        threads.spawn(|| {
            let error = executor
                .scope_graph(|_| called.store(true, Ordering::Relaxed))
                .expect_err("a plain thread is no worker");
            assert!(matches!(error, CorunError::NotAWorker));
        });
    });

    let other = Executor::new(1);
    let refused = other
        .spawn({
            let executor = Arc::clone(&executor);
            let called = Arc::clone(&called);
            move || {
                matches!(
                    executor.scope_graph(|_| called.store(true, Ordering::Relaxed)),
                    Err(CorunError::NotAWorker)
                )
            }
        })
        .wait()
        .expect("no task panicked");
    assert!(
        refused,
        "a worker of another executor is no worker of this one"
    );

    assert!(!called.load(Ordering::Relaxed));
}

/// A task's panic comes out of `scope_graph` with its payload intact, and the
/// successors it never reached are **dropped rather than run**: the chain is
/// `a -> b -> c` with `a` panicking, so `b` and `c` are released by the
/// cancellation the panic starts and take the early-out instead of calling
/// their bodies. Every task's guard has still written through the frame by
/// the time the call is done with it, including the two whose bodies never
/// ran. Swept over one to four workers.
#[test]
fn a_panicking_task_leaves_its_successors_dropped_unstarted() {
    for workers in 1..=4 {
        let executor = Arc::new(Executor::new(workers));
        let error = executor
            .spawn({
                let executor = Arc::clone(&executor);
                move || {
                    let mut dropped = [0usize; 3];
                    let ran = [AtomicBool::new(false), AtomicBool::new(false)];
                    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
                        let (first, rest) = dropped.split_at_mut(1);
                        let mut guards = rest.iter_mut();
                        let ran = &ran;
                        executor
                            .scope_graph(|g| {
                                let guard = FrameGuard(&mut first[0]);
                                let a = g.emplace(move || {
                                    // Held rather than dropped from inside: a
                                    // graph task's body is `FnMut` and cannot
                                    // move out of its own captures, so every
                                    // guard's write lands when the graph is
                                    // disposed of.
                                    let _ = &guard;
                                    panic!("the first task's own failure");
                                });
                                let mut successor = |index: usize| {
                                    let guard = FrameGuard(guards.next().expect("two guards"));
                                    g.emplace(move || {
                                        ran[index].store(true, Ordering::Relaxed);
                                        let _ = &guard;
                                    })
                                };
                                let b = successor(0);
                                let c = successor(1);
                                g.linearize([a, b, c]);
                            })
                            .expect("called from a worker");
                    }));
                    assert!(
                        !ran[0].load(Ordering::Relaxed) && !ran[1].load(Ordering::Relaxed),
                        "{workers} workers: the panic cancelled both successors"
                    );
                    assert_eq!(
                        dropped, [1; 3],
                        "{workers} workers: every task's guard wrote through the frame"
                    );
                    if let Err(payload) = outcome {
                        panic::resume_unwind(payload);
                    }
                }
            })
            .wait()
            .expect_err("the task's panic reaches the frame that opened the graph");
        assert_panicked_with(error, "the first task's own failure");
    }
}

/// A panic in the builder closure: it is re-raised on the calling frame with
/// its payload intact, the tasks it had already emplaced never run at all --
/// nothing is scheduled until the builder returns -- and every one of their
/// guards has still written through the frame.
#[test]
fn a_panic_in_the_builder_runs_no_task_and_still_drops_every_closure() {
    const TASKS: usize = 8;

    let executor = Arc::new(Executor::new(3));
    let error = executor
        .spawn({
            let executor = Arc::clone(&executor);
            move || {
                let mut dropped = [0usize; TASKS];
                let ran = AtomicUsize::new(0);
                let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
                    let ran = &ran;
                    executor
                        .scope_graph(|g| {
                            let tasks: Vec<Task> = dropped
                                .iter_mut()
                                .map(|slot| {
                                    let guard = FrameGuard(slot);
                                    g.emplace(move || {
                                        ran.fetch_add(1, Ordering::Relaxed);
                                        let _ = &guard;
                                    })
                                })
                                .collect();
                            g.linearize(tasks);
                            panic!("the builder's own failure");
                        })
                        .expect("called from a worker");
                }));
                assert_eq!(
                    ran.load(Ordering::Relaxed),
                    0,
                    "a graph whose builder panicked is never scheduled"
                );
                assert_eq!(dropped, [1; TASKS], "every emplaced closure was dropped");
                if let Err(payload) = outcome {
                    panic::resume_unwind(payload);
                }
            }
        })
        .wait()
        .expect_err("the builder's panic reaches the frame that opened the graph");
    assert_panicked_with(error, "the builder's own failure");
}

/// A task of a scoped graph opens one of its own, and another opens an
/// [`Executor::scope`]: both are joined before the task that opened them
/// finishes, so the outer graph's own join still covers every level, and
/// every level borrows from the frame above it.
#[test]
fn a_task_of_a_scoped_graph_nests_a_scoped_graph_and_a_scope() {
    for workers in 1..=4 {
        let executor = Arc::new(Executor::new(workers));
        let grid = executor
            .spawn({
                let executor = Arc::clone(&executor);
                move || {
                    let mut grid = [[0usize; 8]; 4];
                    let executor = &*executor;
                    executor
                        .scope_graph(|outer| {
                            let tasks: Vec<Task> = grid
                                .iter_mut()
                                .enumerate()
                                .map(|(row, cells)| {
                                    outer.emplace(move || {
                                        let (left, right) = cells.split_at_mut(4);
                                        // One level down through a graph of
                                        // its own ...
                                        executor
                                            .scope_graph(|inner| {
                                                let tasks: Vec<Task> = left
                                                    .iter_mut()
                                                    .enumerate()
                                                    .map(|(column, cell)| {
                                                        inner.emplace(move || {
                                                            *cell = row * 8 + column;
                                                        })
                                                    })
                                                    .collect();
                                                inner.linearize(tasks);
                                            })
                                            .expect("a task runs on a worker");
                                        // ... and one through a flat scope.
                                        executor
                                            .scope(|inner| {
                                                for (column, cell) in right.iter_mut().enumerate() {
                                                    inner.spawn(move || {
                                                        *cell = row * 8 + column + 4;
                                                    });
                                                }
                                            })
                                            .expect("a task runs on a worker");
                                    })
                                })
                                .collect();
                            outer.linearize(tasks);
                        })
                        .expect("called from a worker");
                    grid
                }
            })
            .wait()
            .expect("no task panicked");
        let flat: Vec<usize> = grid.iter().flatten().copied().collect();
        assert_eq!(flat, (0..32).collect::<Vec<_>>(), "{workers} workers");
    }
}

/// A cancelled outer run does not reach a scoped graph: the corun's topology
/// is the one the frame owns, so every task of the graph opened by a body
/// that has already seen its own run cancelled still runs.
#[test]
fn a_cancelled_run_does_not_reach_the_tasks_of_a_scoped_graph() {
    let executor = Arc::new(Executor::new(2));
    let reached = Arc::new(AtomicBool::new(false));
    let checked = Arc::new(AtomicBool::new(false));

    let mut taskflow = Taskflow::new();
    taskflow.emplace_runtime({
        let executor = Arc::clone(&executor);
        let reached = Arc::clone(&reached);
        let checked = Arc::clone(&checked);
        move |runtime: &mut Runtime<'_>| {
            reached.store(true, Ordering::Release);
            let cancelled = AtomicBool::new(false);
            spin_until_cancelled(&cancelled, || runtime.is_cancelled());

            let mut ran = [0usize; 4];
            executor
                .scope_graph(|g| {
                    let tasks: Vec<Task> = ran
                        .iter_mut()
                        .map(|slot| g.emplace(move || *slot += 1))
                        .collect();
                    g.linearize(tasks);
                })
                .expect("called from a worker");

            assert_eq!(
                ran, [1; 4],
                "a cancelled run does not cancel the graph a corun owns"
            );
            checked.store(true, Ordering::Release);
        }
    });

    let run = executor.run(&taskflow);
    spin_until("the runtime body to start", || {
        reached.load(Ordering::Acquire)
    });
    assert!(run.cancel(), "the run had not finished");
    run.wait()
        .expect("a cancelled run completes rather than fails");
    assert!(checked.load(Ordering::Acquire));
}

/// The conditioners the builder offers, over state borrowed from the calling
/// frame: a self-loop condition task drives a stage a fixed number of times,
/// and a multi-condition task picks two of three branches.
#[test]
fn a_scoped_graph_runs_condition_and_multi_condition_tasks() {
    const ROUNDS: usize = 5;

    let executor = Arc::new(Executor::new(2));
    let (rounds, branches) = executor
        .spawn({
            let executor = Arc::clone(&executor);
            move || {
                let rounds = AtomicUsize::new(0);
                let branches = [
                    AtomicUsize::new(0),
                    AtomicUsize::new(0),
                    AtomicUsize::new(0),
                ];
                executor
                    .scope_graph(|g| {
                        let (rounds, branches) = (&rounds, &branches);
                        let init = g.emplace(|| ());
                        let again = g.emplace_condition(move || {
                            i32::from(rounds.fetch_add(1, Ordering::Relaxed) + 1 >= ROUNDS)
                        });
                        // Successor 0 is the conditioner itself, so 0 goes
                        // round again; 1 is the multi-conditioner.
                        let fan = g.emplace_multi_condition(|| vec![0, 2]);
                        let leaves: Vec<Task> = branches
                            .iter()
                            .map(|branch| {
                                g.emplace(move || {
                                    branch.fetch_add(1, Ordering::Relaxed);
                                })
                            })
                            .collect();
                        g.precede(init, [again]);
                        g.precede(again, [again, fan]);
                        g.precede(fan, leaves.iter().copied());
                    })
                    .expect("called from a worker");
                (
                    rounds.load(Ordering::Relaxed),
                    branches.map(|branch| branch.load(Ordering::Relaxed)),
                )
            }
        })
        .wait()
        .expect("no task panicked");
    assert_eq!(rounds, ROUNDS, "the condition task drove its own cycle");
    assert_eq!(
        branches,
        [1, 0, 1],
        "the multi-condition task picked 0 and 2"
    );
}

/// A named task of a scoped graph is a graph node like any other, so the
/// observers see it: [`ChromeObserver`] records every name the builder set.
#[test]
fn the_named_tasks_of_a_scoped_graph_are_seen_by_the_chrome_observer() {
    let executor = Arc::new(Executor::new(2));
    let observer = executor.make_observer(ChromeObserver::new());

    executor
        .spawn({
            let executor = Arc::clone(&executor);
            move || {
                let mut value = 0;
                executor
                    .scope_graph(|g| {
                        let before = g.emplace(|| value = 1);
                        g.name(before, "scoped graph broadcast");
                        let after = g.emplace(|| ());
                        g.name(after, "scoped graph reduce");
                        g.precede(before, [after]);
                    })
                    .expect("called from a worker");
                assert_eq!(value, 1);
            }
        })
        .wait()
        .expect("no task panicked");

    let trace = observer.dump_to_string();
    for name in ["scoped graph broadcast", "scoped graph reduce"] {
        assert!(
            trace.contains(&format!("\"name\":\"{name}\"")),
            "{name:?} is missing from the trace: {trace}"
        );
    }
}

/// The graph is dumpable as DOT while it is being built, which is before it
/// runs: one cluster under the name the builder gave it, one line per named
/// task and one per edge, in creation order. Both writing shapes agree.
#[test]
fn a_scoped_graph_dumps_itself_as_dot_before_it_runs() {
    let executor = Arc::new(Executor::new(1));
    let (dot, written) = executor
        .spawn({
            let executor = Arc::clone(&executor);
            move || {
                executor
                    .scope_graph(|g| {
                        g.set_name("jk.step");
                        let before = g.emplace(|| ());
                        g.name(before, "jk.broadcast");
                        let gpu = g.emplace(|| ());
                        g.name(gpu, "jk.gpu0");
                        let after = g.emplace(|| ());
                        g.name(after, "jk.reduce");
                        g.precede(before, [gpu]);
                        g.succeed(after, [gpu]);

                        let mut written = String::new();
                        g.dump_into(&mut written).expect("a String cannot fail");
                        // One `writeln!` into the same writer, to show the
                        // dump appends rather than replacing.
                        writeln!(&mut written, "// end").expect("a String cannot fail");
                        (g.dump(), written)
                    })
                    .expect("called from a worker")
            }
        })
        .wait()
        .expect("no task panicked");

    assert_eq!(
        dot,
        concat!(
            "digraph Taskflow {\n",
            "  compound=true;\n",
            "  subgraph cluster_p0 {\n",
            "    label=\"Taskflow: jk.step\";\n",
            "    p0[label=\"jk.broadcast\" ];\n",
            "    p0 -> p1;\n",
            "    p1[label=\"jk.gpu0\" ];\n",
            "    p1 -> p2;\n",
            "    p2[label=\"jk.reduce\" ];\n",
            "  }\n",
            "}\n",
        )
    );
    assert_eq!(written, format!("{dot}// end\n"));
}
