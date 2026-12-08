//! Acceptance cases for [`Executor::scope`](rustflow::Executor::scope), issue
//! #474.
//!
//! No `//!` provenance line: upstream's `Executor::task_group()` is the route
//! this follows, but its children's by-reference captures are joined by the
//! caller, and nothing in upstream's suite tests a join it does not make.
//! These cases sit beside `tests/scope.rs`, which holds
//! [`Runtime::scope`](rustflow::Runtime::scope)'s, and answer the issue's
//! "Notes": children borrowing a `&mut` slice split per child, `NotAWorker`
//! off a worker, a nested scope inside a child, a panicking child, the
//! siblings that panic cancels, and a named child seen by `ChromeObserver`.

use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rustflow::observer::chrome::ChromeObserver;
use rustflow::prelude::*;
use rustflow::{CorunError, Executor};

#[path = "common/panics.rs"]
mod panics;

use panics::assert_panicked_with;

/// A value whose [`Drop`] **writes through a borrow of the scope's own
/// frame**, as `tests/scope.rs`'s own does: a child skipped by the group's
/// cancellation never calls its body, but dropping the body drops this, and
/// that write has to land before `Executor::scope` returns.
struct FrameGuard<'a>(&'a mut usize);

impl Drop for FrameGuard<'_> {
    fn drop(&mut self) {
        *self.0 += 1;
    }
}

/// Library code with no `Runtime` in reach, the shape the issue is for: it
/// fans `out` out to one child per chunk, each borrowing its own chunk of the
/// caller's slice, and returns only once every child is done.
fn fill_by_chunks(executor: &Executor, out: &mut [usize], chunk: usize) {
    executor
        .scope(|s| {
            for (index, part) in out.chunks_mut(chunk).enumerate() {
                s.spawn(move || part.fill(index + 1));
            }
        })
        .expect("called from a worker of this executor");
}

/// Children borrowing disjoint chunks of a `&mut` slice that lives on the
/// calling task's own stack, from the two places a worker runs user code
/// without a `Runtime`: a plain task of a taskflow and an async task. Swept
/// over one to four workers, so the one-worker shape -- where the caller's
/// own corun runs every child -- is one of the four.
#[test]
fn an_executor_scope_joins_children_that_write_disjoint_chunks_of_a_borrowed_slice() {
    for workers in 1..=4 {
        let executor = Arc::new(Executor::new(workers));
        let expected: Vec<usize> = (0..64).map(|i| i / 8 + 1).collect();

        let mut taskflow = Taskflow::new();
        let from_graph = Arc::new(Mutex::new(Vec::new()));
        taskflow.emplace({
            let executor = Arc::clone(&executor);
            let from_graph = Arc::clone(&from_graph);
            move || {
                let mut numbers = [0usize; 64];
                fill_by_chunks(&executor, &mut numbers, 8);
                *from_graph.lock().unwrap() = numbers.to_vec();
            }
        });
        executor.run(&taskflow).wait().expect("no task panicked");
        assert_eq!(*from_graph.lock().unwrap(), expected, "{workers} workers");

        let from_async = executor
            .spawn({
                let executor = Arc::clone(&executor);
                move || {
                    let mut numbers = [0usize; 64];
                    fill_by_chunks(&executor, &mut numbers, 8);
                    numbers.to_vec()
                }
            })
            .wait()
            .expect("no task panicked");
        assert_eq!(from_async, expected, "{workers} workers");
    }
}

/// `f`'s own value comes back through the `Ok`, and a runtime-shaped child is
/// handed a runtime of its own that can open a scope of the other route.
#[test]
fn an_executor_scope_returns_its_value_and_runs_runtime_shaped_children() {
    let executor = Arc::new(Executor::new(2));
    let total = executor
        .spawn({
            let executor = Arc::clone(&executor);
            move || {
                let total = AtomicUsize::new(0);
                let answer = executor
                    .scope(|s| {
                        s.spawn_runtime(|runtime: &mut Runtime<'_>| {
                            runtime.scope(|inner| {
                                inner.spawn(|| {
                                    total.fetch_add(1, Ordering::Relaxed);
                                });
                                inner.spawn(|| {
                                    total.fetch_add(1, Ordering::Relaxed);
                                });
                            });
                        });
                        "done"
                    })
                    .expect("called from a worker");
                assert_eq!(answer, "done");
                total.load(Ordering::Relaxed)
            }
        })
        .wait()
        .expect("no task panicked");
    assert_eq!(total, 2);
}

/// Off a worker there is nothing to corun on: the call is
/// [`CorunError::NotAWorker`], and `f` is never called -- from the thread
/// that owns the executor, from a plain thread, and from a worker of a
/// *different* executor.
#[test]
fn an_executor_scope_off_a_worker_is_not_a_worker_and_never_calls_its_body() {
    let executor = Arc::new(Executor::new(2));
    let called = Arc::new(AtomicBool::new(false));

    let error = executor
        .scope(|_| called.store(true, Ordering::Relaxed))
        .expect_err("the test thread is no worker");
    assert!(matches!(error, CorunError::NotAWorker));

    std::thread::scope(|threads| {
        threads.spawn(|| {
            let error = executor
                .scope(|_| called.store(true, Ordering::Relaxed))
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
                    executor.scope(|_| called.store(true, Ordering::Relaxed)),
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

/// A child of one executor scope opens another, over its own children, on
/// whichever worker runs it, and every level still borrows from the frame
/// above it: the outer scope cannot return until the inner ones have.
#[test]
fn a_child_of_an_executor_scope_opens_a_nested_scope_of_its_own() {
    for workers in 1..=4 {
        let executor = Arc::new(Executor::new(workers));
        let grid = executor
            .spawn({
                let executor = Arc::clone(&executor);
                move || {
                    let mut grid = [[0usize; 8]; 4];
                    let executor = &*executor;
                    executor
                        .scope(|outer| {
                            for (row, cells) in grid.iter_mut().enumerate() {
                                outer.spawn(move || {
                                    executor
                                        .scope(|inner| {
                                            for (column, cell) in cells.iter_mut().enumerate() {
                                                inner.spawn(move || *cell = row * 8 + column);
                                            }
                                        })
                                        .expect("a child runs on a worker");
                                });
                            }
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

/// A child's panic comes out of `Executor::scope`, payload intact, only after
/// its sibling has been joined. On one worker the id route's corun is handed
/// the oldest job first, so the child spawned first -- the panicking one --
/// runs first, its panic cancels the group, and the sibling is dropped
/// unstarted rather than run: its guard's write through the frame still
/// lands before the panic is re-raised.
#[test]
fn a_child_panic_leaves_an_executor_scope_after_its_sibling_is_dropped() {
    let executor = Arc::new(Executor::new(1));
    let error = executor
        .spawn({
            let executor = Arc::clone(&executor);
            move || {
                let mut dropped = 0usize;
                let ran = AtomicBool::new(false);
                let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
                    executor
                        .scope(|s| {
                            s.spawn(|| panic!("the child's own failure"));
                            let guard = FrameGuard(&mut dropped);
                            let ran = &ran;
                            s.spawn(move || {
                                ran.store(true, Ordering::Relaxed);
                                drop(guard);
                            });
                        })
                        .expect("called from a worker");
                }));
                assert!(
                    !ran.load(Ordering::Relaxed),
                    "the panic cancelled the sibling before the one worker reached it"
                );
                assert_eq!(dropped, 1, "the sibling's closure was dropped first");
                if let Err(payload) = outcome {
                    panic::resume_unwind(payload);
                }
            }
        })
        .wait()
        .expect_err("the child's panic reaches the spawning task");
    assert_panicked_with(error, "the child's own failure");
}

/// The cancellation a panic starts, on a wider fan-out and every pool width
/// from one to four: some siblings run their bodies, the rest are dropped
/// unstarted, and either way every child's guard has written through the
/// frame before `Executor::scope` hands back the panic. `f`'s own panic is
/// the same: the children it already spawned are joined before it leaves.
#[test]
fn every_childs_frame_guard_is_dropped_before_a_panicking_executor_scope_returns() {
    const CHILDREN: usize = 64;
    for workers in 1..=4 {
        for panic_in_f in [false, true] {
            let executor = Arc::new(Executor::new(workers));
            executor
                .spawn({
                    let executor = Arc::clone(&executor);
                    move || {
                        let mut counts = [0usize; CHILDREN];
                        let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
                            executor
                                .scope(|s| {
                                    for (index, count) in counts.iter_mut().enumerate() {
                                        let guard = FrameGuard(count);
                                        s.spawn(move || {
                                            if !panic_in_f && index == 0 {
                                                panic!("the first child's failure");
                                            }
                                            drop(guard);
                                        });
                                    }
                                    assert!(!panic_in_f, "f's own failure");
                                })
                                .expect("called from a worker");
                        }));
                        let payload = outcome.expect_err("one of the two panics");
                        let message = payload
                            .downcast_ref::<&str>()
                            .copied()
                            .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
                        let expected = if panic_in_f {
                            "f's own failure"
                        } else {
                            "the first child's failure"
                        };
                        assert_eq!(message, Some(expected));
                        assert_eq!(
                            counts, [1; CHILDREN],
                            "{workers} workers, panic in f: {panic_in_f}"
                        );
                    }
                })
                .wait()
                .expect("the panic was caught inside the task");
        }
    }
}

/// [`Scope::spawn_named`](rustflow::Scope::spawn_named) and its runtime-shaped
/// twin name the child's node, and [`ChromeObserver`] records the name --
/// on both routes, the executor's and the runtime's.
#[test]
fn a_named_scoped_child_is_seen_by_the_chrome_observer() {
    let executor = Arc::new(Executor::new(2));
    let observer = executor.make_observer(ChromeObserver::new());

    executor
        .spawn({
            let executor = Arc::clone(&executor);
            move || {
                let mut value = 0;
                executor
                    .scope(|s| {
                        s.spawn_named("executor scoped child", || value = 1);
                        s.spawn_runtime_named("executor scoped runtime child", |_| ());
                    })
                    .expect("called from a worker");
                assert_eq!(value, 1);
            }
        })
        .wait()
        .expect("no task panicked");

    let mut taskflow = Taskflow::new();
    taskflow.emplace_runtime(|runtime: &mut Runtime<'_>| {
        runtime.scope(|s| {
            s.spawn_named("runtime scoped child", || ());
            s.spawn_runtime_named("runtime scoped runtime child", |_| ());
        });
    });
    executor.run(&taskflow).wait().expect("no task panicked");

    let trace = observer.dump_to_string();
    for name in [
        "executor scoped child",
        "executor scoped runtime child",
        "runtime scoped child",
        "runtime scoped runtime child",
    ] {
        assert!(
            trace.contains(&format!("\"name\":\"{name}\"")),
            "{name:?} is missing from the trace: {trace}"
        );
    }
}
