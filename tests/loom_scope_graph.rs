//! A [`loom`](https://docs.rs/loom) model of the rule `src/executor/scope.rs`
//! states for its scoped *graph*: **`Executor::scope_graph` does not drop the
//! graph, and does not return, until no worker can still reach a node of it**
//! -- so every task closure, and everything it captured from the calling
//! frame, is gone before that frame moves on. Issue #476 is where
//! `ScopeGraph` got this model, alongside the `unsafe` erasure the rule is
//! what makes sound.
//!
//! It sits beside `tests/loom_scope.rs`, which models the same bargain for
//! the flat scoped *spawn*, and the two differ in the thing a frame waits
//! for. There the join is one **number**, the count of children outstanding,
//! and the hazard issue #416 found was a body dropped by a worker after that
//! number moved. Here no worker ever drops a body at all -- a graph node's
//! body belongs to the graph, which
//! `WorkerThread::discard_skipped_body` says in as many words -- so the
//! question is instead who can still *hold* the graph, and the answer is a
//! **share**: every `Job` owns one, and `Executor::corun` waits for the
//! frame's own to become unique on top of waiting for the count. This model
//! is that pair of waits, and its mutations are what each of them is for.
//!
//! **This file is not part of the gate**, for `tests/loom_notifier.rs`'s
//! reason: loom needs a `cfg(loom)` build of the whole graph, which only
//! `RUSTFLAGS` sets, and the cases below are empty without it. The command is
//! every model's own, and all of them build in one go:
//!
//! ```sh
//! RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=/target/rustflow-loom \
//!     cargo test --release --test loom_scope_graph
//! ```
//!
//! `.github/workflows/loom.yml` finds and runs it weekly and on
//! `workflow_dispatch`, alongside every other `tests/loom_*.rs`, which is the
//! only thing watching this model outside a deliberate local run.
//!
//! # What is modelled, and what is not
//!
//! The model is **standalone**, in `tests/loom_storage.rs`'s sense: it does
//! not drive `ScopeGraph` or an `Executor`, it restates in a few dozen lines
//! of loom types the one property that makes the erasure in
//! `ScopeGraph::emplace` sound. A borrow a task closure captured is stood in
//! for by [`Borrow`] -- an `alive` flag the frame flips to `false` the instant
//! it gets control back, which in the real crate is the caller's very next
//! line after `scope_graph` returns, since nothing else marks when a stack
//! local's true lifetime ends. [`Nodes`] is the graph: one allocation that
//! every job of it owns a share of, exactly as a `Job`'s
//! `GraphOwner::Run(Arc<Storage>)` is a share of the storage the nodes live
//! in, and whose [`Drop`] makes one [`Borrow::access`] -- the drop of the
//! task closures, each running the `Drop` of whatever it captured, which may
//! write through the borrow as freely as a body could. One allocation stands
//! for the two the real code has, the run's hold on the storage and the
//! taskflow's own share of it, because the frame's uniqueness of the first is
//! exactly what makes it the holder of the last of the second.
//!
//! So the model's accesses are the two things that can touch the borrow: a
//! body that runs, and the drop of the closures. [`Outcome`] picks which a
//! job makes -- a node whose body runs, one whose body panics after touching
//! the borrow, and one **skipped** by the cancellation a failing sibling
//! starts, which touches the borrow *not at all*: its body is never called,
//! and unlike an async child's it is not dropped by the worker either. That
//! absence is the point rather than an omission, and it is why the skipped
//! path still has a mutation to fail: the drop it does not make is made by
//! whoever drops the last share, and the rule is that this has to be the
//! frame.
//!
//! [`Share`] is when a job lets go of that share relative to counting itself
//! off. `Job::finish` drops the owner *before* it yields the `Finished` the
//! count is paid from, which is [`Share::BeforeCount`] and the ordinary case;
//! [`Share::AfterCount`] is a share that outlives the count, which the real
//! scheduler really has -- a continuation held across the tear-down of the
//! job that produced it, a clone parked on a semaphore, a resumed copy of a
//! preempted node -- and is the one no counter can speak for.
//!
//! The model earns its keep by **mutation**, as `tests/loom_scope.rs` and
//! `tests/loom_storage.rs` do. [`Join`] is the knob, and three of its four
//! settings are mutations the crate does not ship:
//!
//! - [`Join::None`] is the mutation the issue asks for by name, *return
//!   before the join*: the frame drops the graph and reclaims as soon as the
//!   builder has returned, which is upstream's own unchecked idiom -- a stack
//!   `tf::Taskflow` whose captures outlive nothing in particular. It has to
//!   be found on each of the three outcomes separately, since each touches
//!   the borrow at a different moment and the skipped one only through the
//!   drop.
//! - [`Join::CountOnly`] keeps the count wait and drops the uniqueness wait,
//!   which is the shape `Executor::corun` would have with only its first
//!   wait. Loom has to find it against a [`Share::AfterCount`] job -- the
//!   identical shape that *passes* under the join the crate ships -- which is
//!   the whole of what the second wait is for: a counter at the bottom is not
//!   the claim that every share of the graph has been released.
//! - [`Join::SomeNode`] goes on as soon as the count has moved at all, the
//!   shape a predicate short by one node would have. It needs two nodes to
//!   state, a single node making "something finished" and "everything
//!   finished" the same sentence.
//!
//! One thing the real code does that this model deliberately does not: the
//! shipped `ScopeGraph::dispose` drops the nodes through `Taskflow::clear`,
//! whose `Arc::get_mut` *refuses* unless the frame holds the last share. So
//! a `Join::CountOnly` build of the real crate would panic where the model
//! below dangles. The model is the argument for why that check is the right
//! one to make, and the check is the belt beside it.
//!
//! What the model says nothing about: the accounting that makes the count
//! move at all (`tests/loom_anchor.rs` and the `executor::topology` module
//! docs), or the `transmute` itself (a lifetime bound has no runtime
//! representation to race on; what can race is exactly the one `bool` this
//! model is built around).

#![cfg(loom)]

use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use loom::thread;

/// What a task closure captured, stood in for by one flag: `true` for as long
/// as the real data would still be valid to read, `false` from the instant the
/// frame that owns it gets control back and could drop or overwrite it.
struct Borrow {
    alive: AtomicBool,
}

impl Borrow {
    fn new() -> Self {
        Self {
            alive: AtomicBool::new(true),
        }
    }

    /// One touch of the borrow: a body reading what it captured, or the
    /// `Drop` of a guard a closure captured doing the same. Panics the
    /// calling thread if the data is already gone, which is loom's way of
    /// reporting a use that raced the frame reclaiming it.
    fn access(&self) {
        assert!(
            self.alive.load(Ordering::Acquire),
            "a task of a scoped graph used its borrow after the frame that \
             owned it took it back"
        );
    }

    /// The frame reclaiming what it lent out: the real crate's equivalent is
    /// the line right after `Executor::scope_graph` returns, which may drop or
    /// overwrite a stack local with no further warning to anything that still
    /// thinks it is borrowed.
    fn reclaim(&self) {
        self.alive.store(false, Ordering::Release);
    }
}

/// The graph: one allocation whose share every job of it holds, and whose
/// [`Drop`] is the drop of every task closure in it.
struct Nodes {
    borrow: Arc<Borrow>,
}

impl Drop for Nodes {
    /// The one access the closures make without being called: whatever they
    /// captured runs its own `Drop` here, which can write through the borrow.
    /// Whoever drops the last share makes it, and the rule the model checks is
    /// that this is the frame.
    fn drop(&mut self) {
        self.borrow.access();
    }
}

/// What one job of the graph did with its node.
#[derive(Clone, Copy)]
enum Outcome {
    /// The body ran, touching what it captured.
    Ran,
    /// The body touched its borrow and then panicked: the payload goes to the
    /// corun's anchor and the job's tear-down still runs, so the count is paid
    /// here exactly as it is for [`Outcome::Ran`].
    Panicked,
    /// The job took the cancellation early-out at the top of
    /// `WorkerThread::invoke_one`, so the body was never called -- and, a
    /// graph node's body belonging to the graph, never dropped here either.
    /// No access at all, which is the module docs' point rather than a gap.
    Skipped,
}

/// When a job lets go of its share of the graph, relative to counting itself
/// off the anchor.
#[derive(Clone, Copy)]
enum Share {
    /// `Job::finish`'s own order: the share dropped first, then the count.
    BeforeCount,
    /// A share that outlives the count -- a continuation, a parked clone, a
    /// resumed copy of a preempted node. Not a mutation: the real scheduler
    /// has these, and the second wait is what covers them.
    AfterCount,
}

/// How the frame waits, which is the knob the mutations turn.
#[derive(Clone, Copy)]
enum Join {
    /// `Executor::corun`'s own pair: the anchor's count back to the bottom,
    /// and then the frame's hold on the graph polled until `Arc::get_mut`
    /// calls it unique. What the crate ships.
    BothWaits,
    /// **A mutation**: the count wait alone.
    CountOnly,
    /// **A mutation**: the frame goes on as soon as the count has moved at
    /// all, the shape a predicate short by one node has.
    SomeNode,
    /// **A mutation**: no wait at all -- the frame returns as soon as the
    /// builder has, which is upstream's unchecked local-taskflow idiom.
    None,
}

/// Runs one job of the graph: its node's outcome, then the two things it owes
/// whatever is waiting -- the share of the graph and the count -- in the order
/// `share` names.
fn run_job(outcome: Outcome, share: Share, graph: Arc<Nodes>, outstanding: &AtomicUsize) {
    match outcome {
        Outcome::Ran => graph.borrow.access(),
        Outcome::Panicked => {
            graph.borrow.access();
            // The real dispatch's own `catch_unwind` in
            // `WorkerThread::invoke_one`: a task's panic never unwinds past
            // the worker that ran it, so this model catches it at the same
            // point rather than at the top of the spawned thread, where an
            // uncaught unwind would abort the model instead of just failing
            // this one job.
            let _ = std::panic::catch_unwind(|| panic!("the task's own failure"));
        }
        Outcome::Skipped => {}
    }

    match share {
        Share::BeforeCount => {
            drop(graph);
            outstanding.fetch_sub(1, Ordering::Release);
        }
        Share::AfterCount => {
            outstanding.fetch_sub(1, Ordering::Release);
            drop(graph);
        }
    }
}

/// One scoped graph: one job per entry of `jobs`, and the frame that built it
/// waiting the way `join` says before it drops the graph and reclaims.
fn one_graph(jobs: &[(Outcome, Share)], join: Join) {
    let borrow = Arc::new(Borrow::new());
    let mut graph = Arc::new(Nodes {
        borrow: Arc::clone(&borrow),
    });
    // Raised once per job by the frame itself, before anything is queued, so
    // the raising half has no race to model -- `tests/loom_scope.rs` says why.
    let outstanding = Arc::new(AtomicUsize::new(jobs.len()));

    let workers: Vec<_> = jobs
        .iter()
        .copied()
        .map(|(outcome, share)| {
            let graph = Arc::clone(&graph);
            let outstanding = Arc::clone(&outstanding);
            thread::spawn(move || run_job(outcome, share, graph, &outstanding))
        })
        .collect();

    // `corun_graph`'s wait: `parent.outstanding() == 0`.
    if !matches!(join, Join::None) {
        let settled = match join {
            Join::SomeNode => jobs.len() - 1,
            _ => 0,
        };
        while outstanding.load(Ordering::Acquire) > settled {
            thread::yield_now();
        }
    }

    // `corun_payload`'s second wait: `Arc::get_mut(&mut hold).is_some()`.
    if matches!(join, Join::BothWaits) {
        while Arc::get_mut(&mut graph).is_none() {
            thread::yield_now();
        }
    }

    // `ScopeGraph::dispose`: the frame drops the graph, and with it every
    // task's closure.
    drop(graph);

    // `scope_graph` has returned: the caller's own next line, which may
    // reclaim whatever a task borrowed with no further signal to anything.
    borrow.reclaim();

    for worker in workers {
        worker.join().unwrap();
    }
}

/// `bounded_model`'s identical reason in `tests/loom_scope.rs`: the unbounded
/// search is exponential in the atomics this protocol touches, and three
/// preemptions is loom's own recommendation and already enough to find every
/// ordering below.
fn bounded_model(f: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(3);
    builder.check(f);
}

// --- The join the crate ships, on every path a node can take ---------------

/// A node whose body runs never sees its borrow reclaimed, and the closures
/// are dropped by the frame while the borrow is still alive.
#[test]
fn a_node_that_ran_is_joined_before_its_borrow_is_reclaimed() {
    bounded_model(|| one_graph(&[(Outcome::Ran, Share::BeforeCount)], Join::BothWaits));
}

/// A node whose body panics touched its borrow before the panic, and the join
/// still waits for that and for the drop.
#[test]
fn a_node_that_panicked_is_joined_before_its_borrow_is_reclaimed() {
    bounded_model(|| {
        one_graph(&[(Outcome::Panicked, Share::BeforeCount)], Join::BothWaits);
    });
}

/// A node skipped by cancellation touches its borrow only through the drop of
/// the closures, which the frame makes: the liveness half rides along, the
/// waits still having to terminate.
#[test]
fn a_skipped_node_is_joined_before_its_borrow_is_reclaimed() {
    bounded_model(|| {
        one_graph(&[(Outcome::Skipped, Share::BeforeCount)], Join::BothWaits);
    });
}

/// A share that outlives the count -- a continuation, a parked clone, a
/// resumed copy -- is what the second wait is for, and with it in place the
/// frame is still the one that drops the closures.
#[test]
fn a_share_outliving_the_count_is_still_joined_before_the_borrow_is_reclaimed() {
    bounded_model(|| one_graph(&[(Outcome::Ran, Share::AfterCount)], Join::BothWaits));
}

/// Two nodes taking two different paths, one of them holding its share past
/// its count: neither can see its borrow reclaimed, whichever order they
/// finish in.
#[test]
fn a_mixed_pair_of_nodes_is_joined_before_the_borrow_is_reclaimed() {
    bounded_model(|| {
        one_graph(
            &[
                (Outcome::Ran, Share::BeforeCount),
                (Outcome::Skipped, Share::AfterCount),
            ],
            Join::BothWaits,
        );
    });
}

// --- The mutation the issue asks for: return before the join ---------------

/// Mutation, on the path where a body runs: the frame returns as soon as the
/// builder has, so the reclaim can land while a task is still mid-access.
#[test]
#[should_panic(expected = "used its borrow after the frame that owned it took it back")]
fn mutation_a_node_that_ran_is_found_without_the_join() {
    bounded_model(|| one_graph(&[(Outcome::Ran, Share::BeforeCount)], Join::None));
}

/// The identical mutation on the panicking path: a body whose access happens
/// before its panic is just as exposed as one that never panics at all.
#[test]
#[should_panic(expected = "used its borrow after the frame that owned it took it back")]
fn mutation_a_node_that_panicked_is_found_without_the_join() {
    bounded_model(|| one_graph(&[(Outcome::Panicked, Share::BeforeCount)], Join::None));
}

/// The identical mutation on the skipped path, which has no body access to
/// race at all: what is left exposed is the drop of the closures, made by a
/// worker because the frame did not stay to make it.
#[test]
#[should_panic(expected = "used its borrow after the frame that owned it took it back")]
fn mutation_a_skipped_node_is_found_without_the_join() {
    bounded_model(|| one_graph(&[(Outcome::Skipped, Share::BeforeCount)], Join::None));
}

// --- The mutations for each of the two waits separately --------------------

/// Mutation, the second wait: the count is honoured and the uniqueness of the
/// frame's own share is not, against the one shape that needs it -- a share
/// held past its count, which passes under the join the crate ships. Loom has
/// to find that the counter reaching the bottom is not the claim that every
/// share of the graph is gone.
#[test]
#[should_panic(expected = "used its borrow after the frame that owned it took it back")]
fn mutation_a_share_outliving_the_count_is_found_without_the_uniqueness_wait() {
    bounded_model(|| one_graph(&[(Outcome::Ran, Share::AfterCount)], Join::CountOnly));
}

/// Mutation, the first wait: both nodes are honest -- each drops its share
/// before it counts off -- and the frame goes on as soon as the count has
/// moved at all, which is what the wait would do if it were short by one
/// node. The single-node model cannot state this at all.
#[test]
#[should_panic(expected = "used its borrow after the frame that owned it took it back")]
fn mutation_a_wait_satisfied_by_the_first_of_two_counts_is_found() {
    bounded_model(|| {
        one_graph(
            &[
                (Outcome::Ran, Share::BeforeCount),
                (Outcome::Ran, Share::BeforeCount),
            ],
            Join::SomeNode,
        );
    });
}
