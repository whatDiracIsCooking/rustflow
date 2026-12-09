//! A scoped spawn: [`Runtime::scope`] and [`Executor::scope`] hand their
//! body a [`Scope`] whose children may borrow from the frame that opened it,
//! and every one of them is joined -- run to completion, or dropped
//! unstarted -- before `scope` returns. [`Executor::scope_graph`] is the same
//! bargain over a *graph*: its builder, a [`ScopeGraph`], emplaces tasks that
//! may borrow and puts edges between them, and the graph is run by one
//! [`Executor::corun`] and dropped -- every task's closure with it -- before
//! the call returns.
//!
//! No `//!` provenance line: upstream has no equivalent. `tf::Runtime`'s own
//! `async` family already lets a body spawn work *under its own node*
//! (`executor::runtime_async`), but every body this port hands to it is
//! `Send + 'static`, so a body that wants to fan a borrowed slice out to a
//! handful of children has had nowhere to put them. `Scope` is that place,
//! in Rayon's shape: `rt.scope(|s| { s.spawn(|| ..); s.spawn_runtime(|rt|
//! ..); })`, where each child may capture a `&mut` into the enclosing frame
//! instead of only owning what it needs.
//!
//! [`Executor::scope`] is the same addition on upstream's other route,
//! `Executor::task_group()` (`task_group.hpp`), for code that runs on a
//! worker but was not handed the body's [`Runtime`] -- library code several
//! calls below a task body, say. Upstream's task group already lets its
//! children capture locals by reference, and leaves the join to the caller:
//! "Users must explicitly call tf::TaskGroup::corun() to ensure that all
//! tasks have completed or been properly canceled before leaving the scope of
//! a task group. Failing to do so results in undefined behavior." Here that
//! join is the one `scope` performs, so the undefined behaviour is not
//! reachable.
//!
//! [`Executor::scope_graph`] has no upstream counterpart by name either, and
//! the idiom it replaces is upstream's most ordinary one: a `tf::Taskflow` on
//! the stack, tasks capturing locals by reference (`[&]`), `precede` between
//! them, and `executor.corun(taskflow)` from a worker before the frame
//! returns. Keeping those captures alive until the run finishes is the
//! caller's obligation there, and breaking it is undefined behaviour; the
//! `'static` bound on [`FlowBuilder::emplace`]
//! is this port's safe translation of the half the type system cannot see,
//! and `scope_graph` is the other half -- the same graph, with the join made
//! by the call.
//!
//! # Design
//!
//! What makes a borrowed child sound to hand to
//! [`Runtime::silent_async`](crate::Runtime::silent_async), whose own bound
//! is `Send + 'static`, is one `unsafe` erasure plus a guarantee that holds
//! on every path out of [`Runtime::scope`]: the body `f` runs first, under
//! `catch_unwind` so a panic out of it does not skip the join that follows;
//! then every child `f` spawned is waited on through
//! [`Runtime::try_corun`](crate::Runtime::try_corun), the crate's *existing*
//! implicit-join primitive -- the same wait a runtime task's own body already
//! gets for free at the end of its node (`executor::runtime`'s module docs),
//! pulled one frame earlier so a borrow can end there too. Only once that
//! wait has returned does `scope` propagate whichever failure came first,
//! `f`'s own panic or a child's. Three paths, each ending in the join before
//! anything a child borrowed is freed:
//!
//! - **Normal completion.** `f` returns, every spawned child is run and
//!   joined by the wait, and `scope` returns `f`'s value.
//! - **A panic**, in `f` itself or in a child. The wait still runs --
//!   `catch_unwind` around `f` and the unconditional call after it see to
//!   that -- so every child is joined before the first failure is re-raised
//!   on this frame, through [`std::panic::resume_unwind`] rather than a fresh
//!   `panic!`, which keeps the original payload.
//! - **A cancelled run**, or on the executor route a cancelled group. A
//!   child queued but never picked up takes the
//!   cancellation early-out `executor::worker`'s dispatch already has for
//!   every async task: its body is never called, and is dropped instead --
//!   *first*, and only then is the job counted off the very join counter the
//!   wait above reads (issue #416: a `Drop` in what the body captured can
//!   write through the borrow as freely as the body could, so the count
//!   that releases the wait has to come after it). "Dropped, not leaked into
//!   a queue" is that drop, not a second mechanism built for this module.
//!
//! The two routes differ only in what spawns and what waits, which is the
//! private `Route` below. [`Runtime::scope`] spawns through the runtime's
//! own async family and waits with
//! [`Runtime::try_corun`](crate::Runtime::try_corun) on the node's join
//! counter. [`Executor::scope`] opens a [`TaskGroup`] on the calling worker,
//! spawns through its silent forms and waits with
//! [`TaskGroup::try_corun`] on the group's anchor. Both waits read one
//! number that a job pays off in `WorkerThread::finish_job`, after its body
//! is gone on all four of that function's paths (`DESIGN.md`, "A scoped
//! spawn"), and a group's children take the same cancellation early-out as
//! a runtime's. So the three paths above hold on either route, with one
//! difference in what cancels: a group's anchor has no parent, so a
//! cancelled *run* does not reach the children of an [`Executor::scope`];
//! what skips them is a sibling's panic, which cancels the group.
//!
//! The `unsafe` is the two [`core::mem::transmute`] calls in `Scope::erase`
//! and `Scope::erase_runtime`, each erasing a boxed closure's `'scope` bound to
//! `'static` so the route's `silent_async` or `silent_async_runtime` will
//! take it. A trait object's boxed representation carries no run-time
//! trace of the lifetime in its bound -- the vtable and the data pointer are
//! the same either way -- so the two types have identical layout and the
//! transmute changes nothing a caller could observe except which bound the
//! type checker reads afterwards. What keeps that erased bound from ever
//! being acted on dishonestly is everything above: the real `'scope` outlives
//! every use the erased `'static` ever gets, because `scope` does not
//! return -- and so does not let `'scope` end -- until the wait above has.
//!
//! `Scope` cannot reach the unsoundness [`std::thread::scope`]'s own docs
//! warn against: a child that captures the scope handle itself and spawns a
//! second child borrowing a local of the *first* child, racing the join that
//! is supposed to guard it. [`Scope::spawn`]'s body is a bare `FnOnce()` with
//! no handle back to the scope at all, and [`Scope::spawn_runtime`]'s is
//! handed its *own* fresh [`Runtime`], never this scope's; a `Send` closure
//! cannot capture the scope handle either way, `Scope` holding a
//! [`RefCell`] rather than being `Sync`. A grandchild spawned through that
//! fresh `Runtime` is already joined before its own parent's node is -- the
//! crate's existing preemption protocol, which `executor::runtime`'s module
//! docs set out -- so recursion through `spawn_runtime` costs this module
//! nothing new. On the executor route a child may also call
//! [`Executor::scope`] itself, and that opens a *new* group on whichever
//! worker runs the child, never this one; a grandchild is joined by that
//! scope before the child returns. `tests/loom_scope.rs` models the join itself: the mutation
//! named in its own doc comment returns from a scope before the wait, and
//! loom is shown to catch the child it leaves dangling.
//!
//! ## A scoped graph
//!
//! [`Executor::scope_graph`] erases the same bound on the same grounds, at a
//! third site: `ScopeGraph::erase_work`, generic over the callable's return
//! type so that the static shape and the two conditioner shapes of [`Work`]
//! share one `transmute` rather than taking three. What it is handed to is a
//! node of a [`Taskflow`] the call owns outright, and what joins is one
//! [`Executor::try_corun`] of that taskflow on the calling worker. The three
//! things that has to be true of hold on every path out:
//!
//! **The run is over before the call returns.** This is [`Executor::corun`]'s
//! existing guarantee, stated for the graph this call owns: "a caller that
//! owns the taskflow may edit it on the next line, no job of the run and no
//! copy of one holding a share of its storage by then". It is two waits
//! inside the one call, which the [`corun`](crate::executor::corun) module
//! docs set out -- the anchor's outstanding count back to zero, and then the
//! frame's own hold on the storage polled until `Arc::get_mut` calls it
//! unique.
//!
//! **No worker still holds a task's closure after that**, which is the part
//! to enumerate rather than assume. A graph node's body belongs to the
//! *graph* and never to the job, so no worker ever drops one:
//! `WorkerThread::discard_skipped_body` says exactly that, and the
//! cancellation early-out that drops an async child's body is a no-op for a
//! graph node. The hazard the scoped *spawn* above had -- a body dropped
//! after the count its waiter reads -- is therefore not reachable on this
//! route at all, and what replaces it is the question of who can still
//! *reach* a node when the corun returns. Reaching one means holding a
//! `Job`: `WorkerThread::invoke_one` resolves the node through `job.parts()`,
//! and `Work::invoke` holds the node's own lock for no longer than the call.
//! Every `Job` owns a share of the graph's storage, and `Job::finish` drops
//! that share *before* it yields the `Finished` the count is paid from -- an
//! order its own docs state and its types enforce -- so the anchor reaching
//! zero already means every job that was dequeued has let the graph go. The
//! second wait covers the copies no counter can speak for: a job still in a
//! worker's queue, a continuation kept out of it, a clone parked on a
//! semaphore, a resumed copy of a preempted node. Each of those is a `Job`
//! and so holds a share, which makes `Arc::get_mut` answering "unique" the
//! statement that none of them exists.
//!
//! **The graph is dropped inside the call**, including on unwind.
//! `ScopeGraph::dispose` takes the builder by value and clears it through
//! [`Taskflow::clear`], which goes through that same `Arc::get_mut`: so the
//! drop of every node -- every closure, and everything it captured from the
//! caller's frame -- happens here, on this frame, and the uniqueness above is
//! *checked* at the one moment it matters rather than assumed. It is called
//! before the value is handed back and before any payload is re-raised, so
//! the unwind [`Executor::scope_graph`] starts leaves nothing of the graph
//! behind it.
//!
//! Four paths reach those lines. **Normal completion**: build, corun,
//! dispose, return the builder's value. **A panic in the builder closure**,
//! caught by a `catch_unwind` as `Scope::run`'s is, so nothing skips what
//! follows: nothing is queued until the builder returns, so there is no join
//! to make and *no task runs at all* -- the one place the graph form parts
//! from [`Executor::scope`], whose children are already in flight when `f`
//! fails -- and the tasks already emplaced are dropped by the same
//! `dispose`. **A panic in a task**: the first payload lands on the corun's
//! anchor, which cancels the rest of that graph, and the nodes skipped for it
//! never have their bodies called and are dropped with the graph;
//! `try_corun` hands the payload back as a value, which is what puts
//! `dispose` before the `resume_unwind`. **A cancelled run** reaches none of
//! it: a corun's topology is the one the frame owns, no
//! [`Canceller`](crate::Canceller) is handed out for it, and cancelling the
//! outer run does not reach a task that is already running, which the
//! [`corun`](crate::executor::corun) module's own `# Design` section has. So
//! the only cancellation a scoped graph sees is the one a failing task of it
//! starts, which is the path before this one.
//!
//! A task cannot reach the builder and add a task borrowing its own locals --
//! [`std::thread::scope`]'s attack, in the shape a graph could have it -- and
//! two independent things refuse it. [`ScopeGraph`] is neither [`Send`] nor
//! [`Sync`], so a task body, which is `Send`, can capture neither a `&` nor a
//! `&mut` to one however the lifetimes work out; and a body is a bare
//! `FnMut()` handed nothing, as [`Scope::spawn`]'s is. The lifetimes refuse
//! it too, which is what also keeps the *builder* from emplacing a body that
//! borrows a local of its own frame: `'scope` is a free region of the builder
//! closure, so a borrow of anything that closure declares cannot satisfy the
//! `+ 'scope` bound a body carries, while a borrow from the frame that opened
//! the call -- the one this API is for -- can.
//!
//! Which node kinds the builder offers, and why the subflow, module and
//! runtime kinds are not among them, is a decision rather than a soundness
//! question; `DESIGN.md`'s entry on the scoped graph has it.
//! `tests/loom_scope_graph.rs` is the model of the join, under the mutation
//! its own doc comment names.

use core::fmt;
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::marker::PhantomData;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, Thread};

use crate::executor::corun::CorunError;
use crate::executor::run_handle::RunError;
use crate::graph::{Handle, Task, Work};
use crate::{Executor, FlowBuilder, Runtime, TaskGroup, Taskflow};

/// The borrowed-spawn half of [`Runtime::scope`] and [`Executor::scope`]:
/// every child spawned through one of these is joined before the `scope`
/// call that built it returns.
///
/// Three lifetimes answer three different questions. `'scope` bounds what a
/// child may capture, and is deliberately *not* tied to this value's own
/// borrow: a child may capture a local `f` itself declares, one that drops
/// when `f` returns and well before the scope call that owns `'call` does.
/// `'call` is this borrow's own -- the duration of the enclosing `scope`
/// call, which the module docs' join rests on lasting at least that long.
/// `'rt` is the enclosed [`Runtime`]'s own lifetime, carried through
/// unchanged; a scope opened by [`Executor::scope`] encloses no runtime, and
/// has `'rt` equal to `'call`.
pub struct Scope<'scope, 'call, 'rt: 'call> {
    /// What this scope's children are spawned under, and what its join
    /// waits on.
    route: Route<'call, 'rt>,
    /// SPIKE: under `RUSTFLOW_PARK_JOINS=1`, an [`Executor::scope`]'s
    /// children as claims, which its join runs itself if no worker has taken
    /// them yet, and then parks for the rest. `None` on the runtime route and
    /// with the switch off.
    park: Option<Parked<'scope>>,
    /// Invariant over `'scope`. Nothing here can actually reach the
    /// cross-thread attack [`std::thread::Scope`]'s own identical marker
    /// defends against -- the module docs say why -- but the marker costs
    /// nothing, and it keeps this type shaped the way every other
    /// scoped-spawn is rather than asking a reader to re-derive why a weaker
    /// one would still be sound here.
    _scope: PhantomData<&'scope mut &'scope ()>,
}

/// The two routes a [`Scope`] is opened through, which differ only in what
/// spawns a child and what waits for it.
///
/// Neither variant is [`Sync`], and so neither is [`Scope`], which the module
/// docs' soundness argument leans on: nothing `Send` can capture a reference
/// to a scope at all.
enum Route<'call, 'rt> {
    /// [`Runtime::scope`]'s. A [`RefCell`] rather than a plain borrow,
    /// because `f` is handed `&Scope` -- so that `Scope::spawn` may be called
    /// more than once without `f` needing `&mut` -- and because the
    /// [`RefCell`] is what makes this variant `!Sync`.
    Runtime(RefCell<&'call mut Runtime<'rt>>),
    /// [`Executor::scope`]'s: a group opened on the calling worker, owned by
    /// the scope so nothing else can submit into it or wait on it.
    /// [`TaskGroup`] is neither [`Send`] nor [`Sync`] already.
    Group(TaskGroup<'call>),
}

/// SPIKE: what a parked [`Executor::scope`] join waits on: how many of its
/// children's bodies have not finished, the thread to wake when none is
/// left, and the first child's panic, caught inside the child.
struct ParkState {
    remaining: AtomicUsize,
    waiter: Mutex<Option<Thread>>,
    panic: Mutex<Option<Box<dyn Any + Send>>>,
}

/// SPIKE: one child of a parked scope. The body is taken by whichever runs
/// it first: the worker its queued job lands on, or the scope's own join.
/// The job that finds it taken does nothing, and may do so after the scope
/// has returned, touching nothing the body borrowed: the body itself, the one
/// thing that borrows, is always taken and run before the join returns.
struct Claim<'scope> {
    body: Mutex<Option<Box<dyn FnOnce() + Send + 'scope>>>,
    state: Arc<ParkState>,
}

impl Claim<'_> {
    /// Runs the body if nobody has, its panic caught and kept as the scope's
    /// first, then counts it finished and wakes the join on the last.
    fn run(&self) {
        let body = self
            .body
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some(body) = body else { return };
        if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(body)) {
            self.state
                .panic
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get_or_insert(payload);
        }
        if self.state.remaining.fetch_sub(1, Ordering::AcqRel) == 1
            && let Some(waiter) = self
                .state
                .waiter
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
        {
            waiter.unpark();
        }
    }
}

/// SPIKE: a parked scope's shared state and its children's claims.
struct Parked<'scope> {
    state: Arc<ParkState>,
    claims: RefCell<Vec<Arc<Claim<'scope>>>>,
    /// Whether a runtime-shaped child was spawned: it needs a [`Runtime`]
    /// the join cannot lend, so it is queued as before and the group is
    /// joined by corun after the claims.
    runtime_children: Cell<bool>,
}

impl<'scope> Parked<'scope> {
    fn new() -> Self {
        Self {
            state: Arc::new(ParkState {
                remaining: AtomicUsize::new(0),
                waiter: Mutex::new(None),
                panic: Mutex::new(None),
            }),
            claims: RefCell::new(Vec::new()),
            runtime_children: Cell::new(false),
        }
    }

    /// A claim on `body`, counted outstanding, kept for the join.
    fn claim(&self, body: Box<dyn FnOnce() + Send + 'scope>) -> Arc<Claim<'scope>> {
        self.state.remaining.fetch_add(1, Ordering::AcqRel);
        let claim = Arc::new(Claim {
            body: Mutex::new(Some(body)),
            state: Arc::clone(&self.state),
        });
        self.claims.borrow_mut().push(Arc::clone(&claim));
        claim
    }

    /// The join: every child no worker has taken is run here, newest first,
    /// and then the thread parks until the bodies running elsewhere finish.
    /// It parks only while every unfinished body is running on some thread,
    /// which is `std::thread::scope`'s wait and cannot deadlock the pool.
    fn join(&self) -> Result<(), RunError> {
        for claim in self.claims.borrow().iter().rev() {
            claim.run();
        }
        *self
            .state
            .waiter
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(thread::current());
        while self.state.remaining.load(Ordering::Acquire) != 0 {
            thread::park();
        }
        *self
            .state
            .waiter
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        match self
            .state
            .panic
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            Some(payload) => Err(RunError::Panicked(payload)),
            None => Ok(()),
        }
    }
}

impl<'scope, 'call, 'rt> Scope<'scope, 'call, 'rt> {
    /// Runs `f` against this scope, joins every child it spawned, and only
    /// then hands back `f`'s value or re-raises the first failure: the three
    /// paths of the module docs, once for both routes.
    fn run<F, R>(self, f: F) -> R
    where
        F: FnOnce(&Self) -> R,
    {
        // `AssertUnwindSafe`: the honest annotation, as `run_body` in
        // `executor::runtime` takes it for the identical shape of call --
        // the state a panicking `f` can leave half-written is reachable only
        // through what it captured.
        let result = panic::catch_unwind(AssertUnwindSafe(|| f(&self)));

        // Unconditional: every one of the module docs' three paths reaches
        // this line, which is the join each of them rests on.
        let joined = match (&self.route, &self.park) {
            // SPIKE: the group is dropped unjoined; what it still counts are
            // the jobs of claims already taken, which do nothing.
            (Route::Group(group), Some(parked)) => {
                let claims = parked.join();
                if parked.runtime_children.get() {
                    claims.and(group.try_corun())
                } else {
                    claims
                }
            }
            (Route::Runtime(runtime), _) => runtime.borrow_mut().try_corun(),
            (Route::Group(group), None) => group.try_corun(),
        };

        match result {
            Err(payload) => panic::resume_unwind(payload),
            Ok(value) => match joined {
                Ok(()) => value,
                Err(RunError::Panicked(payload)) => panic::resume_unwind(payload),
            },
        }
    }
}

impl Executor {
    /// Opens a scope on the calling worker: runs `f` with a [`Scope`] whose
    /// children may borrow from this call's own frame, and waits for every
    /// one of them -- whether `f` did or not -- before returning.
    ///
    /// Upstream's `Executor::task_group()`, whose children capture locals by
    /// reference, with the join its docs leave to the caller ("Failing to do
    /// so results in undefined behavior") made by this call instead. It is
    /// [`Runtime::scope`] for code that runs on a worker but holds no
    /// [`Runtime`], such as a library several calls below a task body; the
    /// module docs have why the two are equally sound.
    ///
    /// The join is a [`TaskGroup::corun`] on the id route, so the stack bound
    /// that method states holds here: the wait nests a frame per child still
    /// outstanding, which is nothing for a fan-out of a few children and the
    /// caller's to respect for a recursion. `DESIGN.md`'s "Executor core" has
    /// the measurements. A cancelled run does not reach these children, the
    /// group having no parent, but a panic in one of them cancels the
    /// siblings that have not started, which are dropped unstarted and still
    /// joined.
    ///
    /// The join is a corun, so the hazard [`Executor::corun`] states under
    /// "Locks held across a corun" applies to it: do not hold a blocking lock
    /// across this call.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use rustflow::Executor;
    ///
    /// /// Library code with no `Runtime` in reach: it fills `out` in two
    /// /// halves, each child borrowing its half of the caller's slice.
    /// fn fill(executor: &Executor, out: &mut [u64]) {
    ///     let (left, right) = out.split_at_mut(out.len() / 2);
    ///     executor
    ///         .scope(|s| {
    ///             s.spawn(|| left.fill(1));
    ///             s.spawn_named("right half", || right.fill(2));
    ///         })
    ///         .expect("called from a worker");
    /// }
    ///
    /// let executor = Arc::new(Executor::new(2));
    /// let sum = executor
    ///     .spawn({
    ///         let executor = Arc::clone(&executor);
    ///         move || {
    ///             let mut numbers = [0u64; 10];
    ///             fill(&executor, &mut numbers);
    ///             numbers.iter().sum::<u64>()
    ///         }
    ///     })
    ///     .wait()
    ///     .expect("no task panicked");
    /// assert_eq!(sum, 5 + 10);
    ///
    /// // Off a worker there is nothing to corun on, so no scope either.
    /// assert!(executor.scope(|_| ()).is_err());
    /// ```
    ///
    /// # Panics
    ///
    /// Panics with whichever payload came first: `f`'s own panic, or the
    /// first panic among the children it spawned -- with every child still
    /// joined first either way. Re-raised through
    /// [`std::panic::resume_unwind`], so the payload keeps its identity.
    ///
    /// # Errors
    ///
    /// [`CorunError::NotAWorker`] if the calling thread is not a worker of
    /// this executor, [`Executor::task_group`]'s one error; `f` is not called.
    pub fn scope<'call, 'scope, F, R>(&'call self, f: F) -> Result<R, CorunError>
    where
        F: FnOnce(&Scope<'scope, 'call, 'call>) -> R,
    {
        let scope = Scope {
            route: Route::Group(self.task_group()?),
            park: crate::executor::park_joins().then(Parked::new),
            _scope: PhantomData,
        };
        Ok(scope.run(f))
    }
}

impl<'rt> Runtime<'rt> {
    /// Opens a scope: runs `f` with a [`Scope`] whose children may borrow
    /// from this call's own frame, and waits for every one of them -- whether
    /// `f` did or not -- before returning.
    ///
    /// Upstream has no equivalent; Rayon's `scope` is the shape this follows,
    /// and the module docs have why it is sound over this crate's own
    /// primitives rather than upstream's. [`Executor::scope`] is the same
    /// call for code that holds no [`Runtime`].
    ///
    /// The join is a corun, so the hazard [`Executor::corun`] states under
    /// "Locks held across a corun" applies to it: do not hold a blocking lock
    /// across this call.
    ///
    /// # Panics
    ///
    /// Panics with whichever payload came first: `f`'s own panic, or the
    /// first panic among the children it spawned -- with every child still
    /// joined first either way. Re-raised through
    /// [`std::panic::resume_unwind`], so the payload keeps its identity.
    ///
    /// ```
    /// use rustflow::prelude::*;
    /// use rustflow::Executor;
    ///
    /// let mut taskflow = Taskflow::new();
    /// taskflow.emplace_runtime(|runtime: &mut Runtime<'_>| {
    ///     // A local the body owns, not an `Arc`: `Runtime::silent_async`
    ///     // could not take a borrow of it, and `Runtime::scope` can.
    ///     let mut total = 0u32;
    ///     let answer = runtime.scope(|s| {
    ///         s.spawn(|| total = 6 * 7);
    ///         // `f`'s own return value, handed straight back by `scope`.
    ///         "done"
    ///     });
    ///     assert_eq!(answer, "done");
    ///     // The child is joined before `scope` returned the line above.
    ///     assert_eq!(total, 42);
    /// });
    ///
    /// Executor::new(2).run(&taskflow).wait().expect("no task panicked");
    /// ```
    pub fn scope<'call, 'scope, F, R>(&'call mut self, f: F) -> R
    where
        F: FnOnce(&Scope<'scope, 'call, 'rt>) -> R,
    {
        Scope {
            route: Route::Runtime(RefCell::new(self)),
            park: None,
            _scope: PhantomData,
        }
        .run(f)
    }
}

impl<'scope, 'call, 'rt> Scope<'scope, 'call, 'rt> {
    /// Spawns `body` under the enclosing [`Runtime::scope`] or
    /// [`Executor::scope`] call, joined before it returns: upstream has no
    /// equivalent on the runtime route, and this is the shape
    /// [`Runtime::silent_async`](crate::Runtime::silent_async) cannot be --
    /// `body` may borrow from the frame that opened this scope instead of
    /// only owning `'static` data.
    ///
    /// A panic out of `body` is this scope's failure, exactly as
    /// [`Runtime::silent_async`](crate::Runtime::silent_async)'s is the
    /// enclosing runtime task's: it is recorded against the node
    /// [`Runtime::scope`] is running on and re-raised from there, after every
    /// sibling has still been joined. On the executor route it is recorded
    /// against the scope's group instead, and cancels the siblings that have
    /// not started.
    ///
    /// ```
    /// use rustflow::prelude::*;
    /// use rustflow::Executor;
    ///
    /// let mut taskflow = Taskflow::new();
    /// taskflow.emplace_runtime(|runtime: &mut Runtime<'_>| {
    ///     let mut numbers = [0u64; 10];
    ///     runtime.scope(|s| {
    ///         let (left, right) = numbers.split_at_mut(5);
    ///         s.spawn(|| left.fill(1));
    ///         s.spawn(|| right.fill(2));
    ///     });
    ///     assert_eq!(numbers.iter().sum::<u64>(), 5 + 10);
    /// });
    ///
    /// Executor::new(2).run(&taskflow).wait().expect("no task panicked");
    /// ```
    pub fn spawn<F>(&self, body: F)
    where
        F: FnOnce() + Send + 'scope,
    {
        let body = self.parked_body(Box::new(body));
        match &self.route {
            Route::Runtime(runtime) => runtime.borrow_mut().silent_async(body),
            Route::Group(group) => group.silent_async(body),
        }
    }

    /// [`Scope::spawn`] with the child's node named `name`, which observers
    /// and the Chrome trace read: [`Executor::spawn_named`] says what the
    /// name is. Upstream's `TaskGroup::silent_async(params, f)`.
    pub fn spawn_named<F>(&self, name: impl Into<String>, body: F)
    where
        F: FnOnce() + Send + 'scope,
    {
        let body = self.parked_body(Box::new(body));
        match &self.route {
            Route::Runtime(runtime) => runtime.borrow_mut().silent_async_named(name, body),
            Route::Group(group) => group.silent_async_named(name, body),
        }
    }

    /// Spawns `body` under the enclosing [`Runtime::scope`] or
    /// [`Executor::scope`] call, handing it a [`Runtime`] of its own, joined
    /// before this scope returns: upstream has no equivalent on the runtime
    /// route, and this is the shape
    /// [`Runtime::silent_async_runtime`](crate::Runtime::silent_async_runtime)
    /// cannot be, for [`Scope::spawn`]'s reason.
    ///
    /// `body` gets a *fresh* runtime handle rather than this scope's own, so
    /// it can spawn and corun under its own node exactly as any runtime task
    /// can; it has no way to reach back into this scope by construction --
    /// the module docs say why that is what keeps the erasure below sound
    /// even for a `body` that spawns further children of its own.
    ///
    /// ```
    /// use std::sync::atomic::{AtomicU64, Ordering};
    ///
    /// use rustflow::prelude::*;
    /// use rustflow::Executor;
    ///
    /// let mut taskflow = Taskflow::new();
    /// taskflow.emplace_runtime(|runtime: &mut Runtime<'_>| {
    ///     let total = AtomicU64::new(0);
    ///     runtime.scope(|s| {
    ///         // The child is itself a runtime task, so it can open a scope
    ///         // of its own -- a fresh one, over its own children, not this
    ///         // one's -- and still borrow `total` from further up.
    ///         s.spawn_runtime(|child: &mut Runtime<'_>| {
    ///             child.scope(|inner| {
    ///                 inner.spawn(|| {
    ///                     total.fetch_add(1, Ordering::Relaxed);
    ///                 });
    ///                 inner.spawn(|| {
    ///                     total.fetch_add(1, Ordering::Relaxed);
    ///                 });
    ///             });
    ///         });
    ///     });
    ///     assert_eq!(total.load(Ordering::Relaxed), 2);
    /// });
    ///
    /// Executor::new(2).run(&taskflow).wait().expect("no task panicked");
    /// ```
    pub fn spawn_runtime<F>(&self, body: F)
    where
        F: for<'a> FnOnce(&mut Runtime<'a>) + Send + 'scope,
    {
        if let Some(parked) = &self.park {
            parked.runtime_children.set(true);
        }
        let body = Self::erase_runtime(Box::new(body));
        match &self.route {
            Route::Runtime(runtime) => runtime.borrow_mut().silent_async_runtime(body),
            Route::Group(group) => group.silent_async_runtime(body),
        }
    }

    /// [`Scope::spawn_runtime`] with the child's node named `name`:
    /// [`Scope::spawn_named`] over the runtime-shaped body.
    pub fn spawn_runtime_named<F>(&self, name: impl Into<String>, body: F)
    where
        F: for<'a> FnOnce(&mut Runtime<'a>) + Send + 'scope,
    {
        if let Some(parked) = &self.park {
            parked.runtime_children.set(true);
        }
        let body = Self::erase_runtime(Box::new(body));
        match &self.route {
            Route::Runtime(runtime) => runtime.borrow_mut().silent_async_runtime_named(name, body),
            Route::Group(group) => group.silent_async_runtime_named(name, body),
        }
    }

    /// SPIKE: `body` as the job to queue: under a parked scope, a job that
    /// runs the body's claim; otherwise the body itself. Erased either way.
    fn parked_body(
        &self,
        body: Box<dyn FnOnce() + Send + 'scope>,
    ) -> Box<dyn FnOnce() + Send + 'static> {
        match &self.park {
            Some(parked) => {
                let claim = parked.claim(body);
                Self::erase(Box::new(move || claim.run()))
            }
            None => Self::erase(body),
        }
    }

    /// Erases `body`'s `'scope` bound to `'static`, so the route's
    /// `silent_async` will take it. An associated function of `Scope` rather
    /// than a free one, so the `'scope` it erases is always a scope's own:
    /// one that some `scope` call joins before it ends.
    fn erase(body: Box<dyn FnOnce() + Send + 'scope>) -> Box<dyn FnOnce() + Send + 'static> {
        // SAFETY: the two boxed trait object types have the same layout -- a
        // lifetime bound carries no runtime representation -- so nothing
        // about the value itself changes. The erased bound never has to be
        // true on its own: neither `scope` returns, and so neither lets the
        // real `'scope` end, until this body has been run to completion or
        // dropped unstarted, which is the join the module docs argue for on
        // every one of its three paths and on both routes.
        unsafe { core::mem::transmute(body) }
    }

    /// [`Scope::erase`] over the runtime-shaped body.
    fn erase_runtime(
        body: Box<dyn for<'a> FnOnce(&mut Runtime<'a>) + Send + 'scope>,
    ) -> Box<dyn for<'a> FnOnce(&mut Runtime<'a>) + Send + 'static> {
        // SAFETY: `Scope::erase`'s erasure over the runtime-shaped body; the
        // justification is identical, and is argued once in the module docs.
        unsafe { core::mem::transmute(body) }
    }
}

/// The builder half of [`Executor::scope_graph`]: a task graph built for one
/// call, whose tasks may borrow from the frame that opened it and whose edges
/// that call's run honours.
///
/// Tasks are addressed by the [`Task`] index each `emplace` hands back, as a
/// [`Taskflow`]'s are, and the graph is owned by this value with **no way to
/// take it out**: no method hands it out, and nothing can stand in for it in
/// a `mem::replace`, this type having no public constructor and being neither
/// [`Default`] nor [`Clone`]. The module docs' "A scoped graph" rests on
/// that, and it is why this is not a [`FlowBuilder`]; `DESIGN.md`'s entry has
/// the rest of that decision, and why the graph is built per call.
///
/// `'scope` bounds what a task may capture, and is deliberately not this
/// value's own borrow: the builder is handed out as `&mut`, and a task may
/// capture a borrow outliving both. It is the lifetime the module docs' join
/// rests on lasting at least as long as the call.
///
/// Both halves of what the type refuses are checked here rather than only
/// asserted. A task may not borrow a local of the frame that *built* it,
/// which ends while the run is still to come:
///
/// ```compile_fail
/// # use rustflow::Executor;
/// # fn f(executor: &Executor) {
/// executor.scope_graph(|g| {
///     let local = String::from("gone before the graph runs");
///     g.emplace(|| println!("{}", local.len()));
/// });
/// # }
/// ```
///
/// And a task may not capture the builder and add a task borrowing its *own*
/// locals -- [`std::thread::scope`]'s attack -- which two rules refuse: a
/// `ScopeGraph` is not [`Send`], and the borrow of `g` could not live for
/// `'scope` even if it were.
///
/// ```compile_fail
/// # use rustflow::Executor;
/// # fn f(executor: &Executor) {
/// executor.scope_graph(|g| {
///     let builder: &mut rustflow::ScopeGraph<'_> = g;
///     g.emplace(move || {
///         let _ = &builder;
///     });
/// });
/// # }
/// ```
pub struct ScopeGraph<'scope> {
    /// The graph being built, and what [`Executor::scope_graph`] coruns. A
    /// whole [`Taskflow`] rather than a bare [`Graph`](crate::Graph) because
    /// [`Executor::try_corun`] takes one, and because [`Taskflow::clear`] is
    /// the uniqueness check `ScopeGraph::dispose` makes.
    taskflow: Taskflow,
    /// Invariant over `'scope`, as [`Scope`]'s own marker is and for the
    /// reason given there.
    _scope: PhantomData<&'scope mut &'scope ()>,
    /// Neither [`Send`] nor [`Sync`], which makes "a task cannot capture the
    /// builder" a claim about traits -- a task body is `Send` -- rather than
    /// a derivation from the borrow rules, which refuse it as well; the
    /// module docs have both halves. The marker costs nothing: a scoped
    /// graph is built, run and dropped on one frame and never crosses a
    /// thread.
    _not_shared: PhantomData<*const ()>,
}

impl Executor {
    /// Builds a graph on the calling worker, runs it to completion there, and
    /// drops it -- every task's closure with it -- before returning.
    ///
    /// `build` is handed a [`ScopeGraph`] whose tasks may borrow from this
    /// call's own frame and whose edges the run honours; when it returns, the
    /// graph is run by one [`Executor::corun`] on this worker, and the call
    /// returns only once every task has run or been skipped. Upstream's
    /// everyday stack-`tf::Taskflow`-and-`corun` idiom with the join made
    /// here rather than left to the caller, and [`Executor::scope`] for work
    /// with edges in it; the module docs have why the erasure is sound.
    ///
    /// The join is a corun, so the hazard [`Executor::corun`] states under
    /// "Locks held across a corun" applies to it: the calling worker may run
    /// any ready job on its own stack while it waits, so do not hold a
    /// blocking lock across this call.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::sync::atomic::{AtomicU64, Ordering};
    ///
    /// use rustflow::Executor;
    ///
    /// /// Library code with no `Runtime` in reach, the shape this is for:
    /// /// one broadcast task, one task per input, one reduce task, every one
    /// /// of them borrowing from this frame for the length of the call.
    /// fn staged_sum(executor: &Executor, inputs: &[u64]) -> u64 {
    ///     let scaled: Vec<AtomicU64> = inputs.iter().map(|_| AtomicU64::new(0)).collect();
    ///     let factor = AtomicU64::new(0);
    ///     let mut total = 0u64;
    ///     // Shared borrows the task closures copy, so each can be `move`.
    ///     let (factor, scaled) = (&factor, &scaled[..]);
    ///     executor
    ///         .scope_graph(|g| {
    ///             let before = g.emplace(move || factor.store(2, Ordering::Relaxed));
    ///             g.name(before, "broadcast");
    ///             let middle: Vec<_> = inputs
    ///                 .iter()
    ///                 .zip(scaled)
    ///                 .map(|(input, slot)| {
    ///                     g.emplace(move || {
    ///                         let factor = factor.load(Ordering::Relaxed);
    ///                         slot.store(input * factor, Ordering::Relaxed);
    ///                     })
    ///                 })
    ///                 .collect();
    ///             // The one task that writes `total`, so a plain `&mut`
    ///             // borrow of it is all this stage needs.
    ///             let after = g.emplace(|| {
    ///                 total = scaled.iter().map(|slot| slot.load(Ordering::Relaxed)).sum();
    ///             });
    ///             g.precede(before, middle.iter().copied());
    ///             g.succeed(after, middle.iter().copied());
    ///         })
    ///         .expect("called from a worker of this executor");
    ///     // Every task is finished and dropped, so the borrows are over.
    ///     total
    /// }
    ///
    /// let executor = Arc::new(Executor::new(3));
    /// let total = executor
    ///     .spawn({
    ///         let executor = Arc::clone(&executor);
    ///         move || staged_sum(&executor, &[1, 2, 3, 4])
    ///     })
    ///     .wait()
    ///     .expect("no task panicked");
    /// assert_eq!(total, 2 * (1 + 2 + 3 + 4));
    ///
    /// // Off a worker there is nothing to corun on, so no scoped graph.
    /// assert!(executor.scope_graph(|_| ()).is_err());
    /// ```
    ///
    /// # Panics
    ///
    /// Panics with whichever payload came first: `build`'s own panic, or the
    /// first panic among the tasks -- in both cases only once the graph and
    /// every closure in it have been dropped, and through
    /// [`std::panic::resume_unwind`] so the payload keeps its identity. A
    /// task's panic leaves the tasks that have not started dropped rather
    /// than run, and a panic in `build` leaves the graph unscheduled, so no
    /// task of it runs at all; the module docs have both paths in full.
    ///
    /// # Errors
    ///
    /// [`CorunError::NotAWorker`] if the calling thread is not a worker of
    /// this executor, [`Executor::corun`]'s one error; `build` is not called.
    pub fn scope_graph<'scope, F, R>(&self, build: F) -> Result<R, CorunError>
    where
        F: FnOnce(&mut ScopeGraph<'scope>) -> R,
    {
        // Refused before `build` is called at all, as `Executor::scope`
        // refuses before `f`: a caller off a worker gets the error and not a
        // graph it has no way to run.
        if self.this_worker_id().is_none() {
            return Err(CorunError::NotAWorker);
        }

        let mut graph = ScopeGraph::new();

        // `AssertUnwindSafe` for `Scope::run`'s reason, and the catch is what
        // keeps a panicking `build` from skipping the two lines below it.
        let built = panic::catch_unwind(AssertUnwindSafe(|| build(&mut graph)));

        // Nothing is queued until `build` has returned, so a `build` that
        // panicked leaves a graph no worker has ever seen: there is nothing to
        // join, and the tasks it did emplace are dropped below without running.
        let ran = if built.is_ok() {
            self.try_corun(graph.taskflow())
        } else {
            Ok(())
        };

        // Before the value is handed back and before any payload is re-raised:
        // every task's closure, and everything it captured from the caller's
        // frame, is dropped here.
        graph.dispose();

        match built {
            Err(payload) => panic::resume_unwind(payload),
            Ok(value) => match ran {
                Ok(()) => Ok(value),
                // `try_corun` rather than `corun` above is what put the drop
                // before this unwind.
                Err(CorunError::Run(RunError::Panicked(payload))) => panic::resume_unwind(payload),
                // Unreachable, the worker check above being the only way a
                // corun of a graph nobody else can name fails otherwise.
                Err(error) => Err(error),
            },
        }
    }
}

impl<'scope> ScopeGraph<'scope> {
    /// An empty, unnamed graph.
    fn new() -> Self {
        Self {
            taskflow: Taskflow::new(),
            _scope: PhantomData,
            _not_shared: PhantomData,
        }
    }

    /// Creates a static task running `callable`, and returns its handle.
    ///
    /// [`FlowBuilder::emplace`] with the one difference this builder exists
    /// for: `callable` is `FnMut() + Send + 'scope` rather than `'static`, so
    /// it may capture a borrow of the frame that opened this scope instead of
    /// only owning what it needs.
    pub fn emplace<C>(&mut self, callable: C) -> Task
    where
        C: FnMut() + Send + 'scope,
    {
        let work = Work::from_boxed(Self::erase_work(Box::new(callable)));
        self.taskflow.graph_mut().add_node(Handle::Static(work))
    }

    /// Creates a condition task running `callable`, and returns its handle.
    ///
    /// [`FlowBuilder::emplace_condition`] over a borrowing body, which is
    /// where the `i32` it returns and the weak dependency on a conditioner
    /// are stated. A cycle through a conditioner is as usable here as in a
    /// [`Taskflow`], and as much the caller's job to leave: the join waits
    /// for the graph to finish, not for a bound on how long it takes.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::sync::atomic::{AtomicUsize, Ordering};
    ///
    /// use rustflow::Executor;
    ///
    /// let executor = Arc::new(Executor::new(2));
    /// let rounds = executor
    ///     .spawn({
    ///         let executor = Arc::clone(&executor);
    ///         move || {
    ///             // A local of this task's own frame, borrowed by two tasks
    ///             // of the graph below rather than put behind an `Arc`.
    ///             let rounds = AtomicUsize::new(0);
    ///             executor
    ///                 .scope_graph(|g| {
    ///                     let init = g.emplace(|| ());
    ///                     // Successor 0 is itself, so 0 goes round again;
    ///                     // 1 is `done`, which leaves the cycle.
    ///                     let again =
    ///                         g.emplace_condition(|| {
    ///                             i32::from(rounds.fetch_add(1, Ordering::Relaxed) >= 2)
    ///                         });
    ///                     let done = g.emplace(|| ());
    ///                     g.precede(init, [again]);
    ///                     g.precede(again, [again, done]);
    ///                 })
    ///                 .expect("called from a worker");
    ///             rounds.load(Ordering::Relaxed)
    ///         }
    ///     })
    ///     .wait()
    ///     .expect("no task panicked");
    /// assert_eq!(rounds, 3);
    /// ```
    pub fn emplace_condition<C>(&mut self, callable: C) -> Task
    where
        C: FnMut() -> i32 + Send + 'scope,
    {
        let work = Work::from_boxed(Self::erase_work(Box::new(callable)));
        self.taskflow.graph_mut().add_node(Handle::Condition(work))
    }

    /// Creates a multi-condition task running `callable`, and returns its
    /// handle.
    ///
    /// [`FlowBuilder::emplace_multi_condition`] over a borrowing body: where
    /// [`ScopeGraph::emplace_condition`] names one successor, this names as
    /// many as it likes under the same per-index rule.
    pub fn emplace_multi_condition<C>(&mut self, callable: C) -> Task
    where
        C: FnMut() -> Vec<i32> + Send + 'scope,
    {
        let work = Work::from_boxed(Self::erase_work(Box::new(callable)));
        self.taskflow
            .graph_mut()
            .add_node(Handle::MultiCondition(work))
    }

    /// Names `task`, which observers and the Chrome trace read and the DOT
    /// dump labels: [`TaskMut::name`](crate::TaskMut::name), as a call of its
    /// own because a handle here is the [`Task`] index rather than a borrow to
    /// chain off.
    ///
    /// # Panics
    ///
    /// Panics if `task` does not address a task of this graph.
    pub fn name(&mut self, task: Task, name: impl Into<String>) {
        self.taskflow.task(task).name(name);
    }

    /// Makes `task` a dependency of every task in `successors`:
    /// [`TaskMut::precede`](crate::TaskMut::precede).
    ///
    /// # Panics
    ///
    /// Panics if any handle does not address a task of this graph.
    pub fn precede(&mut self, task: Task, successors: impl IntoIterator<Item = Task>) {
        self.taskflow.task(task).precede(successors);
    }

    /// Makes every task in `predecessors` a dependency of `task`:
    /// [`TaskMut::succeed`](crate::TaskMut::succeed).
    ///
    /// # Panics
    ///
    /// Panics if any handle does not address a task of this graph.
    pub fn succeed(&mut self, task: Task, predecessors: impl IntoIterator<Item = Task>) {
        self.taskflow.task(task).succeed(predecessors);
    }

    /// Adds a dependency between each adjacent pair of `tasks`, so that
    /// `[a, b, c]` becomes `a -> b -> c`: [`FlowBuilder::linearize`].
    ///
    /// # Panics
    ///
    /// Panics if any handle does not address a task of this graph.
    pub fn linearize(&mut self, tasks: impl IntoIterator<Item = Task>) {
        self.taskflow.linearize(tasks);
    }

    /// Names the graph itself, which is the label of the cluster
    /// [`ScopeGraph::dump`] writes: [`Taskflow::set_name`]. Nothing in the run
    /// reads it.
    pub fn set_name(&mut self, name: impl Into<String>) {
        self.taskflow.set_name(name);
    }

    /// Dumps the graph as a Graphviz DOT document: [`Taskflow::dump`], so that
    /// a consumer can show one call's inner graph as a cluster of its own.
    ///
    /// Callable at any point while the graph is being built, which is before
    /// it runs -- the builder is the only place a value of this type can be
    /// reached from.
    ///
    /// # Panics
    ///
    /// Panics if the formatting machinery fails, which writing to a `String`
    /// cannot do.
    #[must_use]
    pub fn dump(&self) -> String {
        self.taskflow.dump()
    }

    /// Dumps the graph as Graphviz DOT into an existing writer:
    /// [`Taskflow::dump_into`].
    ///
    /// # Errors
    ///
    /// Returns any error the writer returns.
    pub fn dump_into(&self, out: &mut impl fmt::Write) -> fmt::Result {
        self.taskflow.dump_into(out)
    }

    /// The graph to corun, borrowed for that one call.
    fn taskflow(&self) -> &Taskflow {
        &self.taskflow
    }

    /// Drops every task of this graph, and so every closure in it, on the
    /// frame that built it.
    ///
    /// [`Taskflow::clear`] goes through `Arc::get_mut`, which makes this the
    /// check as well as the drop: it refuses unless this frame holds the last
    /// share of the graph, which is what [`Executor::corun`] promises of the
    /// line after it returns.
    ///
    /// # Panics
    ///
    /// Panics if a job of the graph's run still holds a share of it, which
    /// would mean the corun returned early -- a scheduler defect, not
    /// anything a caller can cause.
    fn dispose(mut self) {
        self.taskflow.clear();
    }

    /// Erases `body`'s `'scope` bound to `'static`, so that [`Work`] will
    /// take it. Generic over the return type, so the static shape and the two
    /// conditioner shapes of a work handle share this one site; an associated
    /// function of [`ScopeGraph`] rather than a free one, so the `'scope` it
    /// erases is always a scoped graph's own -- one that some `scope_graph`
    /// call joins and drops before it ends.
    fn erase_work<R>(
        body: Box<dyn FnMut() -> R + Send + 'scope>,
    ) -> Box<dyn FnMut() -> R + Send + 'static> {
        // SAFETY: the two boxed trait object types have the same layout -- a
        // lifetime bound carries no runtime representation -- so nothing
        // about the value itself changes, exactly as in `Scope::erase`. The
        // erased bound never has to be true on its own: `scope_graph` does
        // not return, and so does not let the real `'scope` end, until the
        // graph holding this body has been run to completion and dropped,
        // which the module docs' "A scoped graph" section argues on each of
        // its four paths.
        unsafe { core::mem::transmute(body) }
    }
}
