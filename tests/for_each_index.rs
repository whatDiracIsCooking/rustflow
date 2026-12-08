//! Translated from the `for_each_index` and `for_each_by_index` sections of
//! `unittests/test_for_each.cpp` (Taskflow v4.1.0).
//!
//! Upstream's `for_each<P>(unsigned)` tests `for_each_index` and `for_each`
//! (the slice form) in one function, under one family of `ParallelFor.*`
//! `TEST_CASE`s; `src/algorithm/for_each.rs` is a sibling module ported
//! separately and claims those names for the `for_each` half (its own
//! issue's acceptance), so [`parallel_for_index`] below is this file's own
//! name for the `for_each_index` half of that same upstream function, over
//! every partitioner the way upstream's `TEST_CASE`s already sweep it.
//!
//! Three upstream sections are not here, each for a reason already settled
//! in `src/algorithm/for_each_index.rs`'s own `# Design` section: that
//! module does not take `beg`/`end`/`step`/`range` as upstream's deferred
//! `std::ref` providers, only as fixed values, so there is nothing here to
//! call `StatefulParallelFor.*`, `StatefulForEach.NegativeIndexRange.*` or
//! the `std::ref(range)` half of `ForEachIndex`'s own stateful case with.
//! `MultipleParallelForEach.*` is the fourth: it drives `for_each` and
//! `for_each_index` over the same taskflow in one case, which is exactly
//! the shared-file boundary `for_each.rs` and this file agreed to keep by
//! not testing each other's half.
//!
//! `ForEachIndex.NegativeIndex.*`'s sweep keeps upstream's full
//! `beg`/`end`/`step` ranges -- the case is cheap per run, the loop is what
//! upstream actually asserts over, and trimming it would be trimming the
//! claim rather than the runtime.
//!
//! [`range_based_for_each_index_nd`] at the bottom is this file's own case
//! for `for_each_by_index_nd` (#192): no upstream case to translate, since
//! `IndexRanges<T, N>` for `N > 1` is this port's own addition to
//! `for_each_by_index`, but swept over the same partitioner family and
//! worker-count matrix as [`range_based_for_each_index`] above it.

use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rustflow::Executor;
use rustflow::algorithm::AlgorithmBuilder;
use rustflow::algorithm::for_each_index::{ChunkTask, IndexDispatch};
use rustflow::algorithm::index_range::{IndexRange, IndexRanges, distance};
use rustflow::algorithm::partitioner::{
    DefaultClosureWrapper, DefaultPartitioner, DynamicPartitioner, GuidedPartitioner,
    RandomPartitioner, StaticPartitioner,
};
use rustflow::prelude::*;

#[macro_use]
mod common;
#[path = "common/counters.rs"]
mod counters;

use counters::{count, counter};

// ----------------------------------------------------------------------------
// the for_each_index half of upstream's `for_each<P>(unsigned)`
// ----------------------------------------------------------------------------

/// The `for_each_index` half of upstream's shared `for_each<P>(unsigned)`:
/// every `n` from 0 to 150, every power-of-two step up to 16 and every
/// listed chunk size, `taskflow.for_each_index(beg, beg + n, s, ...)` visits
/// exactly the indices upstream's own loop computes, each exactly once.
fn parallel_for_index<P>(make: impl Fn(usize) -> P, workers: usize)
where
    P: IndexDispatch + Clone + Send + 'static,
{
    let executor = Executor::new(workers);
    let vec: Vec<AtomicI64> = (0..1024).map(|_| AtomicI64::new(-1)).collect();
    let vec = Arc::new(vec);

    for n in 0_i64..=150 {
        let beg: i64 = fastrand_like(n) % 300 - 150;
        let end = beg + n;

        for s in [1_i64, 2, 4, 8, 16] {
            for &c in &[0_usize, 1, 3, 7, 99] {
                let counter = counter();
                let counted = Arc::clone(&counter);
                let vec_body = Arc::clone(&vec);

                let mut taskflow = Taskflow::new();
                taskflow.for_each_index(
                    beg,
                    end,
                    s,
                    move |i: i64| {
                        counted.fetch_add(1, Ordering::Relaxed);
                        let slot = usize::try_from(i - beg).expect("i - beg is non-negative here");
                        vec_body[slot].store(i, Ordering::Relaxed);
                    },
                    make(c),
                );

                executor.run(&taskflow).wait().expect("no task panicked");

                let expected = usize::try_from((n + s - 1) / s).expect("non-negative count");
                assert_eq!(count(&counter), expected, "n={n} s={s} c={c}");

                let mut i = beg;
                while i < end {
                    let slot = usize::try_from(i - beg).expect("i - beg is non-negative here");
                    assert_eq!(vec[slot].load(Ordering::Relaxed), i, "n={n} s={s} c={c}");
                    vec[slot].store(-1, Ordering::Relaxed);
                    i += s;
                }
                for (slot, value) in vec.iter().enumerate() {
                    assert_eq!(
                        value.load(Ordering::Relaxed),
                        -1,
                        "slot {slot}, n={n} s={s} c={c}"
                    );
                }
            }
        }
    }
}

/// A small, deterministic stand-in for upstream's `::rand() % 300`: this
/// suite only needs `beg` to vary across `n`, not to be unpredictable, and a
/// fixed recurrence keeps a failing case reproducible without a seed to
/// report.
fn fastrand_like(n: i64) -> i64 {
    (n.wrapping_mul(2_654_435_761) >> 8) & 0x7fff_ffff
}

fn parallel_for_index_static(workers: usize) {
    parallel_for_index(StaticPartitioner::<DefaultClosureWrapper>::new, workers);
}

fn parallel_for_index_guided(workers: usize) {
    parallel_for_index(GuidedPartitioner::<DefaultClosureWrapper>::new, workers);
}

fn parallel_for_index_dynamic(workers: usize) {
    parallel_for_index(DynamicPartitioner::<DefaultClosureWrapper>::new, workers);
}

fn parallel_for_index_random(workers: usize) {
    parallel_for_index(RandomPartitioner::<DefaultClosureWrapper>::new, workers);
}

worker_matrix! {
    parallel_for_index_static {
        parallel_for_index_static_1_worker(1),
        parallel_for_index_static_2_workers(2),
        parallel_for_index_static_3_workers(3),
        parallel_for_index_static_4_workers(4),
    }
}

worker_matrix! {
    parallel_for_index_guided {
        parallel_for_index_guided_1_worker(1),
        parallel_for_index_guided_2_workers(2),
        parallel_for_index_guided_3_workers(3),
        parallel_for_index_guided_4_workers(4),
    }
}

worker_matrix! {
    parallel_for_index_dynamic {
        parallel_for_index_dynamic_1_worker(1),
        parallel_for_index_dynamic_2_workers(2),
        parallel_for_index_dynamic_3_workers(3),
        parallel_for_index_dynamic_4_workers(4),
    }
}

worker_matrix! {
    parallel_for_index_random {
        parallel_for_index_random_1_worker(1),
        parallel_for_index_random_2_workers(2),
        parallel_for_index_random_3_workers(3),
        parallel_for_index_random_4_workers(4),
    }
}

// ----------------------------------------------------------------------------
// ForEachIndex.NegativeIndex
// ----------------------------------------------------------------------------

/// Upstream's `test_for_each_index_negative`: every `(beg, end, step)` with
/// a negative step from 10 down to -10 visits exactly as many indices as a
/// plain backward walk would.
fn for_each_index_negative(workers: usize) {
    let executor = Executor::new(workers);

    for beg in (-10..=10_i32).rev() {
        for end in (-10..=beg).rev() {
            for s in 1..=(beg - end) {
                let mut n = 0_i32;
                let mut b = beg;
                while b > end {
                    n += 1;
                    b -= s;
                }

                let counter = counter();
                let counted = Arc::clone(&counter);

                let mut taskflow = Taskflow::new();
                taskflow.for_each_index(
                    beg,
                    end,
                    -s,
                    move |_: i32| {
                        counted.fetch_add(1, Ordering::Relaxed);
                    },
                    DefaultPartitioner::default(),
                );
                executor.run(&taskflow).wait().expect("no task panicked");

                assert_eq!(
                    count(&counter),
                    usize::try_from(n).expect("non-negative count"),
                    "beg={beg} end={end} step={s}"
                );
            }
        }
    }
}

worker_matrix! {
    for_each_index_negative {
        for_each_index_negative_1_worker(1),
        for_each_index_negative_2_workers(2),
        for_each_index_negative_3_workers(3),
        for_each_index_negative_4_workers(4),
    }
}

// ----------------------------------------------------------------------------
// ForEachIndex.InvalidRange
// ----------------------------------------------------------------------------

/// An invalid range (`beg > end` on a non-negative step) visits nothing.
#[test]
fn for_each_index_invalid_range_visits_nothing() {
    let counter = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&counter);

    let mut flow = Taskflow::new();
    flow.for_each_index(
        0_i32,
        -1,
        1,
        move |i: i32| {
            counted.fetch_add(usize::try_from(i).unwrap_or(0), Ordering::Relaxed);
        },
        DefaultPartitioner::default(),
    );

    Executor::new(2)
        .run(&flow)
        .wait()
        .expect("no task panicked");
    assert_eq!(counter.load(Ordering::Relaxed), 0);
}

// ----------------------------------------------------------------------------
// ForEachIndex.HeterogeneousRange
// ----------------------------------------------------------------------------

/// `beg`/`end`/`step` of an unsigned index type: the sum `1 + .. + 9`.
#[test]
fn for_each_index_heterogeneous_range_sums_to_the_triangular_number() {
    let counter = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&counter);

    let from: usize = 1;
    let to: usize = 10;
    let step: usize = 1;

    let mut flow = Taskflow::new();
    flow.for_each_index(
        from,
        to,
        step,
        move |i: usize| {
            counted.fetch_add(i, Ordering::Relaxed);
        },
        DefaultPartitioner::default(),
    );

    Executor::new(2)
        .run(&flow)
        .wait()
        .expect("no task panicked");
    assert_eq!(counter.load(Ordering::Relaxed), to * (to - 1) / 2);
}

// ----------------------------------------------------------------------------
// range-based for_each_index (for_each_by_index)
// ----------------------------------------------------------------------------

/// Upstream's `range_based_for_each_index<P>`: every `(beg, end, step)` with
/// a negative step from 10 down to -10, `for_each_by_index` hands every
/// chunk its own correctly-sized sub-range and every chunk together covers
/// the whole range exactly once.
fn range_based_for_each_index<P>(make: impl Fn(usize) -> P, workers: usize)
where
    P: IndexDispatch + Clone + Send + 'static,
{
    let executor = Executor::new(workers);

    for beg in (-10..=10_i32).rev() {
        for end in (-10..=beg).rev() {
            for s in 1..=(beg - end) {
                let n = distance(beg, end, -s);

                for c in 0..3_usize {
                    let counter = Arc::new(AtomicUsize::new(0));
                    let counted = Arc::clone(&counter);

                    let range = IndexRange::new(beg, end, -s);
                    assert_eq!(range.size(), n, "beg={beg} end={end} step={s}");

                    let mut taskflow = Taskflow::new();
                    taskflow.for_each_by_index(
                        range,
                        move |chunk: IndexRange<i32>| {
                            let mut l = 0_usize;
                            let mut j = chunk.begin();
                            while j > chunk.end() {
                                l += 1;
                                j += chunk.step_size();
                            }
                            assert_eq!(chunk.size(), l);
                            counted.fetch_add(l, Ordering::Relaxed);
                        },
                        make(c),
                    );
                    executor.run(&taskflow).wait().expect("no task panicked");
                    assert_eq!(
                        counter.load(Ordering::Relaxed),
                        n,
                        "beg={beg} end={end} step={s} c={c}"
                    );
                }
            }
        }
    }
}

fn range_based_for_each_index_static(workers: usize) {
    range_based_for_each_index(StaticPartitioner::<DefaultClosureWrapper>::new, workers);
}

fn range_based_for_each_index_guided(workers: usize) {
    range_based_for_each_index(GuidedPartitioner::<DefaultClosureWrapper>::new, workers);
}

fn range_based_for_each_index_dynamic(workers: usize) {
    range_based_for_each_index(DynamicPartitioner::<DefaultClosureWrapper>::new, workers);
}

worker_matrix! {
    range_based_for_each_index_static {
        range_based_for_each_index_static_1_worker(1),
        range_based_for_each_index_static_2_workers(2),
        range_based_for_each_index_static_3_workers(3),
        range_based_for_each_index_static_4_workers(4),
    }
}

worker_matrix! {
    range_based_for_each_index_guided {
        range_based_for_each_index_guided_1_worker(1),
        range_based_for_each_index_guided_2_workers(2),
        range_based_for_each_index_guided_3_workers(3),
        range_based_for_each_index_guided_4_workers(4),
    }
}

worker_matrix! {
    range_based_for_each_index_dynamic {
        range_based_for_each_index_dynamic_1_worker(1),
        range_based_for_each_index_dynamic_2_workers(2),
        range_based_for_each_index_dynamic_3_workers(3),
        range_based_for_each_index_dynamic_4_workers(4),
    }
}

// ----------------------------------------------------------------------------
// ClosureWrapper.for_each_index.*
// ----------------------------------------------------------------------------

/// Upstream's `ClosureWrapper.for_each_index.Static`: a [`StaticPartitioner`]
/// with chunk size 1 spawns exactly one task per worker, so its wrapper
/// runs exactly once per worker and every element sees that worker's own
/// thread-local context.
#[test]
fn closure_wrapper_for_each_index_static_runs_once_per_worker() {
    for workers in 1..16 {
        let executor = Executor::new(workers);
        let wrapper_calls = Arc::new(AtomicUsize::new(0));
        let element_calls = Arc::new(AtomicUsize::new(0));
        let seen: Arc<Vec<AtomicI64>> = Arc::new((0..100).map(|_| AtomicI64::new(-1)).collect());

        let counted_wrapper = Arc::clone(&wrapper_calls);
        let part = StaticPartitioner::with_closure_wrapper(1, move |task: &mut dyn FnMut()| {
            counted_wrapper.fetch_add(1, Ordering::Relaxed);
            let workers = i32::try_from(workers).expect("worker count fits in i32");
            CONTEXT_FOR_CLOSURE_WRAPPER_TEST.with(|c| c.set(workers));
            task();
            CONTEXT_FOR_CLOSURE_WRAPPER_TEST.with(|c| c.set(0));
        });

        let counted_element = Arc::clone(&element_calls);
        let seen_body = Arc::clone(&seen);
        let mut taskflow = Taskflow::new();
        taskflow.for_each_index(
            0_i32,
            100,
            1,
            move |i: i32| {
                counted_element.fetch_add(1, Ordering::Relaxed);
                let context = CONTEXT_FOR_CLOSURE_WRAPPER_TEST.with(std::cell::Cell::get);
                let slot = usize::try_from(i).expect("non-negative");
                seen_body[slot].store(i64::from(context), Ordering::Relaxed);
            },
            part,
        );
        executor.run(&taskflow).wait().expect("no task panicked");

        assert_eq!(
            element_calls.load(Ordering::Relaxed),
            100,
            "{workers} worker(s)"
        );
        let expected_context = i64::from(i32::try_from(workers).unwrap());
        for (i, value) in seen.iter().enumerate() {
            assert_eq!(
                value.load(Ordering::Relaxed),
                expected_context,
                "index {i}, {workers} worker(s)"
            );
        }
        assert_eq!(
            wrapper_calls.load(Ordering::Relaxed),
            workers,
            "{workers} worker(s)"
        );
    }
}

thread_local! {
    static CONTEXT_FOR_CLOSURE_WRAPPER_TEST: std::cell::Cell<i32> = const { std::cell::Cell::new(0) };
}

/// Upstream's `ClosureWrapper.for_each_index.Dynamic`: a [`DynamicPartitioner`]
/// may spawn fewer tasks than there are workers if one worker's cursor race
/// drains the range first, so the wrapper runs at most once per worker
/// rather than exactly once -- upstream's own comment on the case.
#[test]
fn closure_wrapper_for_each_index_dynamic_runs_at_most_once_per_worker() {
    const UPPER: usize = 1000;

    for workers in 1..16_usize {
        let executor = Executor::new(workers);
        let wrapper_calls = Arc::new(AtomicUsize::new(0));
        let element_calls = Arc::new(AtomicUsize::new(0));

        let counted_wrapper = Arc::clone(&wrapper_calls);
        let chunk = (UPPER / workers / 2).max(1);
        let part =
            DynamicPartitioner::with_closure_wrapper(chunk, move |task: &mut dyn FnMut()| {
                counted_wrapper.fetch_add(1, Ordering::Relaxed);
                task();
            });

        let counted_element = Arc::clone(&element_calls);
        let mut taskflow = Taskflow::new();
        taskflow.for_each_index(
            0_i64,
            i64::try_from(UPPER).unwrap(),
            1,
            move |_: i64| {
                counted_element.fetch_add(1, Ordering::Relaxed);
            },
            part,
        );
        executor.run(&taskflow).wait().expect("no task panicked");

        assert_eq!(
            element_calls.load(Ordering::Relaxed),
            UPPER,
            "{workers} worker(s)"
        );
        assert!(
            wrapper_calls.load(Ordering::Relaxed) <= workers,
            "{workers} worker(s)"
        );
    }
}

// ----------------------------------------------------------------------------
// for_each_by_index_nd (#192)
// ----------------------------------------------------------------------------

/// Every `(i, j)` of a 2-D range is visited exactly once, for every
/// partitioner and every worker count: this file's own case for
/// `for_each_by_index_nd`, over the same sweep shape as
/// [`range_based_for_each_index`].
fn range_based_for_each_index_nd<P>(make: impl Fn(usize) -> P, workers: usize)
where
    P: IndexDispatch + Clone + Send + 'static,
{
    let executor = Executor::new(workers);
    let rows = 9_usize;
    let cols = 13_usize;

    for c in 0..3_usize {
        let seen: Arc<Vec<AtomicUsize>> =
            Arc::new((0..rows * cols).map(|_| AtomicUsize::new(0)).collect());
        let marked = Arc::clone(&seen);

        let range = IndexRanges::from_ranges([
            IndexRange::new(0_i32, i32::try_from(rows).expect("rows fits in i32"), 1),
            IndexRange::new(0_i32, i32::try_from(cols).expect("cols fits in i32"), 1),
        ]);

        let mut taskflow = Taskflow::new();
        taskflow.for_each_by_index_nd(
            range,
            move |chunk: IndexRanges<i32, 2>| {
                let (i_beg, i_end, i_step) = chunk.dim(0);
                let (j_beg, j_end, j_step) = chunk.dim(1);
                let mut i = i_beg;
                while if i_step > 0 { i < i_end } else { i > i_end } {
                    let mut j = j_beg;
                    while if j_step > 0 { j < j_end } else { j > j_end } {
                        let row = usize::try_from(i).expect("row is non-negative in this test");
                        let col = usize::try_from(j).expect("col is non-negative in this test");
                        marked[row * cols + col].fetch_add(1, Ordering::Relaxed);
                        j += j_step;
                    }
                    i += i_step;
                }
            },
            make(c),
        );
        executor.run(&taskflow).wait().expect("no task panicked");

        for (idx, value) in seen.iter().enumerate() {
            assert_eq!(
                value.load(Ordering::Relaxed),
                1,
                "cell {idx}, c={c}, {workers} worker(s)"
            );
        }
    }
}

fn range_based_for_each_index_nd_static(workers: usize) {
    range_based_for_each_index_nd(StaticPartitioner::<DefaultClosureWrapper>::new, workers);
}

fn range_based_for_each_index_nd_guided(workers: usize) {
    range_based_for_each_index_nd(GuidedPartitioner::<DefaultClosureWrapper>::new, workers);
}

fn range_based_for_each_index_nd_dynamic(workers: usize) {
    range_based_for_each_index_nd(DynamicPartitioner::<DefaultClosureWrapper>::new, workers);
}

fn range_based_for_each_index_nd_random(workers: usize) {
    range_based_for_each_index_nd(RandomPartitioner::<DefaultClosureWrapper>::new, workers);
}

worker_matrix! {
    range_based_for_each_index_nd_static {
        range_based_for_each_index_nd_static_1_worker(1),
        range_based_for_each_index_nd_static_2_workers(2),
        range_based_for_each_index_nd_static_3_workers(3),
        range_based_for_each_index_nd_static_4_workers(4),
    }
}

worker_matrix! {
    range_based_for_each_index_nd_guided {
        range_based_for_each_index_nd_guided_1_worker(1),
        range_based_for_each_index_nd_guided_2_workers(2),
        range_based_for_each_index_nd_guided_3_workers(3),
        range_based_for_each_index_nd_guided_4_workers(4),
    }
}

worker_matrix! {
    range_based_for_each_index_nd_dynamic {
        range_based_for_each_index_nd_dynamic_1_worker(1),
        range_based_for_each_index_nd_dynamic_2_workers(2),
        range_based_for_each_index_nd_dynamic_3_workers(3),
        range_based_for_each_index_nd_dynamic_4_workers(4),
    }
}

worker_matrix! {
    range_based_for_each_index_nd_random {
        range_based_for_each_index_nd_random_1_worker(1),
        range_based_for_each_index_nd_random_2_workers(2),
        range_based_for_each_index_nd_random_3_workers(3),
        range_based_for_each_index_nd_random_4_workers(4),
    }
}

// ----------------------------------------------------------------------------
// This port's own: what the `Runtime` methods walk, how many chunk tasks an
// entry point dispatches, and the handout `IndexDispatch::dispatch` makes
// ----------------------------------------------------------------------------

/// The first index of every walk below, and its step: a negative `begin` and
/// a step of three, so an index computed as `begin * step * position` or
/// `begin + step + position` is a different index rather than the same one.
const WALK_BEGIN: i32 = -150;
/// See [`WALK_BEGIN`].
const WALK_STEP: i32 = 3;
/// How many indices [`walk_range`] covers.
const WALK_COUNT: i32 = 97;

/// The range every case under this banner walks.
fn walk_range() -> IndexRange<i32> {
    IndexRange::new(WALK_BEGIN, WALK_BEGIN + WALK_STEP * WALK_COUNT, WALK_STEP)
}

/// Runs [`Runtime::for_each_index`] over [`walk_range`] on `workers` workers
/// under a static partitioner of chunk size `chunk`, and asserts it visited
/// every index of that range exactly once and nothing else.
///
/// The body borrows the counters out of the calling runtime body's own frame,
/// which is what this method exists for; the case next to this one in
/// `src/algorithm/for_each_index.rs`'s own test module asserts that the
/// borrow *compiles*, which is a different claim and is why every mutant of
/// this method's own arithmetic survived the first run of #479.
fn runtime_for_each_index_walk(workers: usize, chunk: usize) {
    let range = walk_range();
    let count = usize::try_from(WALK_COUNT).expect("WALK_COUNT is positive");

    let mut taskflow = Taskflow::new();
    taskflow.emplace_runtime(move |runtime: &mut Runtime<'_>| {
        let visits: Vec<AtomicUsize> = (0..count).map(|_| AtomicUsize::new(0)).collect();
        let strangers = AtomicUsize::new(0);

        runtime.for_each_index(
            range.begin(),
            range.end(),
            range.step_size(),
            |i: i32| {
                let offset = i - WALK_BEGIN;
                let slot = usize::try_from(offset / WALK_STEP).ok();
                match slot.filter(|_| offset % WALK_STEP == 0) {
                    Some(slot) if slot < count => {
                        visits[slot].fetch_add(1, Ordering::Relaxed);
                    }
                    _ => {
                        strangers.fetch_add(1, Ordering::Relaxed);
                    }
                }
            },
            StaticPartitioner::<DefaultClosureWrapper>::new(chunk),
        );

        assert_eq!(
            strangers.load(Ordering::Relaxed),
            0,
            "an index outside the range was visited, {workers} worker(s), chunk {chunk}"
        );
        for (slot, visited) in visits.iter().enumerate() {
            assert_eq!(
                visited.load(Ordering::Relaxed),
                1,
                "index {slot} of the walk, {workers} worker(s), chunk {chunk}"
            );
        }
    });

    Executor::new(workers)
        .run(&taskflow)
        .wait()
        .expect("no task panicked");
}

/// [`Runtime::for_each_index`] walks exactly the indices the sequential walk
/// from `begin` does, each once, down both of its paths: the serial one its
/// two short-circuits take (one worker, and a chunk size the whole range
/// fits in) and the dispatched one (#479).
#[test]
fn runtime_for_each_index_visits_every_index_exactly_once() {
    runtime_for_each_index_walk(1, 0);
    runtime_for_each_index_walk(4, 1000);
    runtime_for_each_index_walk(4, 0);
}

/// The `(begin, end, step_size)` of every sub-range
/// [`Runtime::for_each_by_index`] hands `f`, in the order a static
/// partitioner's own chunks are handed out, read off the calling body's own
/// frame.
fn runtime_for_each_by_index_chunks(workers: usize, chunk: usize) -> Vec<(i32, i32, i32)> {
    let range = walk_range();
    let published = Arc::new(Mutex::new(Vec::new()));
    let collected = Arc::clone(&published);

    let mut taskflow = Taskflow::new();
    taskflow.emplace_runtime(move |runtime: &mut Runtime<'_>| {
        let seen: Mutex<Vec<(i32, i32, i32)>> = Mutex::new(Vec::new());
        runtime.for_each_by_index(
            range,
            |piece: IndexRange<i32>| {
                seen.lock().expect("uncontended").push((
                    piece.begin(),
                    piece.end(),
                    piece.step_size(),
                ));
            },
            StaticPartitioner::<DefaultClosureWrapper>::new(chunk),
        );
        let mut seen = seen.into_inner().expect("uncontended");
        seen.sort_unstable();
        *collected.lock().expect("uncontended") = seen;
    });

    Executor::new(workers)
        .run(&taskflow)
        .wait()
        .expect("no task panicked");

    published.lock().expect("uncontended").clone()
}

/// [`Runtime::for_each_by_index`] hands `f` sub-ranges that tile its own
/// range: one per worker down the dispatched path, each carrying the range's
/// own step, and the whole range in a single call down either of the two
/// serial short-circuits -- which is the difference the first run of #479
/// found nothing asserting (#479).
#[test]
fn runtime_for_each_by_index_hands_out_sub_ranges_that_tile_its_range() {
    let range = walk_range();
    let whole = vec![(range.begin(), range.end(), range.step_size())];
    assert_eq!(runtime_for_each_by_index_chunks(1, 0), whole);
    assert_eq!(runtime_for_each_by_index_chunks(4, 1000), whole);

    // A static partitioner of chunk size zero gives worker `i` of four
    // `n / 4` positions, the first `n % 4` of them one more, and a stride
    // past the end of the range, so the four chunks are exactly the four
    // contiguous blocks of that split -- in positions 0, 25, 49 and 73 of
    // 97.
    let piece = |from: i32, to: i32| {
        (
            WALK_BEGIN + WALK_STEP * from,
            WALK_BEGIN + WALK_STEP * to,
            WALK_STEP,
        )
    };
    assert_eq!(
        runtime_for_each_by_index_chunks(4, 0),
        vec![piece(0, 25), piece(25, 49), piece(49, 73), piece(73, 97)]
    );
}

/// One sub-range of a two-dimensional [`IndexRanges`], as its two dimensions'
/// own `(begin, end, step_size)` tuples.
type NdChunk = ((i32, i32, i32), (i32, i32, i32));

/// Every dimension of every sub-range [`Runtime::for_each_by_index_nd`] hands
/// `f`, sorted, read off the calling body's own frame.
fn runtime_for_each_by_index_nd_chunks(workers: usize, chunk: usize) -> Vec<NdChunk> {
    let range =
        IndexRanges::from_ranges([IndexRange::new(0_i32, 9, 1), IndexRange::new(0_i32, 13, 1)]);
    let published = Arc::new(Mutex::new(Vec::new()));
    let collected = Arc::clone(&published);

    let mut taskflow = Taskflow::new();
    taskflow.emplace_runtime(move |runtime: &mut Runtime<'_>| {
        let seen: Mutex<Vec<NdChunk>> = Mutex::new(Vec::new());
        runtime.for_each_by_index_nd(
            range,
            |piece: IndexRanges<i32, 2>| {
                seen.lock()
                    .expect("uncontended")
                    .push((piece.dim(0), piece.dim(1)));
            },
            StaticPartitioner::<DefaultClosureWrapper>::new(chunk),
        );
        let mut seen = seen.into_inner().expect("uncontended");
        seen.sort_unstable();
        *collected.lock().expect("uncontended") = seen;
    });

    Executor::new(workers)
        .run(&taskflow)
        .wait()
        .expect("no task panicked");

    published.lock().expect("uncontended").clone()
}

/// [`Runtime::for_each_by_index_nd`] splits dimension 0 and copies every
/// other dimension through: nine rows of thirteen columns come back as four
/// row-blocks of the whole inner dimension, and a serial short-circuit hands
/// the product back in one call. A chunk's row bounds are what the row size
/// multiplies into a flattened position, so this is also what pins that
/// multiplication and the `n / n_outer` it is taken from (#479).
#[test]
fn runtime_for_each_by_index_nd_splits_only_dimension_zero() {
    let whole = vec![((0, 9, 1), (0, 13, 1))];
    assert_eq!(runtime_for_each_by_index_nd_chunks(1, 0), whole);
    assert_eq!(runtime_for_each_by_index_nd_chunks(4, 1000), whole);

    assert_eq!(
        runtime_for_each_by_index_nd_chunks(4, 0),
        vec![
            ((0, 3, 1), (0, 13, 1)),
            ((3, 5, 1), (0, 13, 1)),
            ((5, 7, 1), (0, 13, 1)),
            ((7, 9, 1), (0, 13, 1)),
        ]
    );
}

/// Which of the two shapes a chunk-task count is read off: the task a factory
/// queues into a graph, through its [`AlgorithmBuilder`] wrapper, or the
/// [`Runtime`] method a runtime body calls directly. Each decides for itself
/// how many workers to dispatch over, so each is counted separately.
#[derive(Clone, Copy, Debug)]
enum Entry {
    /// `make_for_each_index_task` and its two siblings.
    Factory,
    /// `Runtime::for_each_index` and its two siblings.
    RuntimeMethod,
}

/// Which of the three index-driven entry points is being counted.
#[derive(Clone, Copy, Debug)]
enum Form {
    /// `for_each_index`, over `[0, outer)` in steps of one.
    Index,
    /// `for_each_by_index`, over the same range.
    ByIndex,
    /// `for_each_by_index_nd`, over `outer` rows of [`ND_COLS`] columns.
    ByIndexNd,
}

/// Columns in the inner dimension of every `ByIndexNd` count below.
const ND_COLS: i32 = 2;

/// How many chunk tasks `entry`'s `form` dispatches for `outer` indices
/// (rows, for the N-D form) on `workers` workers under a dynamic partitioner
/// of chunk size `chunk`.
///
/// One closure-wrapper invocation per chunk task, which is what
/// [`IndexDispatch::dispatch`]'s own docs promise when they say `make_body`
/// is called once per worker, and the dynamic family is the one that always
/// builds a task per worker rather than stopping once the range is covered.
fn chunk_tasks(entry: Entry, form: Form, workers: usize, outer: i32, chunk: usize) -> usize {
    let calls = counter();
    let counted = Arc::clone(&calls);
    let part = DynamicPartitioner::with_closure_wrapper(chunk, move |body: &mut dyn FnMut()| {
        counted.fetch_add(1, Ordering::Relaxed);
        body();
    });
    let range = IndexRange::new(0_i32, outer, 1);
    let nd = IndexRanges::from_ranges([range, IndexRange::new(0_i32, ND_COLS, 1)]);

    let mut taskflow = Taskflow::new();
    match (entry, form) {
        (Entry::Factory, Form::Index) => {
            taskflow.for_each_index(0_i32, outer, 1, |_: i32| {}, part);
        }
        (Entry::Factory, Form::ByIndex) => {
            taskflow.for_each_by_index(range, |_: IndexRange<i32>| {}, part);
        }
        (Entry::Factory, Form::ByIndexNd) => {
            taskflow.for_each_by_index_nd(nd, |_: IndexRanges<i32, 2>| {}, part);
        }
        (Entry::RuntimeMethod, Form::Index) => {
            taskflow.emplace_runtime(move |runtime: &mut Runtime<'_>| {
                runtime.for_each_index(0_i32, outer, 1, |_: i32| {}, part.clone());
            });
        }
        (Entry::RuntimeMethod, Form::ByIndex) => {
            taskflow.emplace_runtime(move |runtime: &mut Runtime<'_>| {
                runtime.for_each_by_index(range, |_: IndexRange<i32>| {}, part.clone());
            });
        }
        (Entry::RuntimeMethod, Form::ByIndexNd) => {
            taskflow.emplace_runtime(move |runtime: &mut Runtime<'_>| {
                runtime.for_each_by_index_nd(nd, |_: IndexRanges<i32, 2>| {}, part.clone());
            });
        }
    }

    Executor::new(workers)
        .run(&taskflow)
        .wait()
        .expect("no task panicked");

    count(&calls)
}

/// All six index-driven entry points dispatch one chunk task per worker, and
/// never more of them than there are indices to walk: upstream's own
/// `W = std::min(W, N)`, which is the clamp each of the six makes for itself
/// (#479).
#[test]
fn every_entry_point_dispatches_one_chunk_task_per_worker_up_to_the_index_count() {
    for entry in [Entry::Factory, Entry::RuntimeMethod] {
        for form in [Form::Index, Form::ByIndex, Form::ByIndexNd] {
            assert_eq!(
                chunk_tasks(entry, form, 4, 60, 1),
                4,
                "{entry:?} {form:?}: sixty indices over four workers"
            );
            assert_eq!(
                chunk_tasks(entry, form, 4, 3, 1),
                3,
                "{entry:?} {form:?}: three indices over four workers"
            );
        }
    }
}

/// And each of the six runs a single chunk body, on the worker that called
/// it, down either of the two serial short-circuits its docs promise: one
/// worker, where there is nobody to dispatch to, and a chunk size the whole
/// range fits inside (#479).
#[test]
fn every_entry_point_short_circuits_to_one_chunk_task() {
    for entry in [Entry::Factory, Entry::RuntimeMethod] {
        for form in [Form::Index, Form::ByIndex, Form::ByIndexNd] {
            assert_eq!(
                chunk_tasks(entry, form, 1, 60, 1),
                1,
                "{entry:?} {form:?}: one worker"
            );
            // The N-D form's own short-circuit is over the whole product,
            // not the row count, so its chunk size has to cover both
            // dimensions.
            let covering = match form {
                Form::Index | Form::ByIndex => 60,
                Form::ByIndexNd => 60 * usize::try_from(ND_COLS).expect("ND_COLS is positive"),
            };
            assert_eq!(
                chunk_tasks(entry, form, 4, 60, covering),
                1,
                "{entry:?} {form:?}: a chunk size the whole range fits in"
            );
        }
    }
}

/// One chunk task as [`IndexDispatch::dispatch`] handed it out: whether it
/// was to run inline on the calling worker rather than be spawned, and the
/// `(part_b, part_e)` of every chunk its body then walked.
type Handout = (bool, Vec<(usize, usize)>);

/// Every task one `dispatch` call hands out, in the order it hands them out,
/// each run where it is submitted rather than on a pool: this reads the
/// decision `dispatch` makes, which is what the two ported families' own
/// branch of it is, and runs no graph at all.
fn record_dispatch<P>(part: &P, n: usize, w_total: usize) -> Vec<Handout>
where
    P: IndexDispatch,
{
    let bounds = Arc::new(Mutex::new(Vec::new()));
    let mut handout: Vec<Handout> = Vec::new();
    {
        let recorded = Arc::clone(&bounds);
        part.dispatch(
            n,
            w_total,
            move || {
                let recorded = Arc::clone(&recorded);
                move |part_b: usize, part_e: usize| {
                    recorded.lock().expect("uncontended").push((part_b, part_e));
                }
            },
            &mut |task| {
                let inline = matches!(&task, ChunkTask::Inline(_));
                match task {
                    ChunkTask::Inline(task) => task(),
                    ChunkTask::Spawned(task) => task(),
                    ChunkTask::SpawnedRuntime(_) => {
                        panic!("the four ported families never ask for a runtime-bodied chunk")
                    }
                }
                let chunks: Vec<(usize, usize)> =
                    bounds.lock().expect("uncontended").drain(..).collect();
                handout.push((inline, chunks));
            },
        );
    }
    handout
}

/// [`IndexDispatch::dispatch`] stops spawning at the task that exhausts the
/// range and asks for that one to run inline on the calling worker, which is
/// upstream's own
/// `(++w == W || (curr_b += chunk_size) >= N) ? task() : rt.silent_async(task)`:
/// a static partitioner's tasks carry the contiguous blocks of its own split,
/// a dynamic one's all race the shared cursor, and either way it is the last
/// task handed out that is the inline one. Nothing in the suite read either
/// decision before #479, which is why four mutants of these two lines
/// survived it (#479).
#[test]
fn dispatch_runs_the_last_chunk_task_inline_and_spawns_the_rest() {
    // Chunk size five over ten indices: the second task already covers the
    // range, so it is the inline one and no third task is built, four
    // workers or not.
    let part = StaticPartitioner::<DefaultClosureWrapper>::new(5);
    assert_eq!(
        record_dispatch(&part, 10, 4),
        vec![(false, vec![(0, 5)]), (true, vec![(5, 10)])]
    );

    // Chunk size zero, which is "one contiguous block per worker": four
    // tasks, of which the fourth is the inline one.
    let part = StaticPartitioner::<DefaultClosureWrapper>::new(0);
    assert_eq!(
        record_dispatch(&part, 10, 4),
        vec![
            (false, vec![(0, 3)]),
            (false, vec![(3, 6)]),
            (false, vec![(6, 8)]),
            (true, vec![(8, 10)]),
        ]
    );

    // A dynamic partitioner builds one task per worker whatever the cursor
    // does, and the fourth is again the inline one. Run one at a time the
    // way this helper runs them, the first task drains the cursor and the
    // other three draw nothing -- which is a task that exists and walks no
    // chunk, and the reason this helper reports the two separately.
    let part = DynamicPartitioner::<DefaultClosureWrapper>::new(4);
    assert_eq!(
        record_dispatch(&part, 8, 4),
        vec![
            (false, vec![(0, 4), (4, 8)]),
            (false, Vec::new()),
            (false, Vec::new()),
            (true, Vec::new()),
        ]
    );
}
