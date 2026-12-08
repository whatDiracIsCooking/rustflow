//! Invented: upstream has no unit test for observers at all, `test_observer`
//! not existing anywhere under Taskflow v4.1.0's `unittests/`. These cases are
//! this port's own, over the worker matrix #167 asks for.
//!
//! [`mixed_graph`] builds one task of each kind the acceptance names --
//! static, condition, subflow, runtime -- wired so that the condition always
//! takes the same branch and the subflow and runtime bodies spawn nothing,
//! so neither preempts its own node: every node the executor actually
//! dispatches is entered through the scheduler's dispatch exactly once. A
//! [`rustflow::Executor::spawn`]ed or
//! [`rustflow::Executor::silent_async`]ed body is the fifth kind, `async`,
//! run outside any graph.
//!
//! The cases under "The figures the two observers report" are a second
//! reading of the same surface and are kept apart from the rest for it: what
//! an observer produces is a *reported figure*, so they assert the content of
//! what it emitted -- a worker id, a span, an average, a percentage, a packed
//! type byte, a wall-clock origin -- rather than a bound on it. The cases
//! above them check the shape of a dump and the counts in it, which a figure
//! that came out wrong can still satisfy.

use std::collections::{HashMap, HashSet};
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant, SystemTime};

use rustflow::Executor;
use rustflow::Semaphore;
use rustflow::observer::chrome::ChromeObserver;
use rustflow::observer::tfprof::TfProfObserver;
use rustflow::observer::{Observer, TaskView, WorkerView};
use rustflow::prelude::*;

#[macro_use]
mod common;
#[path = "common/panics.rs"]
mod panics;
#[path = "common/spin.rs"]
mod spin;

use panics::assert_panicked_with;
use spin::spin_until;

/// Counts [`Observer::set_up`], [`Observer::on_entry`] and
/// [`Observer::on_exit`], and nothing about the views each call is handed:
/// that half of the surface is exercised by [`rustflow::observer`]'s own
/// unit tests.
#[derive(Default)]
struct Counting {
    set_up_workers: AtomicUsize,
    entries: AtomicUsize,
    exits: AtomicUsize,
}

impl Observer for Counting {
    fn set_up(&self, num_workers: usize) {
        self.set_up_workers.store(num_workers, Ordering::SeqCst);
    }

    fn on_entry(&self, _worker: WorkerView<'_>, _task: TaskView<'_>) {
        self.entries.fetch_add(1, Ordering::SeqCst);
    }

    fn on_exit(&self, _worker: WorkerView<'_>, _task: TaskView<'_>) {
        self.exits.fetch_add(1, Ordering::SeqCst);
    }
}

/// Builds a graph of one static, one condition, one subflow and one runtime
/// task into `taskflow`, and returns how many of its nodes the executor
/// dispatches: four of the five it adds, the condition's other branch never
/// running.
///
/// `cond` always selects `selected` over `not_selected`; `subflow` and
/// `runtime` spawn no work of their own, so neither preempts its own node --
/// each is entered through the scheduler's dispatch exactly once, which is
/// what makes "nodes dispatched" and "tasks run" the same count here. See
/// `src/executor/worker.rs`'s `observer_prologue`/`observer_epilogue` docs
/// for the node kinds that do not have that property in general.
///
/// Every dispatched task is given its own name, distinct from every other
/// one -- `tfprof_observer_dumps_a_valid_block` below resolves each
/// recorded segment's name back out of the dump's string table and checks
/// it against this set.
fn mixed_graph(taskflow: &mut Taskflow) -> usize {
    let a = taskflow.emplace(|| {});
    let selected = taskflow.emplace(|| {});
    let not_selected = taskflow.emplace(|| {});
    let cond = taskflow.emplace_condition(|| 0);
    let subflow = taskflow.emplace_subflow(|_subflow: &mut Subflow<'_>| {});
    let runtime = taskflow.emplace_runtime(|_runtime: &mut Runtime<'_>| {});

    taskflow.task(a).name("a");
    taskflow.task(selected).name("selected");
    taskflow.task(not_selected).name("not_selected");
    taskflow.task(cond).name("cond");
    taskflow.task(subflow).name("subflow");
    taskflow.task(runtime).name("runtime");

    taskflow
        .task(cond)
        .succeed([a])
        .precede([selected, not_selected]);

    // `a`, `cond`, `selected`, `subflow`, `runtime`: five dispatches.
    // `not_selected` is never scheduled.
    let _ = (subflow, runtime);
    5
}

/// The names [`mixed_graph`] gives its five dispatched tasks, in no
/// particular order.
const MIXED_GRAPH_DISPATCHED_NAMES: [&str; 5] = ["a", "selected", "cond", "subflow", "runtime"];

/// A fresh executor registers no observer, which is the state the zero-cost
/// path -- `ObserverList::is_empty`'s one relaxed load -- is for.
#[test]
fn a_fresh_executor_has_no_observers() {
    let executor = Executor::new(2);
    assert_eq!(executor.num_observers(), 0);
}

/// `set_up` sees the executor's own worker count, and a registered observer's
/// `on_entry`/`on_exit` counts both equal the number of static, condition,
/// subflow, runtime and async tasks run -- #167's acceptance, read literally.
fn observer_sees_every_task_kind(workers: usize) {
    let executor = Executor::new(workers);
    let observer = executor.make_observer(Counting::default());
    assert_eq!(observer.set_up_workers.load(Ordering::SeqCst), workers);
    assert_eq!(executor.num_observers(), 1);

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    // The fifth kind: a task with no graph at all.
    executor.silent_async(|| {});
    executor.wait_for_all();

    let expected = dispatched + 1;
    assert_eq!(
        observer.entries.load(Ordering::SeqCst),
        expected,
        "on_entry must fire once per task run"
    );
    assert_eq!(
        observer.exits.load(Ordering::SeqCst),
        expected,
        "on_exit must fire once per task run"
    );
}

worker_matrix! {
    observer_sees_every_task_kind {
        observer_sees_every_task_kind_1_worker(1),
        observer_sees_every_task_kind_2_workers(2),
        observer_sees_every_task_kind_3_workers(3),
        observer_sees_every_task_kind_4_workers(4),
    }
}

/// Each dispatched task's own worker agrees with itself:
/// [`WorkerView::queue_size`] reads zero exactly when
/// [`WorkerView::is_queue_empty`] reports empty. With one worker there is no
/// sibling to steal between the two reads, so the two methods describing the
/// same queue cannot disagree -- unlike across workers, which
/// `WorkerView::queue_size`'s own doc says not to expect.
///
/// The fan-out is what gives the agreement something to be about, and the
/// witness count is what keeps it that way. A worker keeps *one* ready
/// successor out of its queue and pushes the rest, and a run's sources go to
/// the shared buffers rather than to any worker's queue -- so a graph of
/// chains and sources alone, which is what [`mixed_graph`] is, hands every
/// hook an empty queue, and "zero reads as empty" is the only half of the
/// claim such a run can make.
#[test]
fn queue_size_agrees_with_is_queue_empty_on_one_worker() {
    struct Checking {
        nonempty: AtomicUsize,
    }

    impl Observer for Checking {
        fn set_up(&self, _num_workers: usize) {}

        fn on_entry(&self, worker: WorkerView<'_>, _task: TaskView<'_>) {
            assert_eq!(
                worker.queue_size() == 0,
                worker.is_queue_empty(),
                "queue_size {} and is_queue_empty {} disagree on worker {}",
                worker.queue_size(),
                worker.is_queue_empty(),
                worker.id()
            );
            if !worker.is_queue_empty() {
                self.nonempty.fetch_add(1, Ordering::SeqCst);
            }
        }

        fn on_exit(&self, _worker: WorkerView<'_>, _task: TaskView<'_>) {}
    }

    let executor = Executor::new(1);
    let observer = executor.make_observer(Checking {
        nonempty: AtomicUsize::new(0),
    });

    let mut taskflow = Taskflow::new();
    mixed_graph(&mut taskflow);
    let head = taskflow.emplace(|| {});
    let fan: Vec<Task> = (0..4).map(|_| taskflow.emplace(|| {})).collect();
    taskflow.task(head).precede(fan);

    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    assert!(
        observer.nonempty.load(Ordering::SeqCst) > 0,
        "no hook was handed a non-empty queue, so the agreement above was \
         asserted of nothing but zero"
    );
}

/// Every [`TaskView`] query, read for tasks whose shape the graph pins:
/// `join` has two predecessors, one of them the conditioner, so its strong
/// and weak counts split one and one; `head` has two successors and no
/// predecessor; and a view's `hash_value` is one task's identity, the same
/// in the two hooks of one dispatch and consistent with the names apart.
///
/// Invented, as every case in this file is. [`Counting`] above is deliberate
/// about saying nothing of the views it is handed; this is the case that
/// does, which is what makes `TaskView`'s accessors reachable from outside
/// the crate rather than only from `src/observer`'s own unit tests.
#[test]
fn a_task_view_answers_for_the_task_its_hook_was_handed() {
    /// What one `on_entry` read out of its view.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct Seen {
        task_type: TaskType,
        successors: usize,
        predecessors: usize,
        strong: usize,
        weak: usize,
        hash: u64,
    }

    #[derive(Default)]
    struct Recording {
        entered: Mutex<HashMap<String, Seen>>,
        exited: Mutex<HashMap<String, u64>>,
    }

    impl Observer for Recording {
        fn set_up(&self, _num_workers: usize) {}

        fn on_entry(&self, _worker: WorkerView<'_>, task: TaskView<'_>) {
            self.entered.lock().expect("uncontended").insert(
                task.name().to_string(),
                Seen {
                    task_type: task.task_type(),
                    successors: task.num_successors(),
                    predecessors: task.num_predecessors(),
                    strong: task.num_strong_dependencies(),
                    weak: task.num_weak_dependencies(),
                    hash: task.hash_value(),
                },
            );
        }

        fn on_exit(&self, _worker: WorkerView<'_>, task: TaskView<'_>) {
            self.exited
                .lock()
                .expect("uncontended")
                .insert(task.name().to_string(), task.hash_value());
        }
    }

    let executor = Executor::new(2);
    let observer = executor.make_observer(Recording::default());

    // head -> cond -> join, with head -> join beside it: the conditioner
    // always selects its first successor, so all three tasks run.
    let mut taskflow = Taskflow::new();
    let head = taskflow.emplace(|| {});
    let cond = taskflow.emplace_condition(|| 0);
    let join = taskflow.emplace(|| {});
    taskflow.task(head).name("head").precede([cond, join]);
    taskflow.task(cond).name("cond").precede([join]);
    taskflow.task(join).name("join");

    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    let entered = observer.entered.lock().expect("uncontended").clone();
    let head_seen = entered["head"];
    assert_eq!(
        (
            head_seen.task_type,
            head_seen.successors,
            head_seen.predecessors,
            head_seen.strong,
            head_seen.weak
        ),
        (TaskType::Static, 2, 0, 0, 0),
        "head precedes both of the others and follows nothing"
    );
    let cond_seen = entered["cond"];
    assert_eq!(
        (
            cond_seen.task_type,
            cond_seen.successors,
            cond_seen.predecessors,
            cond_seen.strong,
            cond_seen.weak
        ),
        (TaskType::Condition, 1, 1, 1, 0),
        "a conditioner's own predecessor is a strong one"
    );
    let join_seen = entered["join"];
    assert_eq!(
        (
            join_seen.task_type,
            join_seen.successors,
            join_seen.predecessors,
            join_seen.strong,
            join_seen.weak
        ),
        (TaskType::Static, 0, 2, 1, 1),
        "join follows head strongly and the conditioner weakly"
    );

    let exited = observer.exited.lock().expect("uncontended").clone();
    for name in ["head", "cond", "join"] {
        assert_eq!(
            exited[name], entered[name].hash,
            "{name}: the two hooks of one dispatch are handed one task"
        );
    }
    let identities: HashSet<u64> = ["head", "cond", "join"]
        .into_iter()
        .map(|name| entered[name].hash)
        .collect();
    assert_eq!(
        identities.len(),
        3,
        "three live nodes, three identities: a view hashes the node it borrows"
    );
}

/// A worker's `queue_size()` never exceeds the number of tasks this run
/// could possibly have put in it, no matter how many workers are racing to
/// steal from and push into that queue: a bound every reading must satisfy,
/// rather than a specific count that scheduling luck could make or break.
#[test]
fn queue_size_never_exceeds_the_tasks_in_the_run() {
    struct Bounding {
        max_queue_size: AtomicUsize,
        dispatched: AtomicUsize,
    }

    impl Observer for Bounding {
        fn set_up(&self, _num_workers: usize) {}

        fn on_entry(&self, worker: WorkerView<'_>, _task: TaskView<'_>) {
            self.dispatched.fetch_add(1, Ordering::SeqCst);
            self.max_queue_size
                .fetch_max(worker.queue_size(), Ordering::SeqCst);
        }

        fn on_exit(&self, _worker: WorkerView<'_>, _task: TaskView<'_>) {}
    }

    let executor = Executor::new(4);
    let observer = executor.make_observer(Bounding {
        max_queue_size: AtomicUsize::new(0),
        dispatched: AtomicUsize::new(0),
    });

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    assert_eq!(observer.dispatched.load(Ordering::SeqCst), dispatched);
    assert!(
        observer.max_queue_size.load(Ordering::SeqCst) <= dispatched,
        "a worker's queue can never hold more than the tasks this run dispatched"
    );
}

/// Two observers registered at once both see every task, each counting on
/// its own: neither's registration nor its counts can be the other's.
#[test]
fn two_observers_both_see_every_task() {
    let executor = Executor::new(4);
    let first = executor.make_observer(Counting::default());
    let second = executor.make_observer(Counting::default());
    assert_eq!(executor.num_observers(), 2);

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    for observer in [&first, &second] {
        assert_eq!(observer.entries.load(Ordering::SeqCst), dispatched);
        assert_eq!(observer.exits.load(Ordering::SeqCst), dispatched);
    }
}

/// `remove_observer` stops the counts: a run after removal must not move
/// them, and `num_observers` must report the removal.
#[test]
fn remove_observer_stops_the_counts() {
    let executor = Executor::new(2);
    let observer = executor.make_observer(Counting::default());

    let mut before = Taskflow::new();
    before.emplace(|| {});
    executor
        .run(&before)
        .wait()
        .expect("no task of the graph panicked");

    let after_first_run = observer.entries.load(Ordering::SeqCst);
    assert_eq!(after_first_run, 1);

    executor.remove_observer(&observer);
    assert_eq!(executor.num_observers(), 0);

    let mut after = Taskflow::new();
    after.emplace(|| {});
    executor
        .run(&after)
        .wait()
        .expect("no task of the graph panicked");

    assert_eq!(
        observer.entries.load(Ordering::SeqCst),
        after_first_run,
        "a removed observer must not be notified of a later run"
    );
    assert_eq!(observer.exits.load(Ordering::SeqCst), after_first_run);
}

/// Removing an observer that was never registered on this executor -- here,
/// one already removed -- is a no-op rather than a panic.
#[test]
fn removing_an_already_removed_observer_is_a_no_op() {
    let executor = Executor::new(1);
    let observer = executor.make_observer(Counting::default());

    executor.remove_observer(&observer);
    executor.remove_observer(&observer);

    assert_eq!(executor.num_observers(), 0);
}

/// `make_observer` hands back a share the caller can keep using after it is
/// registered: dropping the `Arc<Executor>`'s own clone of it does not stop
/// the caller's.
#[test]
fn make_observer_returns_a_usable_share() {
    let executor = Executor::new(2);
    let observer: Arc<Counting> = executor.make_observer(Counting::default());

    let mut taskflow = Taskflow::new();
    taskflow.emplace(|| {});
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    assert_eq!(observer.entries.load(Ordering::SeqCst), 1);
    assert_eq!(observer.exits.load(Ordering::SeqCst), 1);
}

/// Splits a Chrome trace-event dump into its individual flat objects, by
/// brace depth alone: a hand-rolled reader for exactly the shape
/// [`ChromeObserver::dump`] produces (one flat object per event, no
/// nesting, and no task name here that embeds a literal `{` or `}`) rather
/// than a `serde_json` dev-dependency -- #172's acceptance asks for this
/// check, not a general-purpose JSON parser.
fn parse_trace_events(trace: &str) -> Vec<&str> {
    let trace = trace.trim();
    assert!(
        trace.starts_with('[') && trace.ends_with(']'),
        "a dump must be a JSON array: {trace:?}"
    );
    let inner = &trace[1..trace.len() - 1];

    let mut events = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (i, ch) in inner.char_indices() {
        match ch {
            '{' => {
                if depth == 0 {
                    start = i;
                }
                depth += 1;
            }
            '}' => {
                depth = depth.checked_sub(1).expect("a '}' always follows a '{'");
                if depth == 0 {
                    events.push(&inner[start..=i]);
                }
            }
            _ => {}
        }
    }
    events
}

/// Reads the raw text after `"key":` in one flat JSON object up to the next
/// top-level `,` or `}`, with surrounding quotes stripped if there were
/// any. Good enough for the plain decimal and plain-ASCII-name fields
/// [`ChromeObserver::dump`] writes; see [`parse_trace_events`] for why this
/// is hand-rolled rather than a real parser.
fn trace_field<'a>(event: &'a str, key: &str) -> &'a str {
    let needle = format!("\"{key}\":");
    let after = event
        .find(&needle)
        .unwrap_or_else(|| panic!("event has no {key:?} field: {event:?}"))
        + needle.len();
    let rest = &event[after..];
    let end = rest.find([',', '}']).unwrap_or(rest.len());
    rest[..end].trim_matches('"')
}

/// [`ChromeObserver`] records one segment per dispatch and dumps them as a
/// Chrome trace-event JSON array: `num_tasks` matches the dispatch count,
/// the dump parses back into exactly that many flat objects, and each
/// object's `dur` is non-negative and `tid` names one of this executor's
/// workers -- #172's acceptance, read literally.
#[test]
fn chrome_observer_dumps_a_valid_trace() {
    let num_workers = 3;
    let executor = Executor::new(num_workers);
    let observer = executor.make_observer(ChromeObserver::new());

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    assert_eq!(observer.num_tasks(), dispatched);

    let trace = observer.dump_to_string();
    let events = parse_trace_events(&trace);
    assert_eq!(
        events.len(),
        dispatched,
        "the dump must hold exactly one event per dispatched task"
    );

    for event in events {
        let dur: i128 = trace_field(event, "dur")
            .parse()
            .unwrap_or_else(|e| panic!("dur is not a decimal integer in {event:?}: {e}"));
        assert!(
            dur >= 0,
            "a segment's duration must never be negative: {event:?}"
        );

        let tid: usize = trace_field(event, "tid")
            .parse()
            .unwrap_or_else(|e| panic!("tid is not a decimal integer in {event:?}: {e}"));
        assert!(
            tid < num_workers,
            "tid {tid} names no worker of this {num_workers}-worker executor"
        );
    }
}

/// A hand-rolled little-endian reader over [`TfProfObserver::dump`]'s binary
/// block -- #193's acceptance asks for exactly this, rather than a
/// `serde_json` dev-dependency, since the format isn't JSON to begin with.
struct TfpReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> TfpReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn u32(&mut self) -> u32 {
        let value = u32::from_le_bytes(self.bytes[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        value
    }

    fn u64(&mut self) -> u64 {
        let value = u64::from_le_bytes(self.bytes[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        value
    }

    fn u8(&mut self) -> u8 {
        let value = self.bytes[self.pos];
        self.pos += 1;
        value
    }

    fn varint(&mut self) -> u64 {
        let mut value = 0u64;
        let mut shift = 0u32;
        loop {
            let byte = self.u8();
            value |= u64::from(byte & 0x7F) << shift;
            if byte & 0x80 == 0 {
                return value;
            }
            shift += 7;
        }
    }

    fn bytes(&mut self, len: usize) -> &'a [u8] {
        let slice = &self.bytes[self.pos..self.pos + len];
        self.pos += len;
        slice
    }
}

/// One decoded segment out of [`TfProfObserver::dump`]'s binary block: the
/// fields a reader needs to check the acceptance's claims, resolved out of
/// the varints, the fixed-width fields and the string table.
struct DecodedSegment {
    worker: u32,
    level: u32,
    name: String,
    /// The upper 3 bits of the type/name-length byte: the code the format
    /// packs the task's kind into.
    type_code: u8,
}

/// A decoded [`TfProfObserver::dump`] block: the two values its header
/// carries beside the two lengths, and the segments that follow.
struct DecodedBlock {
    uid: u64,
    origin_us: u64,
    segments: Vec<DecodedSegment>,
}

/// Parses `bytes` -- a full [`TfProfObserver::dump`] block -- into its
/// decoded segments, after checking the structural invariants the format's
/// own layout promises: the header's `str_table_len` is exactly the number
/// of bytes the string table occupies, every `(worker, level)` block's
/// `num_segs` accounts for exactly that many segments, and nothing is left
/// over at the end of the buffer.
fn parse_tfp_block(bytes: &[u8]) -> DecodedBlock {
    let mut reader = TfpReader::new(bytes);
    let uid = reader.u64();
    let origin_us = reader.u64();
    let str_table_len = reader.u32();
    let num_wl = reader.u32();

    let string_table = reader
        .bytes(usize::try_from(str_table_len).unwrap())
        .to_vec();

    let mut segments = Vec::new();
    for _ in 0..num_wl {
        let worker = reader.u32();
        let level = reader.u32();
        let num_segs = reader.u32();

        let mut previous_beg_us = 0u64;
        for _ in 0..num_segs {
            let delta_beg = reader.varint();
            let _duration = reader.varint();
            let name_off = reader.u32();
            let packed = reader.u8();

            let beg_us = previous_beg_us + delta_beg;
            previous_beg_us = beg_us;

            let name_len = usize::from(packed & 0x1F);
            let name = if name_len == 0 {
                String::new()
            } else {
                let start = usize::try_from(name_off).unwrap();
                String::from_utf8(string_table[start..start + name_len].to_vec())
                    .expect("mixed_graph's task names are plain ASCII")
            };

            segments.push(DecodedSegment {
                worker,
                level,
                name,
                type_code: packed >> 5,
            });
        }
    }

    assert_eq!(
        reader.pos,
        bytes.len(),
        "a dump must have nothing left over after its last segment"
    );

    DecodedBlock {
        uid,
        origin_us,
        segments,
    }
}

/// [`TfProfObserver`] records one segment per dispatch and dumps them as
/// upstream's binary block: `num_tasks` matches the dispatch count, the
/// dump's `(worker, level)` blocks hold exactly that many segments between
/// them, every segment's worker names one of this executor's workers, and
/// resolving each segment's name out of the string table reproduces exactly
/// the set of names [`mixed_graph`] gave its dispatched tasks -- #193's
/// acceptance, read literally.
#[test]
fn tfprof_observer_dumps_a_valid_block() {
    let num_workers = 3;
    let executor = Executor::new(num_workers);
    let observer = executor.make_observer(TfProfObserver::new());

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    assert_eq!(observer.num_tasks(), dispatched);

    let mut dump = Vec::new();
    observer
        .dump(&mut dump)
        .expect("writing to a Vec never fails");

    let segments = parse_tfp_block(&dump).segments;
    assert_eq!(
        segments.len(),
        dispatched,
        "the dump must hold exactly one segment per dispatched task"
    );

    for segment in &segments {
        let worker = usize::try_from(segment.worker).unwrap();
        assert!(
            worker < num_workers,
            "worker {worker} names no worker of this {num_workers}-worker executor"
        );
    }

    let mut resolved_names: Vec<&str> = segments.iter().map(|s| s.name.as_str()).collect();
    resolved_names.sort_unstable();
    let mut expected_names = MIXED_GRAPH_DISPATCHED_NAMES;
    expected_names.sort_unstable();
    assert_eq!(
        resolved_names, expected_names,
        "every resolved name must be exactly the set mixed_graph gave its dispatched tasks"
    );

    // Every segment here is a top-level dispatch with nothing of its own
    // worker preempting above it, so every one lands at level 0.
    assert!(
        segments.iter().all(|segment| segment.level == 0),
        "no task in mixed_graph preempts its own node"
    );
}

/// [`TfProfObserver::summary`] reports the right task count per type for a
/// graph with a known mix of static, condition and subflow tasks, and its
/// per-worker counts sum to the total -- #193's acceptance, read literally.
#[test]
fn tfprof_observer_summary_reports_counts_by_type_and_worker() {
    let num_workers = 3;
    let executor = Executor::new(num_workers);
    let observer = executor.make_observer(TfProfObserver::new());

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    let report = observer.summary_to_string();

    // mixed_graph dispatches two static tasks (`a`, `selected`), one
    // condition, one subflow and one runtime task.
    let mut expected_type_counts = HashMap::new();
    expected_type_counts.insert("static", 2u64);
    expected_type_counts.insert("condition", 1u64);
    expected_type_counts.insert("subflow", 1u64);
    expected_type_counts.insert("runtime", 1u64);

    let rows = type_rows(&report);
    for (type_name, expected_count) in &expected_type_counts {
        let row = rows
            .get(*type_name)
            .unwrap_or_else(|| panic!("summary has no row for task type {type_name:?}:\n{report}"));
        assert_eq!(
            row.count, *expected_count,
            "task type {type_name:?} has the wrong count in:\n{report}"
        );
    }

    let total_by_type: u64 = expected_type_counts.values().sum();
    assert_eq!(total_by_type, u64::try_from(dispatched).unwrap());

    let workers = worker_rows(&report);
    assert!(!workers.is_empty(), "summary has no worker rows:\n{report}");
    let total_by_worker: u64 = workers.iter().map(|worker| worker.tasks).sum();
    assert_eq!(
        total_by_worker,
        u64::try_from(dispatched).unwrap(),
        "per-worker counts must sum to the total dispatched:\n{report}"
    );
}

// ----------------------------------------------------------------------------
// Reading `TfProfObserver::summary`'s own figures back out of the report
// ----------------------------------------------------------------------------

/// The overview line's four figures: `Wall`, `Workers`, `Tasks` and
/// `Avg Utilization`, which is everything the first line of a summary
/// carries beside the observer's id.
struct Overview {
    wall_us: u64,
    workers: usize,
    tasks: u64,
    avg_util_pct: u64,
}

/// One `[Aggregate Task Statistics]` row: the five figures
/// [`TfProfObserver::summary`] writes for a task type that ran at all.
struct TypeRow {
    count: u64,
    total_us: u64,
    avg_us: u64,
    min_us: u64,
    max_us: u64,
}

/// One `[Worker Utilization]` data row -- the `Total` line excluded, which
/// [`total_row`] reads instead.
struct WorkerRow {
    id: usize,
    tasks: u64,
    busy_us: u64,
    idle_us: u64,
    avg_us: u64,
    min_us: u64,
    max_us: u64,
    util_pct: u64,
}

/// The `Total` line of `[Worker Utilization]`: four figures rather than
/// eight, its `Avg`, `Min` and `Max` columns being blank and so collapsing
/// under `split_whitespace`.
struct TotalRow {
    tasks: u64,
    busy_us: u64,
    idle_us: u64,
    util_pct: u64,
}

/// Reads the overview line, whose fields are `|`-separated `key: value`
/// pairs. Hand-rolled for the same reason [`parse_trace_events`] is: the
/// shape is this module's own and fixed.
fn overview(report: &str) -> Overview {
    let line = report
        .lines()
        .find(|line| line.contains("Avg Utilization:"))
        .unwrap_or_else(|| panic!("no overview line in:\n{report}"));
    let value = |key: &str| -> u64 {
        let field = line
            .split('|')
            .find(|field| field.trim_start().starts_with(key))
            .unwrap_or_else(|| panic!("no {key:?} field in {line:?}"));
        field
            .split(':')
            .nth(1)
            .unwrap_or_else(|| panic!("{key:?} carries no value in {line:?}"))
            .trim()
            .trim_end_matches('%')
            .trim_end_matches(" us")
            .parse()
            .unwrap_or_else(|e| panic!("{key:?} is not a decimal integer in {line:?}: {e}"))
    };
    Overview {
        wall_us: value("Wall"),
        workers: usize::try_from(value("Workers")).expect("a worker count fits a usize"),
        tasks: value("Tasks"),
        avg_util_pct: value("Avg Utilization"),
    }
}

/// Every `[Aggregate Task Statistics]` row, by the task-type name heading
/// it. The header line has the same field count and is excluded by its own
/// first field, `Type`, naming no task type.
fn type_rows(report: &str) -> HashMap<String, TypeRow> {
    report
        .lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.len() != 6 || !TASK_TYPE_NAMES.contains(&fields[0]) {
                return None;
            }
            Some((
                fields[0].to_string(),
                TypeRow {
                    count: fields[1].parse().ok()?,
                    total_us: fields[2].parse().ok()?,
                    avg_us: fields[3].parse().ok()?,
                    min_us: fields[4].parse().ok()?,
                    max_us: fields[5].parse().ok()?,
                },
            ))
        })
        .collect()
}

/// Every `[Worker Utilization]` data row, in the order the report prints
/// them. A row is one whose eight fields start with a plain worker id, which
/// the header, the rules and the `Total` line all fail to be.
fn worker_rows(report: &str) -> Vec<WorkerRow> {
    report
        .lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            if fields.len() != 8 {
                return None;
            }
            Some(WorkerRow {
                id: fields[0].parse().ok()?,
                tasks: fields[1].parse().ok()?,
                busy_us: fields[2].parse().ok()?,
                idle_us: fields[3].parse().ok()?,
                avg_us: fields[4].parse().ok()?,
                min_us: fields[5].parse().ok()?,
                max_us: fields[6].parse().ok()?,
                util_pct: fields[7].trim_end_matches('%').parse().ok()?,
            })
        })
        .collect()
}

/// The `Total` line of `[Worker Utilization]`.
fn total_row(report: &str) -> TotalRow {
    let line = report
        .lines()
        .find(|line| line.split_whitespace().next() == Some("Total"))
        .unwrap_or_else(|| panic!("no Total line in:\n{report}"));
    let fields: Vec<&str> = line.split_whitespace().collect();
    assert_eq!(fields.len(), 6, "a Total line reads {line:?}");
    let number = |field: &str| -> u64 {
        field
            .trim_end_matches('%')
            .parse()
            .unwrap_or_else(|e| panic!("{field:?} is not a decimal integer: {e}"))
    };
    TotalRow {
        tasks: number(fields[1]),
        busy_us: number(fields[2]),
        idle_us: number(fields[3]),
        util_pct: number(fields[4]),
    }
}

/// Every task-type name [`TfProfObserver::summary`]'s
/// `[Aggregate Task Statistics]` table can head a row with, which is
/// `TaskType::as_str` over every variant a dispatched task reports.
const TASK_TYPE_NAMES: [&str; 7] = [
    "static",
    "subflow",
    "condition",
    "module",
    "async",
    "placeholder",
    "runtime",
];

/// A sink that refuses every write, for the error path of a dump.
struct Failing;

impl io::Write for Failing {
    fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
        Err(io::Error::from(io::ErrorKind::BrokenPipe))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// [`ChromeObserver::dump`] is the primitive the string form is built on:
/// the bytes it writes into a caller's own sink are exactly the document
/// `dump_to_string` hands back, and an error from that sink comes back to
/// the caller rather than being swallowed.
///
/// Upstream has one form, `dump(std::ostream&)`, and a `std::string`
/// overload that runs it over an `ostringstream` -- so what is this port's
/// own is the error: a Rust `io::Write` reports a refused write where an
/// `ostream` sets a bit upstream never looks at.
#[test]
fn chrome_dump_writes_the_document_the_string_form_returns() {
    let executor = Executor::new(2);
    let observer = executor.make_observer(ChromeObserver::new());

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");
    assert_eq!(observer.num_tasks(), dispatched);

    let mut written = Vec::new();
    observer
        .dump(&mut written)
        .expect("writing to a Vec never fails");
    assert_eq!(
        String::from_utf8(written).expect("a dump is ASCII JSON"),
        observer.dump_to_string(),
        "the writer form and the string form are one document"
    );

    let error = observer
        .dump(&mut Failing)
        .expect_err("the sink refuses every write");
    assert_eq!(
        error.kind(),
        io::ErrorKind::BrokenPipe,
        "the sink's own error, not one of this dump's making"
    );
}

/// [`TfProfObserver::clear`] discards every recorded segment and leaves the
/// observer recording; [`TfProfObserver::num_workers`] counts the workers
/// that have recorded at least one task and keeps counting them afterwards.
///
/// That last part is upstream's own quirk, which this port matches rather
/// than corrects and the method's docs name: a worker's slot of nesting
/// levels is never shrunk back to nothing, so a `clear` that leaves
/// `num_tasks` at zero leaves `num_workers` where it was. Upstream calls
/// neither method from a case of its own -- both are read by its
/// `TFProfManager` singleton, which `DESIGN.md` says is not ported.
#[test]
fn tfprof_clear_discards_every_segment_and_keeps_the_worker_count() {
    const WORKERS: usize = 3;

    assert_eq!(
        TfProfObserver::new().num_workers(),
        0,
        "nothing is counted before `set_up` has run"
    );

    let executor = Executor::new(WORKERS);
    let observer = executor.make_observer(TfProfObserver::new());

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    assert_eq!(observer.num_tasks(), dispatched);
    let recorded_workers = observer.num_workers();
    assert!(
        (1..=WORKERS).contains(&recorded_workers),
        "{recorded_workers} workers recorded a task, of {WORKERS}"
    );

    observer.clear();
    assert_eq!(observer.num_tasks(), 0, "every segment went");
    assert_eq!(
        observer.num_workers(),
        recorded_workers,
        "and every worker counted stayed counted"
    );

    let mut dump = Vec::new();
    observer
        .dump(&mut dump)
        .expect("writing to a Vec never fails");
    let segments = parse_tfp_block(&dump).segments;
    assert!(
        segments.is_empty(),
        "a dump after a clear is a well-formed block with nothing in it"
    );

    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");
    assert_eq!(
        observer.num_tasks(),
        dispatched,
        "a cleared observer is still recording"
    );
}

/// [`TfProfObserver::default`] is [`TfProfObserver::new`], which is the one
/// thing a hand-written `Default` here can get wrong: the observer's id comes
/// from the same monotonic counter rather than from a zeroed field.
///
/// Three claims. A default-constructed observer has recorded nothing. Two of
/// them carry different ids, so `Default` draws one per value instead of
/// handing back a constant. And a default's dump is byte-identical to a
/// `new`'s apart from those eight id bytes, which is the whole of "the same
/// as `new`" that is observable from outside the crate. `ChromeObserver`
/// beside it can `#[derive(Default)]` precisely because it has no id to draw.
#[test]
fn a_default_tfprof_observer_is_a_fresh_one_with_an_id_of_its_own() {
    let first = TfProfObserver::default();
    let second = TfProfObserver::default();
    let from_new = TfProfObserver::new();

    for observer in [&first, &second, &from_new] {
        assert_eq!(observer.num_tasks(), 0, "a fresh observer recorded nothing");
        assert_eq!(observer.num_workers(), 0, "and counted no worker");
    }

    let dumped = |observer: &TfProfObserver| {
        let mut bytes = Vec::new();
        observer
            .dump(&mut bytes)
            .expect("writing to a Vec never fails");
        bytes
    };
    let (first_bytes, second_bytes, new_bytes) =
        (dumped(&first), dumped(&second), dumped(&from_new));

    let first_block = parse_tfp_block(&first_bytes);
    let second_block = parse_tfp_block(&second_bytes);
    let new_block = parse_tfp_block(&new_bytes);
    assert!(
        first_block.segments.is_empty()
            && second_block.segments.is_empty()
            && new_block.segments.is_empty(),
        "a fresh observer dumps a well-formed block with nothing in it"
    );

    assert_ne!(
        first_block.uid, second_block.uid,
        "each default drew an id of its own"
    );
    assert_ne!(
        first_block.uid, new_block.uid,
        "and drew it from `new`'s own counter"
    );
    assert_eq!(
        &first_bytes[8..],
        &new_bytes[8..],
        "the id is the only thing a default and a `new` differ in"
    );
    assert_eq!(&second_bytes[8..], &new_bytes[8..]);
}

// ----------------------------------------------------------------------------
// The figures the two observers report, read back out of what they emitted
// ----------------------------------------------------------------------------

/// [`ChromeObserver::clear`] discards the trace it had recorded and leaves
/// the observer recording.
///
/// That is the half of `clear` an observer with nothing in it cannot show:
/// `clear_empties_a_set_up_observer` in this module's own unit tests clears
/// an observer that recorded nothing, and a `clear` that did nothing at all
/// satisfies it. `TfProfObserver`'s side of this is
/// [`tfprof_clear_discards_every_segment_and_keeps_the_worker_count`] below.
#[test]
fn chrome_clear_discards_the_recorded_trace() {
    let executor = Executor::new(2);
    let observer = executor.make_observer(ChromeObserver::new());

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    assert_eq!(observer.num_tasks(), dispatched);
    assert_eq!(
        parse_trace_events(&observer.dump_to_string()).len(),
        dispatched
    );

    observer.clear();
    assert_eq!(observer.num_tasks(), 0, "every segment went");
    assert_eq!(
        observer.dump_to_string(),
        "[]\n",
        "and the trace with them, down to the empty array"
    );

    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");
    assert_eq!(
        observer.num_tasks(),
        dispatched,
        "a cleared observer is still recording"
    );
}

/// How long a body here waits for its siblings to reach the rendezvous below
/// before giving up and letting the assertions after the run report what
/// went wrong.
///
/// Generous: nothing passes because of this number, and the only thing that
/// reaches it is a run that was cancelled out from under the wait -- a task
/// whose siblings are never going to start. [`spin_until`]'s own deadline
/// *fails* where this one gives up, which is the wrong shape here for the
/// reason `tests/basics.rs`'s `wait_or_give_up` gives: a failure raised from
/// inside a task body would replace the diagnostic the assertions are, and
/// it would wait two minutes to do it.
const RENDEZVOUS_GIVE_UP_AFTER: Duration = Duration::from_secs(10);

/// Counts this body in and waits for the other `workers - 1` to arrive, or
/// gives up after [`RENDEZVOUS_GIVE_UP_AFTER`]: the handshake that puts one
/// task in flight on every worker at once, and so hands every worker's own
/// hooks a dispatch to be called around.
fn hold_every_worker(started: &AtomicUsize, workers: usize) {
    started.fetch_add(1, Ordering::SeqCst);
    let deadline = Instant::now() + RENDEZVOUS_GIVE_UP_AFTER;
    spin_until("every worker to be running a task", || {
        started.load(Ordering::SeqCst) == workers || Instant::now() >= deadline
    });
}

/// Every hook is told the id of the worker it is running on: over a run with
/// one task in flight on every worker at once, the ids an observer is handed
/// are exactly `0..WORKERS`, and each of them arrives on a thread of its
/// own.
///
/// The rendezvous is what makes that exact rather than probable. There are
/// as many tasks as workers and no body returns until all of them have
/// started, so no worker can run two and none can be left out: each of the
/// `WORKERS` dispatches is on a different thread, which a
/// [`WorkerView::id`] answering a constant -- or one worker's id for
/// another's -- cannot produce. The run's own assertions say nothing about
/// an id, so this is the case that reads one.
#[test]
fn every_hook_is_told_the_id_of_the_worker_it_runs_on() {
    const WORKERS: usize = 4;

    #[derive(Default)]
    struct Recording {
        seen: Mutex<Vec<(usize, ThreadId)>>,
    }

    impl Recording {
        fn record(&self, worker: &WorkerView<'_>) {
            self.seen
                .lock()
                .expect("uncontended")
                .push((worker.id(), thread::current().id()));
        }
    }

    impl Observer for Recording {
        fn set_up(&self, _num_workers: usize) {}

        fn on_entry(&self, worker: WorkerView<'_>, _task: TaskView<'_>) {
            self.record(&worker);
        }

        fn on_exit(&self, worker: WorkerView<'_>, _task: TaskView<'_>) {
            self.record(&worker);
        }
    }

    let executor = Executor::new(WORKERS);
    let observer = executor.make_observer(Recording::default());

    let started = Arc::new(AtomicUsize::new(0));
    let mut taskflow = Taskflow::new();
    for _ in 0..WORKERS {
        let started = Arc::clone(&started);
        taskflow.emplace(move || hold_every_worker(&started, WORKERS));
    }
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    let seen = observer.seen.lock().expect("uncontended").clone();
    assert_eq!(seen.len(), 2 * WORKERS, "one entry and one exit per task");

    let ids: HashSet<usize> = seen.iter().map(|&(id, _)| id).collect();
    assert_eq!(
        ids,
        (0..WORKERS).collect::<HashSet<usize>>(),
        "every worker ran one task, so every id was reported once"
    );

    let mut thread_of_id: HashMap<usize, ThreadId> = HashMap::new();
    for &(id, on_thread) in &seen {
        let claimed = *thread_of_id.entry(id).or_insert(on_thread);
        assert_eq!(
            claimed, on_thread,
            "worker {id} was reported from two different threads"
        );
    }
    let threads: HashSet<ThreadId> = thread_of_id.values().copied().collect();
    assert_eq!(
        threads.len(),
        WORKERS,
        "two of the {WORKERS} ids were reported from one thread"
    );
}

/// [`TfProfObserver::summary`] reports the spans it measured rather than a
/// constant: over three tasks of three different lengths on a single worker,
/// every figure in both tables is read back and checked against the others
/// and against the durations the bodies actually took.
///
/// One worker is what makes the arithmetic exact. The three tasks are a
/// chain, so the one worker runs them in order with nothing overlapping: its
/// busy time is their three spans, the observation window is the span from
/// the first begin to the last end, and both tables are over the same three
/// segments.
///
/// Three rather than two, and the middle length last. `Min` and `Max` are
/// each kept by a two-branch expression -- `if count == 0 { span } else {
/// min_span.min(span) }` -- whose first branch takes the span as it stands,
/// so an implementation that reaches that branch when it should not reports
/// the *last* span it saw. Over a chain of two, the last span is the right
/// answer for one of the two columns whichever order they run in; over this
/// one it is the right answer for neither, the last task being neither the
/// shortest nor the longest.
#[test]
fn tfprof_summary_reports_the_spans_it_measured() {
    const SHORT: Duration = Duration::from_millis(2);
    const LONG: Duration = Duration::from_millis(30);
    const MIDDLE: Duration = Duration::from_millis(12);
    // Bounds well clear of all three sleeps, so no figure here depends on
    // how much longer than its argument a `sleep` actually takes.
    const FLOOR_US: u64 = 1_000;
    const SHORT_CEILING_US: u64 = 8_000;
    const LONG_FLOOR_US: u64 = 20_000;
    const TASKS: u64 = 3;

    let executor = Executor::new(1);
    let observer = executor.make_observer(TfProfObserver::new());

    let mut taskflow = Taskflow::new();
    let short = taskflow.emplace(|| thread::sleep(SHORT));
    let long = taskflow.emplace(|| thread::sleep(LONG));
    let middle = taskflow.emplace(|| thread::sleep(MIDDLE));
    taskflow.task(short).name("short").precede([long]);
    taskflow.task(long).name("long").precede([middle]);
    taskflow.task(middle).name("middle");

    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    let report = observer.summary_to_string();
    let over = overview(&report);
    assert_eq!(over.workers, 1, "in:\n{report}");
    assert_eq!(over.tasks, TASKS, "in:\n{report}");
    assert!(
        over.wall_us >= LONG_FLOOR_US,
        "the window must cover the long task's own sleep, in:\n{report}"
    );

    let statics = &type_rows(&report)["static"];
    assert_eq!(statics.count, TASKS, "in:\n{report}");
    assert!(statics.total_us >= LONG_FLOOR_US, "in:\n{report}");
    assert!(
        (FLOOR_US..=SHORT_CEILING_US).contains(&statics.min_us),
        "the shortest of the three is the minimum, in:\n{report}"
    );
    assert!(
        statics.max_us >= LONG_FLOOR_US,
        "the longest of the three is the maximum, in:\n{report}"
    );
    assert_eq!(
        statics.avg_us,
        statics.total_us / statics.count,
        "in:\n{report}"
    );
    assert!(
        statics.min_us <= statics.avg_us && statics.avg_us <= statics.max_us,
        "in:\n{report}"
    );

    let workers = worker_rows(&report);
    assert_eq!(workers.len(), 1, "one worker ran everything, in:\n{report}");
    let worker = &workers[0];
    assert_eq!((worker.id, worker.tasks), (0, TASKS), "in:\n{report}");
    assert!(worker.busy_us >= LONG_FLOOR_US, "in:\n{report}");
    assert!(
        worker.busy_us <= over.wall_us,
        "busy time cannot exceed the window it was measured in, in:\n{report}"
    );
    assert_eq!(
        worker.idle_us,
        over.wall_us - worker.busy_us,
        "in:\n{report}"
    );
    assert_eq!(
        worker.avg_us,
        worker.busy_us / worker.tasks,
        "in:\n{report}"
    );
    assert!(
        (FLOOR_US..=SHORT_CEILING_US).contains(&worker.min_us),
        "in:\n{report}"
    );
    assert!(worker.max_us >= LONG_FLOOR_US, "in:\n{report}");
    assert_eq!(
        worker.util_pct,
        worker.busy_us * 100 / over.wall_us,
        "in:\n{report}"
    );
    assert!(
        (1..=100).contains(&worker.util_pct),
        "a worker that ran every task of the window is busy for some of it \
         and not for more than all of it, in:\n{report}"
    );

    let total = total_row(&report);
    assert_eq!(
        (total.tasks, total.busy_us, total.idle_us),
        (worker.tasks, worker.busy_us, worker.idle_us),
        "the Total line of a one-worker table is that worker's own, in:\n{report}"
    );
    assert_eq!(
        over.avg_util_pct, worker.util_pct,
        "one worker's utilisation averaged over one worker, in:\n{report}"
    );
    assert_eq!(total.util_pct, over.avg_util_pct, "in:\n{report}");
}

/// The overview's `Avg Utilization` is every worker's own utilisation
/// averaged over *all* of the executor's workers, and each worker's `Util%`
/// is its busy time over the observation window: both recomputed from the
/// columns the same report prints beside them.
///
/// Four workers, one task each and no body returning before the others have
/// started, so every worker records a span of its own and the average is
/// over four non-zero terms. One term is what cannot tell a sum divided by
/// the worker count from a sum multiplied by it, which is why
/// [`tfprof_summary_reports_the_spans_it_measured`] above is not also this
/// case. The same run is what shows [`TfProfObserver::num_workers`] counts
/// the workers that recorded something rather than those that did not.
#[test]
fn the_overview_averages_every_workers_own_utilisation() {
    const WORKERS: usize = 4;
    const BUSY: Duration = Duration::from_millis(20);

    let executor = Executor::new(WORKERS);
    let observer = executor.make_observer(TfProfObserver::new());

    let started = Arc::new(AtomicUsize::new(0));
    let mut taskflow = Taskflow::new();
    for _ in 0..WORKERS {
        let started = Arc::clone(&started);
        taskflow.emplace(move || {
            hold_every_worker(&started, WORKERS);
            thread::sleep(BUSY);
        });
    }
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    assert_eq!(
        observer.num_workers(),
        WORKERS,
        "every worker recorded a task of its own"
    );

    let report = observer.summary_to_string();
    let over = overview(&report);
    assert_eq!(over.workers, WORKERS, "in:\n{report}");
    assert_eq!(
        over.tasks,
        u64::try_from(WORKERS).expect("a worker count fits a u64"),
        "in:\n{report}"
    );

    let workers = worker_rows(&report);
    assert_eq!(workers.len(), WORKERS, "in:\n{report}");
    let ids: Vec<usize> = workers.iter().map(|worker| worker.id).collect();
    assert_eq!(ids, (0..WORKERS).collect::<Vec<usize>>(), "in:\n{report}");

    let mut util_sum = 0u64;
    for worker in &workers {
        assert_eq!(worker.tasks, 1, "in:\n{report}");
        assert_eq!(
            worker.util_pct,
            worker.busy_us * 100 / over.wall_us,
            "worker {}'s own column, in:\n{report}",
            worker.id
        );
        assert!(
            (1..=100).contains(&worker.util_pct),
            "worker {} was busy for some of the window and not for more than \
             all of it, in:\n{report}",
            worker.id
        );
        util_sum += worker.util_pct;
    }

    let expected_avg = util_sum / u64::try_from(WORKERS).expect("a worker count fits a u64");
    assert_eq!(
        over.avg_util_pct, expected_avg,
        "the overview averages the four columns above, in:\n{report}"
    );
    assert_eq!(total_row(&report).util_pct, expected_avg, "in:\n{report}");
    assert_eq!(
        total_row(&report).tasks,
        workers.iter().map(|worker| worker.tasks).sum::<u64>(),
        "the Total line counts every row above it, in:\n{report}"
    );
}

/// A worker whose task preempted itself counts the overlap once: the busy
/// time of a worker that ran a nested dispatch inside an outer one is the
/// outer span, not the two spans added up.
///
/// The subflow's own `join` is what nests them -- it coruns the subgraph on
/// the worker already inside the subflow body, so the child's
/// `on_entry`/`on_exit` pair falls inside the parent's, which is what the
/// `observer::timeline` module's begin stack is for and what the dump
/// reports as a level of 1. Every other case in this file runs a graph whose
/// segments are all at level 0, where adding the spans up and merging them
/// give the same answer.
#[test]
fn a_worker_that_preempted_itself_counts_the_overlap_once() {
    const NESTED: Duration = Duration::from_millis(30);

    let executor = Executor::new(1);
    let observer = executor.make_observer(TfProfObserver::new());

    let mut taskflow = Taskflow::new();
    let outer = taskflow.emplace_subflow(|subflow: &mut Subflow<'_>| {
        subflow.emplace(|| thread::sleep(NESTED));
        subflow
            .join()
            .expect("the subgraph's one task does not panic");
    });
    taskflow.task(outer).name("outer");

    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");

    let mut dump = Vec::new();
    observer
        .dump(&mut dump)
        .expect("writing to a Vec never fails");
    let block = parse_tfp_block(&dump);
    let levels: HashSet<u32> = block.segments.iter().map(|segment| segment.level).collect();
    assert_eq!(
        levels,
        HashSet::from([0, 1]),
        "the premise: the child ran nested inside the parent on one worker"
    );

    let report = observer.summary_to_string();
    let over = overview(&report);
    let workers = worker_rows(&report);
    assert_eq!(workers.len(), 1, "one worker ran both, in:\n{report}");
    let worker = &workers[0];

    let span_total: u64 = type_rows(&report).values().map(|row| row.total_us).sum();
    assert!(
        worker.busy_us < span_total,
        "the nested span is inside the outer one, so adding the two up \
         double-counts it: busy {} against spans totalling {span_total}, \
         in:\n{report}",
        worker.busy_us
    );
    assert!(
        worker.busy_us <= over.wall_us,
        "busy time cannot exceed the window it was measured in, in:\n{report}"
    );
    assert!((1..=100).contains(&worker.util_pct), "in:\n{report}");
}

/// [`TfProfObserver::dump`]'s per-segment type byte names the kind of task
/// the segment was, and its header's origin is a wall-clock reading: the two
/// fields of the block that carry a value rather than a count, and the two
/// [`tfprof_observer_dumps_a_valid_block`] above reads past.
///
/// The type codes are the ones the module's own documented layout packs into
/// the byte's upper 3 bits, so they are spelled out here rather than read
/// from the crate: this case is a reader of that format, and a reader that
/// took the codes from the writer would agree with it however both moved.
#[test]
fn tfprof_dump_reports_each_segments_type_and_its_wall_clock_origin() {
    /// The documented 3-bit code of each kind [`mixed_graph`] dispatches.
    const EXPECTED_CODE: [(&str, u8); 5] = [
        ("a", 0),
        ("selected", 0),
        ("subflow", 1),
        ("cond", 2),
        ("runtime", 6),
    ];

    let before_us = unix_epoch_micros();
    let executor = Executor::new(3);
    let observer = executor.make_observer(TfProfObserver::new());

    let mut taskflow = Taskflow::new();
    let dispatched = mixed_graph(&mut taskflow);
    executor
        .run(&taskflow)
        .wait()
        .expect("no task of the graph panicked");
    let after_us = unix_epoch_micros();

    let mut dump = Vec::new();
    observer
        .dump(&mut dump)
        .expect("writing to a Vec never fails");
    let block = parse_tfp_block(&dump);
    assert_eq!(block.segments.len(), dispatched);

    assert!(
        (before_us..=after_us).contains(&block.origin_us),
        "the origin must be the wall-clock reading `set_up` took, which is \
         inside the {}us this case spans: {}",
        after_us - before_us,
        block.origin_us
    );

    let codes: HashMap<&str, u8> = EXPECTED_CODE.into_iter().collect();
    for segment in &block.segments {
        let expected = codes
            .get(segment.name.as_str())
            .unwrap_or_else(|| panic!("mixed_graph named no task {:?}", segment.name));
        assert_eq!(
            segment.type_code, *expected,
            "the type byte of {:?} names a kind it was not",
            segment.name
        );
    }
}

/// Now in microseconds since the Unix epoch, the reading
/// [`TfProfObserver::dump`]'s header carries as its origin. Hand-rolled
/// rather than read from the crate for the reason
/// [`tfprof_dump_reports_each_segments_type_and_its_wall_clock_origin`]
/// gives about the type codes.
fn unix_epoch_micros() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("a clock set after 1970")
            .as_micros(),
    )
    .expect("a reading of this century fits a u64")
}

// ----------------------------------------------------------------------------
// The panic-path cells: a hook that fails
// ----------------------------------------------------------------------------

/// An observer whose hooks panic with `"x"`, one hook per instance.
///
/// One type over a [`Hook`] rather than three types, because what each case
/// below varies is only which call unwinds.
#[derive(Debug)]
struct Panicking(Hook);

/// Which of [`Panicking`]'s three hooks is the one that panics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Hook {
    SetUp,
    OnEntry,
    OnExit,
}

impl Panicking {
    /// Panics with `"x"` if `hook` is this instance's own. A bare `panic!`
    /// of a literal rather than an `assert!`, so that the payload is the
    /// `&str` `assert_panicked_with` reads back.
    fn fail_if(&self, hook: Hook) {
        if self.0 == hook {
            panic!("x");
        }
    }
}

impl Observer for Panicking {
    fn set_up(&self, _num_workers: usize) {
        self.fail_if(Hook::SetUp);
    }

    fn on_entry(&self, _worker: WorkerView<'_>, _task: TaskView<'_>) {
        self.fail_if(Hook::OnEntry);
    }

    fn on_exit(&self, _worker: WorkerView<'_>, _task: TaskView<'_>) {
        self.fail_if(Hook::OnExit);
    }
}

/// Runs a one-task taskflow on `executor` and asserts it ran, which is this
/// section's third claim: the executor is still usable.
///
/// The two hook cases below withdraw the failing observer first, and that is
/// the claim being made rather than a weakening of it. A hook that panics
/// panics on every dispatch it is called on, so a run made while it is still
/// registered fails by construction; what is in question is whether the
/// worker that called it survived to run anything at all.
fn still_runs(executor: &Executor) {
    let ran = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&ran);
    let mut taskflow = Taskflow::new();
    taskflow.emplace(move || {
        counted.fetch_add(1, Ordering::SeqCst);
    });
    executor
        .run(&taskflow)
        .wait()
        .expect("the executor is reusable after a hook failed");
    assert_eq!(ran.load(Ordering::SeqCst), 1);
}

/// A panicking `set_up` is reported to whoever registered the observer, and
/// the observer is not registered: `make_observer` calls `set_up` on the
/// calling thread, before it inserts anything, so the payload comes back out
/// of that call rather than out of a run.
///
/// The one hook of the three whose failure is not a scheduling question at
/// all, and the reason this case asserts a payload where the rest of the
/// suite's panic cases assert a [`rustflow::RunError`]: no run exists yet.
#[test]
fn a_panicking_set_up_hook_is_reported_to_the_registering_caller() {
    let executor = Executor::new(2);

    let payload = panic::catch_unwind(AssertUnwindSafe(|| {
        executor.make_observer(Panicking(Hook::SetUp))
    }))
    .expect_err("`set_up` panicked, so `make_observer` never returned");

    assert_eq!(
        payload.downcast_ref::<&str>(),
        Some(&"x"),
        "the payload keeps its identity"
    );
    assert_eq!(
        executor.num_observers(),
        0,
        "an observer whose `set_up` failed is not registered"
    );
    still_runs(&executor);
}

/// A panicking `on_entry` fails the run it was called from, lets the body it
/// brackets run anyway, and leaves the executor usable.
///
/// The bar #304 set, which took the first of its two answers: the hook is
/// called under a `catch_unwind` and its payload goes to the run, where
/// before it unwound out of the worker's scheduling loop, dropped the job in
/// flight without finishing it and hung the `wait` below for ever. What the
/// case pins is all four halves of that answer -- the error, the payload
/// being the *hook's* rather than the task's, the dispatch the hook brackets
/// not being withdrawn by its failure, and the executor still being usable
/// afterwards. The third is the one an empty body said nothing about.
#[test]
fn a_panicking_on_entry_hook_fails_the_run_and_leaves_the_executor_usable() {
    let executor = Executor::new(2);
    let observer = executor.make_observer(Panicking(Hook::OnEntry));

    let ran = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&ran);
    let mut taskflow = Taskflow::new();
    taskflow.emplace(move || {
        counted.fetch_add(1, Ordering::SeqCst);
    });
    let error = executor
        .run(&taskflow)
        .wait()
        .expect_err("`on_entry` panicked, so the run failed");

    // The payload is the hook's own and not a task's: the one task of the
    // graph above counts and cannot panic.
    assert_panicked_with(error, "x");
    assert_eq!(
        ran.load(Ordering::SeqCst),
        1,
        "a failing entry hook still let the body it brackets run"
    );

    executor.remove_observer(&observer);
    still_runs(&executor);
}

/// The same for `on_exit`, which is the hook after the dispatch rather than
/// the one before it: #304's fix covers both, where before the unwind from
/// here skipped the node's own tear-down, so neither the semaphores it held
/// nor its successors were released.
///
/// The count the one task takes and gives back is that half of it, and it is
/// the half an empty graph cannot make: `Node::release_all` runs *after* this
/// hook, so a payload escaping here would leave the count taken, which is
/// what `tests/exceptions.rs`'s `semaphore1` shows a run that loses its
/// releasing task doing.
#[test]
fn a_panicking_on_exit_hook_fails_the_run_and_leaves_the_executor_usable() {
    let executor = Executor::new(2);
    let observer = executor.make_observer(Panicking(Hook::OnExit));

    let semaphore = Arc::new(Semaphore::new(1));
    let mut taskflow = Taskflow::new();
    let task = taskflow.emplace(|| {});
    taskflow.task(task).acquire(&semaphore).release(&semaphore);

    let error = executor
        .run(&taskflow)
        .wait()
        .expect_err("`on_exit` panicked, so the run failed");

    // The payload is the hook's own and not a task's: the one task of the
    // graph above is an empty body that cannot panic.
    assert_panicked_with(error, "x");
    assert_eq!(
        semaphore.value(),
        1,
        "a failing exit hook still left the node its own tear-down"
    );

    executor.remove_observer(&observer);
    still_runs(&executor);
}
