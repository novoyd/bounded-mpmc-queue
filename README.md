# Bounded MPMC Queue in Rust

A bounded multi-producer multi-consumer queue built for the Eterna Labs
take-home. I implemented two versions to make the tradeoff visible rather
than force one design to serve every workload.

`SafeQueue<T>` is a fixed ring buffer behind a single `Mutex<Inner<T>>`
with two `Condvar`s. It is the simpler design: easy to audit, easy to
reason about, and more predictable when threads outnumber cores.

`HybridQueue<T>` is a Vyukov-style bounded ring with per-slot sequence
numbers. Its blocking slow path uses an eventcount built on `Condvar`.
It targets the hot path more aggressively, trading implementation
complexity for higher throughput and lower tail latency at low to
moderate contention.

Both implement the same trait and share a core correctness suite
(single-thread FIFO, `try_*` boundaries, blocking semantics, and MPMC
stress), with additional queue-specific stress tests where their designs
differ. Which one is preferable depends on the workload.

## Headline numbers

Apple M3 Pro. Median of 5 measured iterations after 1 warmup.

| Metric | SafeQueue | HybridQueue |
|---|---:|---:|
| 1P/1C throughput, cap 1024 | 62.8 M ops/s | **199.0 M ops/s** |
| 16P/16C throughput, cap 1024 | **17.4 M ops/s** | 8.7 M ops/s |
| 1P/1C push p99 latency | 167 ns | **42 ns** |
| 16P/16C push p99 latency | 150 μs | **15.4 μs** |
| `try_push` + `try_pop` roundtrip | 147 M ops/s | **511 M ops/s** |

The hybrid queue runs 3 to 15 times faster on uncontended throughput and
tail latency. The safe queue wins under oversubscription (when thread
count exceeds physical core count), because sleeping threads free up
cores for the threads that can actually make progress. Full matrix is
in the benchmark results section.

## Verification

- 19 tests pass in the default suite, covering single-thread FIFO, `try_*`
  boundaries, blocking semantics, MPMC stress, interleaving of blocking
  and non-blocking operations, exact-once drop behavior, and
  non-power-of-two capacity handling.
- MPMC tests use exact value-set verification via sort/compare, and every
  benchmark scenario also asserts item count plus an XOR checksum as a
  strong corruption signal. Coverage spans 4P/4C (default), 8P/8C
  (stress), pseudo-randomized P/C, and the full benchmark matrix from
  1P/1C to 16P/16C plus asymmetric workloads.
- The full default test suite (19 tests; 1 ignored soak) also passes
  under Miri.

## Trait

```rust
pub trait BoundedQueue<T: Send>: Send + Sync {
    fn new(capacity: usize) -> Self where Self: Sized;
    fn push(&self, item: T);
    fn pop(&self) -> T;
    fn try_push(&self, item: T) -> Result<(), T>;
    fn try_pop(&self) -> Option<T>;
}
```

---

## Design

### `SafeQueue<T>`

State is a single `Mutex<Inner<T>>` where `Inner` holds a preallocated
`Vec<Option<T>>` ring with `head`, `tail`, and `len` fields. Two condition
variables (`not_full`, `not_empty`) park threads when the queue hits the
wrong end of its bounds. Notifications go out after the mutex has been
dropped, so a woken thread doesn't immediately re-contend with the
notifier on lock acquisition.

Invariants the queue maintains:

- `0 <= len <= capacity`
- empty iff `len == 0`
- full iff `len == capacity`
- FIFO order, preserved by `head`/`tail` advance
- every successful push inserts exactly one element, every successful pop
  removes exactly one
- nothing is lost or duplicated, verified by stress tests

Edge cases I had to decide on:

- `capacity == 0` is rejected with an `assert!`. A zero-capacity queue is
  a deadlock waiting to happen.
- mutex poisoning fails fast via `unwrap()`. If a panic happened while
  holding the queue lock, the protected state may no longer satisfy the
  invariants, and the right move is to refuse to operate on it rather
  than try to recover.

### `HybridQueue<T>`

A Vyukov-style bounded ring. Each slot is
`Slot<T> { sequence: AtomicUsize, value: UnsafeCell<MaybeUninit<T>> }`,
and the ring is sized to the next power of two that's at least the
requested capacity, so the index can be a bitmask. For non-power-of-two
capacities I added a `logical_len` atomic that acts as a length gate, so
producers don't exceed the requested capacity even though the underlying
ring is larger.

The interesting bit is the per-slot sequence counter. It encodes "which
round of producer/consumer is allowed to touch me right now":

- `sequence == position`: producer at this position may write
- `sequence == position + 1`: consumer at this position may read
- `sequence == position + ring_capacity`: next round's producer may write

Producers and consumers race on `enqueue_pos`/`dequeue_pos` using Relaxed
CAS (the position counter only coordinates ownership, not payload
visibility), and then publish or consume the payload via the slot's
sequence with Release on the producer side and Acquire on the consumer side.

The blocking slow path is an eventcount. Producers and consumers that
fail their fast-path attempt register themselves with
`producer_waiters`/`consumer_waiters`, snapshot the relevant epoch BEFORE
re-checking state, and `wait_while` on the appropriate condvar with the
snapshot epoch as the wait predicate. The "snapshot before check" ordering
is what makes the protocol race-free, which I learned the hard way (see
the bugs section below).

#### `unsafe` justification

`HybridQueue` has five `unsafe` sites. Each has a `SAFETY:` comment in the
source. Summary:

| Site | Why it's sound |
|---|---|
| `unsafe impl Send for Slot<T>` | `T: Send`, and the protocol guarantees only one thread owns the payload at a time. |
| `unsafe impl Sync for Slot<T>` | `&Slot<T>` is shared, but every access to `value` is gated by the per-slot sequence atomic and the position CAS. The protocol mathematically excludes simultaneous access. |
| `(*slot.value.get()).write(...)` | This producer observed `sequence == position` (Acquire) and won the `enqueue_pos` CAS. No other producer can target this slot for this round, and no consumer can read until the Release store on `sequence` below. |
| `(*slot.value.get()).assume_init_read()` | This consumer observed `sequence == position + 1` (Acquire) and won the `dequeue_pos` CAS. The Acquire load synchronizes with the producer's Release store, so the payload is fully initialized and visible. |
| `(*slot.value.get()).assume_init_drop()` in `Drop` | `&mut self` excludes concurrent threads. The drop walks `[dequeue_pos, enqueue_pos)` and drops only slots where `sequence == position + 1`, which is the "published but not yet dequeued" case. |

#### Memory ordering rationale

Position counters (`enqueue_pos`, `dequeue_pos`) use `Relaxed`. They only
coordinate slot ownership, not payload visibility. Two threads CAS-ing the
same position is safe regardless of ordering: only one wins, and the loser
retries with a fresh load.

The slot sequence uses `Release` on the store and `Acquire` on the load.
The Release on the producer's `sequence.store(position + 1)` happens after
the payload write in program order, and synchronizes with the consumer's
Acquire load on the same atomic, transferring the payload across threads.

The logical length gate uses `AcqRel`/`Acquire` to coordinate across
producers in the non-power-of-two case.

One thing worth being explicit about: the linearization point for push
is the Release store on the slot's sequence, not the `logical_len` CAS
and not the `enqueue_pos` CAS. The earlier steps reserve and claim
ownership, but the item isn't visible to any consumer until that
sequence store. The linearization point for pop is the symmetric
Acquire load on the slot's sequence that observes the published value.
This is what keeps the non-power-of-two length-gate path linearizable
even though the occupancy counter and the ring-slot sequence are
separate atomics: a `try_pop` that returns `None` after the producer
has bumped `logical_len` but before the producer has stored the
sequence is *correct*, because from the outside the push has not yet
taken effect.

#### Two bugs I found and fixed

**(1) Epoch snapshot ordering.** The first version of the eventcount slow
path snapshotted the wake epoch *after* re-checking the queue state. This
is racy: a notification fired between the failed `try_*` call and the
snapshot would bump the epoch into the new baseline and be silently
absorbed, leaving the waiter to sleep for an event that already happened.
I moved the snapshot before the state check, which is the canonical
eventcount ordering. The fix is verifiable in the benchmark numbers:
hybrid queue 1P/1C max push latency dropped from ~7.2 μs to ~84 ns
afterward.

**(2) Store-load race on the waiter counter, caught by Miri.** The
notifier (`signal_not_empty`/`signal_not_full`) loads the waiter count
after publishing the state change, and the waiter does the symmetric
fetch_add on the waiter count and then re-checks state. Without an SC
fence between the store and load on each side, the store-load pair can be
reordered such that both threads miss each other: the notifier sees
`waiters == 0` and skips the wake, the waiter sees the old state and
sleeps. This is the classic Dekker-style race in eventcount notification.
The fix is `fence(SeqCst)` after the waiter's `fetch_add` and before the
notifier's `load`, which is the standard pattern for this race. Miri
caught it deterministically on `hybrid_pop_blocks_until_item_arrives`.
After the fix, all the hybrid tests pass under Miri.

#### Miri verification

I ran `cargo +nightly miri test --lib` on the full default suite. Miri
is not exhaustive, but it adds useful signal by checking the unsafe
code and synchronization-heavy tests under interpretation; it also
caught the waiter-counter race during development.

---

## Design tradeoff

The point of shipping both queues is to make the tradeoff visible rather
than pretend one design always wins.

The safe queue wins under high oversubscription. At 16P/16C the thread
count exceeds the physical core count on most developer machines, so the
workload becomes oversubscribed. A spinning lock-free producer can hold
CAS ownership of a position and then get descheduled by the OS, while
other spinning threads burn CPU on doomed retries. The thread that could
make progress isn't the one running. The safe queue's "sleep when
blocked" behavior means descheduled threads free up cores, and the OS
scheduler picks the threads that can advance.

The hybrid queue wins everywhere else. At low and moderate contention,
the per-slot publication protocol is dramatically faster: no mutex
contention, no condvar wake-up cost, no false sharing on a single length
counter. At 1P/1C the queue sustains around 200 M ops/s with a flat
latency distribution (p50 through p99.9 all sit at roughly 42 ns).

The rule of thumb is simple: use the hybrid queue when worker count is
sized to available cores. In that regime it avoids mutex handoff and
condvar wake-up costs, so it delivers higher throughput and lower tail
latency.

Use the safe queue when the system may oversubscribe the machine. Once
runnable threads outnumber cores, parking blocked threads is more
valuable than minimizing uncontended per-op cost, and the safe queue
becomes more predictable.

For an Eterna-style market data pipeline with workers sized to hardware,
I would pick the hybrid queue.

---

## Testing strategy

`cargo test --release` executes 19 tests by default, with one
long-running soak test marked `#[ignore]`. The coverage:

- Single-thread FIFO for both queues.
- `try_push`/`try_pop` boundary behavior on full and empty queues.
- Blocking semantics, where I spawn a thread that calls `push` on a full
  queue (or `pop` on an empty queue), assert it's still blocked after
  50ms, unblock it, join, and assert progress.
- MPMC stress at 4 producers x 4 consumers x 2,000 items at capacity 64,
  with sort verification on the consumed values to catch any lost or
  duplicated item.
- Interleaving of blocking and non-blocking operations on both queues
  (e.g. `try_push` fills the queue, a blocking `push` parks, a `try_pop`
  unblocks it), using a shared generic helper so both queues go through
  the same scenario.
- Exact-once drop behavior for both queues: push a handful of tracked
  items with a custom `Drop` impl, pop one, push another, drop the queue,
  and verify each tracked item is destroyed exactly once. Catches Drop
  impls that miss slots or double-free.
- Non-power-of-two capacity for both queues. For the hybrid queue, this
  exercises the `logical_len` length-gate path that's distinct from the
  power-of-two fast path.
- Hybrid concurrent length-gate stress at capacities 7, 11, and 13 under
  4P/4C contention. This is the only test that exercises the
  spin-on-`difference < 0` branch in `try_push_core` under real races.
- Pseudo-randomized capacities for the safe queue (8 randomly generated
  capacities and P/C combinations).
- Heavier safe stress at capacity 17, 8P/8C, 4,000 items per producer.
- Long soak (ignored by default) at capacity 17, 8P/8C, 20,000 items per
  producer.

The benchmark harness also asserts checksum and item count on every run,
so every benchmark scenario doubles as a stress test.

## Benchmark methodology

`benches/throughput.rs` is a custom harness, no Criterion or other crates.
It measures three things:

1. **Throughput** under varying P/C and capacity combinations. Each
   scenario runs 1 warmup plus 5 measured iterations, and reports median,
   p25/p75, and relative standard deviation. Item count and XOR checksum
   are asserted to catch silent corruption.
2. **`try_push`/`try_pop` roundtrip**, a single-threaded tight loop that
   measures the per-op cost when the queue is never contended. This is
   the "raw cost of the API" number.
3. **Latency percentiles** under balanced contention. Each thread records
   the per-op nanosecond latency for 50,000 push or pop operations, and
   we report p50, p95, p99, p99.9, and max for each thread count and
   queue. The queue is pre-filled to half capacity so neither side starts
   in the degenerate full or empty state.

Run the full bench with `cargo bench --bench throughput`.

---

## Benchmark results

All numbers from a recent run on this machine (Apple M3 Pro). Median of
5 measured iterations after 1 warmup. Items per producer: 200,000.

### Throughput (Mops/s)

| Scenario | SafeQueue | HybridQueue | Faster |
|----------|-----------|-------------|--------|
| `1P/1C cap=64`     | 32.79  | 187.61 | Hybrid 5.7x |
| `1P/1C cap=256`    | 55.47  | 197.71 | Hybrid 3.6x |
| `1P/1C cap=1024`   | 62.81  | 198.99 | Hybrid 3.2x |
| `2P/2C cap=64`     | 12.09  | 186.60 | Hybrid 15x |
| `2P/2C cap=256`    | 16.20  | 188.18 | Hybrid 12x |
| `2P/2C cap=1024`   | 22.94  | 188.89 | Hybrid 8.2x |
| `4P/4C cap=64`     | 9.66   | 64.32  | Hybrid 6.7x |
| `4P/4C cap=256`    | 16.72  | 45.64  | Hybrid 2.7x |
| `4P/4C cap=1024`   | 22.31  | 49.56  | Hybrid 2.2x |
| `8P/8C cap=64`     | 6.26   | 10.15  | Hybrid 1.6x |
| `8P/8C cap=256`    | 15.27  | 9.35   | Safe 1.6x |
| `8P/8C cap=1024`   | 22.49  | 10.72  | Safe 2.1x |
| `16P/16C cap=64`   | 5.26   | 8.78   | Hybrid 1.7x |
| `16P/16C cap=256`  | 9.72   | 8.78   | Safe 1.1x |
| `16P/16C cap=1024` | 17.37  | 8.73   | Safe 2.0x |
| `8P/2C cap=256`    | 8.10   | 11.99  | Hybrid 1.5x |
| `2P/8C cap=256`    | 7.52   | 9.62   | Hybrid 1.3x |

The crossover from "hybrid wins" to "safe wins" sits around 8 threads,
where the workload starts becoming oversubscribed on this machine.

### `try_push` / `try_pop` roundtrip (Mops/s)

Single-threaded tight loop. Measures per-op cost in the uncontended fast
path.

| Capacity | SafeQueue | HybridQueue |
|----------|-----------|-------------|
| 64    | 147.41 | 511.80 |
| 256   | 146.93 | 509.28 |
| 1024  | 145.08 | 510.96 |

Hybrid measures at about 2 ns per op in this uncontended roundtrip
benchmark. That should be read as an empirical fast-path result from this
machine, not as a cycle-accurate decomposition of the operation.

### Latency (nanoseconds, capacity 1024, 50,000 samples per thread)

| Scenario | Queue | push p50 | push p99 | push p99.9 | push max | pop p50 | pop p99 | pop p99.9 | pop max |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1P/1C   | Safe   | 125 | 167    | 209    | 5,375     | 125 | 167    | 208    | 3,709     |
| 1P/1C   | Hybrid | 41  | 42     | 42     | 84        | 41  | 42     | 83     | 209       |
| 4P/4C   | Safe   | 42  | 28,916 | 56,625 | 140,334   | 83  | 29,458 | 58,417 | 125,042   |
| 4P/4C   | Hybrid | 125 | 2,042  | 29,584 | 200,208   | 125 | 2,709  | 16,416 | 766,334   |
| 16P/16C | Safe   | 42  | 150,459| 372,167| 1,803,458 | 42  | 172,417| 348,041| 2,237,542 |
| 16P/16C | Hybrid | 959 | 15,375 | 40,833 | **51,159,625** | 959 | 14,916 | 31,167 | **60,902,916** |

A caveat before reading the numbers: each sample is wrapped in two
`Instant::now()` calls, so values near the floor include timer overhead
as well as queue latency. On this machine that overhead is in the tens
of nanoseconds, which means the absolute 1P/1C floor is
measurement-heavy. The more useful signal is the shape of the
distribution and how it changes under contention.

At 1P/1C, the hybrid queue stays almost flat from p50 through p99.9,
which is what you would expect from an uncontended fast path with no
retries or wake-ups. At higher contention, the hybrid queue's p99
remains below the safe queue's p99 in every scenario in this table.

The tradeoff shows up in the worst case. At 16P/16C, the hybrid queue
develops max-latency spikes on the order of 50 ms in this run,
consistent with spinning threads being descheduled on an oversubscribed
machine. The safe queue's maxima are much lower because blocked threads
park instead of burning CPU while waiting. If your workload cares more
about bounded worst-case latency than median throughput, prefer the safe
queue.

---

## Project layout

```text
.
├── Cargo.toml
├── README.md
├── src
│   └── lib.rs        # both queues, tests, and the BoundedQueue trait
└── benches
    └── throughput.rs # throughput, try_* roundtrip, and latency benchmarks
```

## How to run

```sh
cargo test --release
cargo bench --bench throughput
```

The benchmark runs in 30 to 40 seconds depending on the machine.

To run the test suite under Miri (slow, around 20 minutes for the
hybrid-only filter and around 25-30 minutes for the full suite):

```sh
# hybrid tests only (faster, covers the unsafe code)
cargo +nightly miri test --lib tests::hybrid_

# full default suite (both queues)
cargo +nightly miri test --lib
```

## Tradeoffs and known limitations

The hybrid queue's `push` and `pop` spin briefly (bounded by `SPIN_LIMIT`
iterations of `spin_loop()`) and then park on a condvar via an eventcount
protocol. This is a deliberate trade: the short spin catches short-lived
contention without any OS round-trip, and the condvar fallback gives
honest blocking semantics when the contention outlasts the spin window.
The downside is that a spinning thread holding CAS ownership can still
be OS-preempted on an oversubscribed core, causing millisecond-scale max
latency spikes. Use the safe queue when bounded worst-case latency
matters more than median throughput.

Neither queue makes fairness or starvation guarantees beyond what
`Condvar::notify_one` provides on the host platform.

Both queues pass the default test suite under Miri. Neither is verified
by Loom (which would be a dev-dependency) or by formal model checking.
Miri is useful but not exhaustive.

The hybrid queue's length gate (the non-power-of-two capacity path) uses
an extra atomic and is measurably slower than the power-of-two fast path.
Use a power-of-two capacity if you can.
