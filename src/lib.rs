use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::mem::MaybeUninit;
use std::sync::atomic::{fence, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};

pub trait BoundedQueue<T: Send>: Send + Sync {
    fn new(capacity: usize) -> Self
    where
        Self: Sized;

    /// Push an item into the queue. Blocks if the queue is full.
    fn push(&self, item: T);

    /// Pop an item from the queue. Blocks if the queue is empty.
    fn pop(&self) -> T;

    /// Try to push without blocking. Returns Err(item) if full.
    fn try_push(&self, item: T) -> Result<(), T>;

    /// Try to pop without blocking. Returns None if empty.
    fn try_pop(&self) -> Option<T>;
}

struct Inner<T> {
    buffer: Vec<Option<T>>,
    head: usize,
    tail: usize,
    len: usize,
    capacity: usize,
    wrap_mask: Option<usize>,
}

impl<T> Inner<T> {
    fn new(capacity: usize) -> Self {
        Self {
            buffer: (0..capacity).map(|_| None).collect(),
            head: 0,
            tail: 0,
            len: 0,
            capacity,
            wrap_mask: capacity.is_power_of_two().then_some(capacity - 1),
        }
    }

    #[inline(always)]
    fn advance(&self, index: usize) -> usize {
        match self.wrap_mask {
            Some(mask) => (index + 1) & mask,
            None => (index + 1) % self.capacity,
        }
    }

    fn is_full(&self) -> bool {
        self.len == self.capacity
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn push(&mut self, item: T) {
        self.buffer[self.tail] = Some(item);
        self.tail = self.advance(self.tail);
        self.len += 1;
    }

    fn pop(&mut self) -> T {
        let item = self.buffer[self.head]
            .take()
            .expect("queue slot should contain an item");
        self.head = self.advance(self.head);
        self.len -= 1;
        item
    }
}

pub struct SafeQueue<T: Send> {
    inner: Mutex<Inner<T>>,
    not_full: Condvar,
    not_empty: Condvar,
}

impl<T: Send> BoundedQueue<T> for SafeQueue<T> {
    fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be greater than zero");

        Self {
            inner: Mutex::new(Inner::new(capacity)),
            not_full: Condvar::new(),
            not_empty: Condvar::new(),
        }
    }

    fn push(&self, item: T) {
        let mut guard = self.inner.lock().unwrap();

        while guard.is_full() {
            guard = self.not_full.wait(guard).unwrap();
        }

        guard.push(item);
        drop(guard);
        self.not_empty.notify_one();
    }

    fn pop(&self) -> T {
        let mut guard = self.inner.lock().unwrap();

        while guard.is_empty() {
            guard = self.not_empty.wait(guard).unwrap();
        }

        let item = guard.pop();
        drop(guard);
        self.not_full.notify_one();
        item
    }

    fn try_push(&self, item: T) -> Result<(), T> {
        let mut guard = self.inner.lock().unwrap();

        if guard.is_full() {
            return Err(item);
        }

        guard.push(item);
        drop(guard);
        self.not_empty.notify_one();
        Ok(())
    }

    fn try_pop(&self) -> Option<T> {
        let mut guard = self.inner.lock().unwrap();

        let item = if guard.is_empty() {
            None
        } else {
            Some(guard.pop())
        };
        drop(guard);

        if item.is_some() {
            self.not_full.notify_one();
        }

        item
    }
}

struct Slot<T> {
    sequence: AtomicUsize,
    value: UnsafeCell<MaybeUninit<T>>,
}

impl<T> Slot<T> {
    fn new(sequence: usize) -> Self {
        Self {
            sequence: AtomicUsize::new(sequence),
            value: UnsafeCell::new(MaybeUninit::uninit()),
        }
    }
}

// SAFETY: A `Slot<T>` only becomes movable across threads when `T: Send`.
// The queue's atomic position and sequence protocol ensures that at most one
// producer or consumer has exclusive access to the payload for a given round.
unsafe impl<T: Send> Send for Slot<T> {}
// SAFETY: Shared references to a slot are safe because readers and writers only
// touch `value` after claiming the slot through atomics and observing the
// expected sequence state for that round.
unsafe impl<T: Send> Sync for Slot<T> {}

#[repr(align(64))]
struct CachePadded<T>(T);

const SPIN_LIMIT: usize = 64;

#[inline(always)]
fn spin_backoff(spins: &mut usize) {
    // Exponential backoff reduces cache-line ping-pong under contention while
    // still letting lightly contended cases stay very cheap.
    for _ in 0..*spins {
        spin_loop();
    }
    *spins = (*spins * 2).min(SPIN_LIMIT);
}

pub struct HybridQueue<T: Send> {
    buffer: Box<[Slot<T>]>,
    logical_capacity: usize,
    ring_capacity: usize,
    mask: usize,
    uses_length_gate: bool,
    logical_len: AtomicUsize,
    enqueue_pos: CachePadded<AtomicUsize>,
    dequeue_pos: CachePadded<AtomicUsize>,
    producer_waiters: AtomicUsize,
    consumer_waiters: AtomicUsize,
    not_full_epoch: AtomicUsize,
    not_empty_epoch: AtomicUsize,
    producer_wait_mutex: Mutex<()>,
    consumer_wait_mutex: Mutex<()>,
    not_full: Condvar,
    not_empty: Condvar,
}

impl<T: Send> HybridQueue<T> {
    #[inline(always)]
    fn index(&self, position: usize) -> usize {
        position & self.mask
    }

    /// Push into the Vyukov ring without condvar notification.
    #[inline]
    fn try_push_core(&self, item: T) -> Result<(), T> {
        let mut pending = Some(item);
        let mut spins = 1usize;

        if self.uses_length_gate {
            loop {
                // Acquire pairs with the Release decrement in `try_pop_core` so
                // producers see newly freed logical capacity before deciding the
                // queue is still full.
                let len = self.logical_len.load(Ordering::Acquire);
                if len == self.logical_capacity {
                    return Err(
                        pending
                            .take()
                            .expect("full queue should return the original item"),
                    );
                }

                if self
                    .logical_len
                    // AcqRel reserves one logical slot while synchronizing with
                    // other producers using the non-power-of-two length gate.
                    .compare_exchange_weak(len, len + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break;
                }
            }
        }

        loop {
            // Relaxed is enough for the position counter because it only grants
            // slot ownership. Visibility of the payload is published via the
            // per-slot sequence Acquire/Release pair below.
            let position = self.enqueue_pos.0.load(Ordering::Relaxed);
            let slot = &self.buffer[self.index(position)];
            // Acquire synchronizes with the consumer's Release store when the
            // slot is handed back to producers for this round.
            let sequence = slot.sequence.load(Ordering::Acquire);
            let difference = sequence as isize - position as isize;

            if difference == 0 {
                if self
                    .enqueue_pos
                    .0
                    .compare_exchange_weak(
                        position,
                        position + 1,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    // SAFETY: This producer observed that the slot was ready for
                    // `position` and won the CAS on `enqueue_pos`, so no other
                    // producer can write this round's payload into the slot.
                    // Consumers cannot read the payload until the Release store
                    // to `sequence` below publishes it.
                    unsafe {
                        (*slot.value.get())
                            .write(pending.take().expect("push should own an item"));
                    }
                    // Release publishes the payload write so a consumer that
                    // later observes `sequence == position + 1` via Acquire sees
                    // the fully initialized item.
                    slot.sequence.store(position + 1, Ordering::Release);
                    return Ok(());
                }
                spin_backoff(&mut spins);
            } else if difference < 0 {
                if self.uses_length_gate {
                    spin_backoff(&mut spins);
                } else {
                    return Err(
                        pending
                            .take()
                            .expect("full queue should return the original item"),
                    );
                }
            } else {
                spin_backoff(&mut spins);
            }
        }
    }

    /// Pop from the Vyukov ring without condvar notification.
    #[inline]
    fn try_pop_core(&self) -> Option<T> {
        let mut spins = 1usize;

        // Acquire pairs with the producer-side AcqRel increment so consumers
        // can observe newly published logical occupancy in the length-gated
        // non-power-of-two case.
        if self.uses_length_gate && self.logical_len.load(Ordering::Acquire) == 0 {
            return None;
        }

        loop {
            // Relaxed is enough for the position counter because the sequence
            // number, not the index itself, carries the payload visibility edge.
            let position = self.dequeue_pos.0.load(Ordering::Relaxed);
            let slot = &self.buffer[self.index(position)];
            // Acquire synchronizes with the producer's Release store that
            // published the payload for this dequeue round.
            let sequence = slot.sequence.load(Ordering::Acquire);
            let difference = sequence as isize - (position + 1) as isize;

            if difference == 0 {
                if self
                    .dequeue_pos
                    .0
                    .compare_exchange_weak(
                        position,
                        position + 1,
                        Ordering::Relaxed,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    // SAFETY: This consumer observed the published sequence for
                    // `position` and won the CAS on `dequeue_pos`, so it has
                    // exclusive ownership of the initialized payload for this
                    // round and can move it out exactly once.
                    let item = unsafe { (*slot.value.get()).assume_init_read() };
                    // Release hands the slot back to future producers after the
                    // payload has been fully consumed.
                    slot.sequence
                        .store(position + self.ring_capacity, Ordering::Release);
                    if self.uses_length_gate {
                        // Release makes the logical capacity increment visible
                        // to later producers that check the length gate via
                        // Acquire before deciding the queue is still full.
                        self.logical_len.fetch_sub(1, Ordering::Release);
                    }
                    return Some(item);
                }
                spin_backoff(&mut spins);
            } else if difference < 0 {
                return None;
            } else {
                spin_backoff(&mut spins);
            }
        }
    }

    #[inline(always)]
    fn signal_not_full(&self) {
        // SeqCst fence pairs with the matching fence in `push`'s slow path
        // after `producer_waiters.fetch_add`. Without this fence the store
        // (state change in try_pop_core) and the load (producer_waiters)
        // could be reordered relative to the symmetric store-load in the
        // waiter, allowing both threads to miss each other and the waiter
        // to sleep forever. This is the standard SC-fence cure for the
        // Dekker-style store-load race in eventcount notification.
        fence(Ordering::SeqCst);
        if self.producer_waiters.load(Ordering::Acquire) == 0 {
            return;
        }

        // Release publishes the wake epoch bump before notifying a waiter.
        self.not_full_epoch.fetch_add(1, Ordering::Release);
        self.not_full.notify_one();
    }

    #[inline(always)]
    fn signal_not_empty(&self) {
        // See `signal_not_full` for the SC fence rationale.
        fence(Ordering::SeqCst);
        if self.consumer_waiters.load(Ordering::Acquire) == 0 {
            return;
        }

        // Release publishes the wake epoch bump before notifying a waiter.
        self.not_empty_epoch.fetch_add(1, Ordering::Release);
        self.not_empty.notify_one();
    }
}

impl<T: Send> Drop for HybridQueue<T> {
    fn drop(&mut self) {
        let mut position = self.dequeue_pos.0.load(Ordering::Relaxed);
        let end = self.enqueue_pos.0.load(Ordering::Relaxed);

        while position != end {
            let index = self.index(position);
            let slot = &self.buffer[index];
            let sequence = slot.sequence.load(Ordering::Acquire);

            if sequence == position + 1 {
                // SAFETY: During drop there are no remaining queue operations,
                // and `sequence == position + 1` means this slot still holds a
                // published, initialized item that has not been dequeued yet.
                unsafe {
                    (*slot.value.get()).assume_init_drop();
                }
            }
            position += 1;
        }
    }
}

impl<T: Send> BoundedQueue<T> for HybridQueue<T> {
    fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be greater than zero");
        let ring_capacity = capacity.next_power_of_two().max(2);

        let buffer = (0..ring_capacity)
            .map(Slot::new)
            .collect::<Vec<_>>()
            .into_boxed_slice();

        Self {
            buffer,
            logical_capacity: capacity,
            ring_capacity,
            mask: ring_capacity - 1,
            uses_length_gate: ring_capacity != capacity,
            logical_len: AtomicUsize::new(0),
            enqueue_pos: CachePadded(AtomicUsize::new(0)),
            dequeue_pos: CachePadded(AtomicUsize::new(0)),
            producer_waiters: AtomicUsize::new(0),
            consumer_waiters: AtomicUsize::new(0),
            not_full_epoch: AtomicUsize::new(0),
            not_empty_epoch: AtomicUsize::new(0),
            producer_wait_mutex: Mutex::new(()),
            consumer_wait_mutex: Mutex::new(()),
            not_full: Condvar::new(),
            not_empty: Condvar::new(),
        }
    }

    #[inline]
    fn push(&self, item: T) {
        let mut pending = item;
        for _ in 0..SPIN_LIMIT {
            match self.try_push_core(pending) {
                Ok(()) => {
                    self.signal_not_empty();
                    return;
                }
                Err(returned) => pending = returned,
            }
            spin_loop();
        }

        self.producer_waiters.fetch_add(1, Ordering::AcqRel);
        // SC fence pairs with the matching fence in `signal_not_full`. This
        // prevents the producer_waiters store from being reordered after the
        // try_push_core state load below, which would allow the symmetric
        // notifier to miss the waiter registration and skip the wake.
        fence(Ordering::SeqCst);
        loop {
            // Snapshot the epoch BEFORE checking state. Any signal that fires
            // between this load and the wait_while below will leave the epoch
            // strictly greater than `epoch`, causing the predicate to return
            // false and the wait to skip. Snapshotting after the state check
            // would race: a signal between the failed try_push and the
            // snapshot would be absorbed into the new baseline and lost.
            let epoch = self.not_full_epoch.load(Ordering::Acquire);
            match self.try_push_core(pending) {
                Ok(()) => {
                    self.producer_waiters.fetch_sub(1, Ordering::AcqRel);
                    self.signal_not_empty();
                    return;
                }
                Err(returned) => pending = returned,
            }

            let mut waiter = self.producer_wait_mutex.lock().unwrap();
            if self.not_full_epoch.load(Ordering::Acquire) != epoch {
                drop(waiter);
                continue;
            }
            waiter = self
                .not_full
                .wait_while(waiter, |_| self.not_full_epoch.load(Ordering::Acquire) == epoch)
                .unwrap();
            drop(waiter);
        }
    }

    #[inline]
    fn pop(&self) -> T {
        for _ in 0..SPIN_LIMIT {
            if let Some(item) = self.try_pop_core() {
                self.signal_not_full();
                return item;
            }
            spin_loop();
        }

        self.consumer_waiters.fetch_add(1, Ordering::AcqRel);
        // SC fence pairs with the matching fence in `signal_not_empty`. See
        // `push` for the SC-fence rationale.
        fence(Ordering::SeqCst);
        loop {
            // Snapshot the epoch BEFORE checking state. See `push` for the
            // reasoning: snapshotting after the state check would lose a
            // signal that fires between the failed try_pop and the snapshot.
            let epoch = self.not_empty_epoch.load(Ordering::Acquire);
            if let Some(item) = self.try_pop_core() {
                self.consumer_waiters.fetch_sub(1, Ordering::AcqRel);
                self.signal_not_full();
                return item;
            }

            let mut waiter = self.consumer_wait_mutex.lock().unwrap();
            if self.not_empty_epoch.load(Ordering::Acquire) != epoch {
                drop(waiter);
                continue;
            }
            waiter = self
                .not_empty
                .wait_while(waiter, |_| self.not_empty_epoch.load(Ordering::Acquire) == epoch)
                .unwrap();
            drop(waiter);
        }
    }

    #[inline]
    fn try_push(&self, item: T) -> Result<(), T> {
        let result = self.try_push_core(item);
        if result.is_ok() {
            self.signal_not_empty();
        }
        result
    }

    #[inline]
    fn try_pop(&self) -> Option<T> {
        let result = self.try_pop_core();
        if result.is_some() {
            self.signal_not_full();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::{BoundedQueue, HybridQueue, SafeQueue};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    fn fifo_single_thread_for<Q>()
    where
        Q: BoundedQueue<usize>,
    {
        let queue = Q::new(4);
        queue.push(10);
        queue.push(20);
        queue.push(30);

        assert_eq!(queue.pop(), 10);
        assert_eq!(queue.pop(), 20);
        assert_eq!(queue.pop(), 30);
    }

    fn try_methods_full_and_empty_for<Q>()
    where
        Q: BoundedQueue<usize>,
    {
        let queue = Q::new(2);

        assert_eq!(queue.try_pop(), None);
        assert_eq!(queue.try_push(1), Ok(()));
        assert_eq!(queue.try_push(2), Ok(()));
        assert_eq!(queue.try_push(3), Err(3));
        assert_eq!(queue.try_pop(), Some(1));
        assert_eq!(queue.try_pop(), Some(2));
        assert_eq!(queue.try_pop(), None);
    }

    fn push_blocks_until_space_is_available_for<Q>()
    where
        Q: BoundedQueue<usize> + 'static,
    {
        let queue = Arc::new(Q::new(1));
        queue.push(1);

        let started = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(AtomicUsize::new(0));

        let queue_clone = Arc::clone(&queue);
        let started_clone = Arc::clone(&started);
        let finished_clone = Arc::clone(&finished);

        let handle = thread::spawn(move || {
            started_clone.store(1, Ordering::SeqCst);
            queue_clone.push(2);
            finished_clone.store(1, Ordering::SeqCst);
        });

        let deadline = Instant::now() + Duration::from_secs(1);
        while started.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "worker never started");
            thread::yield_now();
        }

        thread::sleep(Duration::from_millis(50));
        assert_eq!(finished.load(Ordering::SeqCst), 0);

        assert_eq!(queue.pop(), 1);
        handle.join().unwrap();
        assert_eq!(finished.load(Ordering::SeqCst), 1);
        assert_eq!(queue.pop(), 2);
    }

    fn pop_blocks_until_item_arrives_for<Q>()
    where
        Q: BoundedQueue<usize> + 'static,
    {
        let queue = Arc::new(Q::new(1));
        let result = Arc::new(Mutex::new(None));

        let queue_clone = Arc::clone(&queue);
        let result_clone = Arc::clone(&result);

        let handle = thread::spawn(move || {
            let value = queue_clone.pop();
            *result_clone.lock().unwrap() = Some(value);
        });

        thread::sleep(Duration::from_millis(50));
        assert_eq!(*result.lock().unwrap(), None);

        queue.push(42);
        handle.join().unwrap();
        assert_eq!(*result.lock().unwrap(), Some(42));
    }

    fn mpmc_all_values_consumed_once_for<Q>()
    where
        Q: BoundedQueue<usize> + 'static,
    {
        let producers = 4usize;
        let consumers = 4usize;
        let items_per_producer = 2_000usize;
        let total_items = producers * items_per_producer;

        let queue = Arc::new(Q::new(64));
        let start = Arc::new(Barrier::new(producers + consumers + 1));
        let pop_claim = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(Mutex::new(Vec::with_capacity(total_items)));

        let mut handles = Vec::new();

        for producer_id in 0..producers {
            let queue = Arc::clone(&queue);
            let start = Arc::clone(&start);
            handles.push(thread::spawn(move || {
                start.wait();
                let base = producer_id * items_per_producer;
                for value in 0..items_per_producer {
                    queue.push(base + value);
                }
            }));
        }

        for _ in 0..consumers {
            let queue = Arc::clone(&queue);
            let start = Arc::clone(&start);
            let pop_claim = Arc::clone(&pop_claim);
            let seen = Arc::clone(&seen);
            handles.push(thread::spawn(move || {
                start.wait();
                loop {
                    let claim = pop_claim.fetch_add(1, Ordering::Relaxed);
                    if claim >= total_items {
                        break;
                    }
                    let value = queue.pop();
                    seen.lock().unwrap().push(value);
                }
            }));
        }

        start.wait();

        for handle in handles {
            handle.join().unwrap();
        }

        let mut values = seen.lock().unwrap().clone();
        values.sort_unstable();
        let expected: Vec<usize> = (0..total_items).collect();
        assert_eq!(values, expected);
    }

    fn safe_wraps_correctly_with_non_power_of_two_capacity() {
        let queue = SafeQueue::new(3);

        queue.push(10);
        queue.push(20);
        queue.push(30);

        assert_eq!(queue.pop(), 10);
        assert_eq!(queue.pop(), 20);

        queue.push(40);
        queue.push(50);

        assert_eq!(queue.try_push(60), Err(60));
        assert_eq!(queue.pop(), 30);
        assert_eq!(queue.pop(), 40);
        assert_eq!(queue.pop(), 50);
        assert_eq!(queue.try_pop(), None);
    }

    fn hybrid_wraps_correctly_with_non_power_of_two_capacity() {
        // Capacity 5 forces HybridQueue into its `uses_length_gate` path,
        // since 5 rounds up to a ring capacity of 8 and the logical capacity
        // must be enforced by the length-gate CAS in try_push_core.
        let queue = HybridQueue::new(5);

        queue.push(10);
        queue.push(20);
        queue.push(30);
        queue.push(40);
        queue.push(50);

        assert_eq!(queue.try_push(60), Err(60));

        assert_eq!(queue.pop(), 10);
        assert_eq!(queue.pop(), 20);

        queue.push(60);
        queue.push(70);
        assert_eq!(queue.try_push(80), Err(80));

        assert_eq!(queue.pop(), 30);
        assert_eq!(queue.pop(), 40);
        assert_eq!(queue.pop(), 50);
        assert_eq!(queue.pop(), 60);
        assert_eq!(queue.pop(), 70);
        assert_eq!(queue.try_pop(), None);
    }

    fn hybrid_collect_all_values(
        capacity: usize,
        producers: usize,
        consumers: usize,
        items_per_producer: usize,
    ) -> Vec<usize> {
        let total_items = producers * items_per_producer;
        let queue = Arc::new(HybridQueue::new(capacity));
        let start = Arc::new(Barrier::new(producers + consumers + 1));
        let pop_claim = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(Mutex::new(Vec::with_capacity(total_items)));

        let mut handles = Vec::new();

        for producer_id in 0..producers {
            let queue = Arc::clone(&queue);
            let start = Arc::clone(&start);
            handles.push(thread::spawn(move || {
                start.wait();
                let base = producer_id * items_per_producer;
                for value in 0..items_per_producer {
                    queue.push(base + value);
                }
            }));
        }

        for _ in 0..consumers {
            let queue = Arc::clone(&queue);
            let start = Arc::clone(&start);
            let pop_claim = Arc::clone(&pop_claim);
            let seen = Arc::clone(&seen);
            handles.push(thread::spawn(move || {
                start.wait();
                loop {
                    let claim = pop_claim.fetch_add(1, Ordering::Relaxed);
                    if claim >= total_items {
                        break;
                    }
                    let value = queue.pop();
                    seen.lock().unwrap().push(value);
                }
            }));
        }

        start.wait();

        for handle in handles {
            handle.join().unwrap();
        }

        Arc::try_unwrap(seen)
            .expect("all test workers should be done")
            .into_inner()
            .unwrap()
    }

    fn hybrid_concurrent_non_power_of_two_stress() {
        // Capacities 7, 11, 13 all force the length-gate path under real
        // contention. This exercises the CAS-on-logical-len reservation
        // protocol and the spin-on-difference<0 branch in try_push_core.
        for &capacity in &[7usize, 11, 13] {
            let mut values = hybrid_collect_all_values(capacity, 4, 4, 1_500);
            values.sort_unstable();
            let expected: Vec<usize> = (0..(4 * 1_500)).collect();
            assert_eq!(values, expected, "failed for capacity {capacity}");
        }
    }

    fn safe_collect_all_values(
        capacity: usize,
        producers: usize,
        consumers: usize,
        items_per_producer: usize,
    ) -> Vec<usize> {
        let total_items = producers * items_per_producer;
        let queue = Arc::new(SafeQueue::new(capacity));
        let start = Arc::new(Barrier::new(producers + consumers + 1));
        let pop_claim = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(Mutex::new(Vec::with_capacity(total_items)));

        let mut handles = Vec::new();

        for producer_id in 0..producers {
            let queue = Arc::clone(&queue);
            let start = Arc::clone(&start);
            handles.push(thread::spawn(move || {
                start.wait();
                let base = producer_id * items_per_producer;
                for value in 0..items_per_producer {
                    queue.push(base + value);
                }
            }));
        }

        for _ in 0..consumers {
            let queue = Arc::clone(&queue);
            let start = Arc::clone(&start);
            let pop_claim = Arc::clone(&pop_claim);
            let seen = Arc::clone(&seen);
            handles.push(thread::spawn(move || {
                start.wait();
                loop {
                    let claim = pop_claim.fetch_add(1, Ordering::Relaxed);
                    if claim >= total_items {
                        break;
                    }
                    let value = queue.pop();
                    seen.lock().unwrap().push(value);
                }
            }));
        }

        start.wait();

        for handle in handles {
            handle.join().unwrap();
        }

        Arc::try_unwrap(seen)
            .expect("all test workers should be done")
            .into_inner()
            .unwrap()
    }

    fn try_methods_and_blocking_ops_interleave_correctly_for<Q>()
    where
        Q: BoundedQueue<usize> + 'static,
    {
        let queue = Arc::new(Q::new(2));

        assert_eq!(queue.try_pop(), None);
        assert_eq!(queue.try_push(1), Ok(()));
        assert_eq!(queue.try_push(2), Ok(()));
        assert_eq!(queue.try_push(3), Err(3));

        let producer_started = Arc::new(AtomicUsize::new(0));
        let producer_finished = Arc::new(AtomicUsize::new(0));
        let queue_clone = Arc::clone(&queue);
        let producer_started_clone = Arc::clone(&producer_started);
        let producer_finished_clone = Arc::clone(&producer_finished);

        let producer = thread::spawn(move || {
            producer_started_clone.store(1, Ordering::SeqCst);
            queue_clone.push(4);
            producer_finished_clone.store(1, Ordering::SeqCst);
        });

        let deadline = Instant::now() + Duration::from_secs(1);
        while producer_started.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "blocking producer never started");
            thread::yield_now();
        }

        thread::sleep(Duration::from_millis(50));
        assert_eq!(producer_finished.load(Ordering::SeqCst), 0);

        assert_eq!(queue.try_pop(), Some(1));
        producer.join().unwrap();
        assert_eq!(producer_finished.load(Ordering::SeqCst), 1);

        assert_eq!(queue.try_pop(), Some(2));
        assert_eq!(queue.try_pop(), Some(4));
        assert_eq!(queue.try_pop(), None);

        let consumer_started = Arc::new(AtomicUsize::new(0));
        let consumer_result = Arc::new(Mutex::new(None));
        let queue_clone = Arc::clone(&queue);
        let consumer_started_clone = Arc::clone(&consumer_started);
        let consumer_result_clone = Arc::clone(&consumer_result);

        let consumer = thread::spawn(move || {
            consumer_started_clone.store(1, Ordering::SeqCst);
            let value = queue_clone.pop();
            *consumer_result_clone.lock().unwrap() = Some(value);
        });

        let deadline = Instant::now() + Duration::from_secs(1);
        while consumer_started.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "blocking consumer never started");
            thread::yield_now();
        }

        thread::sleep(Duration::from_millis(50));
        assert_eq!(*consumer_result.lock().unwrap(), None);

        assert_eq!(queue.try_push(5), Ok(()));
        consumer.join().unwrap();
        assert_eq!(*consumer_result.lock().unwrap(), Some(5));
        assert_eq!(queue.try_pop(), None);
    }

    struct DropTracker {
        id: usize,
        drop_counts: Arc<Vec<AtomicUsize>>,
    }

    impl DropTracker {
        fn new(id: usize, drop_counts: Arc<Vec<AtomicUsize>>) -> Self {
            Self { id, drop_counts }
        }
    }

    impl Drop for DropTracker {
        fn drop(&mut self) {
            self.drop_counts[self.id].fetch_add(1, Ordering::SeqCst);
        }
    }

    fn dropping_queue_releases_remaining_items_exactly_once_for<Q>()
    where
        Q: BoundedQueue<DropTracker>,
    {
        let drop_counts = Arc::new((0..4).map(|_| AtomicUsize::new(0)).collect::<Vec<_>>());
        let queue = Q::new(3);

        queue.push(DropTracker::new(0, Arc::clone(&drop_counts)));
        queue.push(DropTracker::new(1, Arc::clone(&drop_counts)));
        queue.push(DropTracker::new(2, Arc::clone(&drop_counts)));

        let popped = queue.pop();
        queue.push(DropTracker::new(3, Arc::clone(&drop_counts)));

        drop(queue);

        assert_eq!(drop_counts[0].load(Ordering::SeqCst), 0);
        assert_eq!(drop_counts[1].load(Ordering::SeqCst), 1);
        assert_eq!(drop_counts[2].load(Ordering::SeqCst), 1);
        assert_eq!(drop_counts[3].load(Ordering::SeqCst), 1);

        drop(popped);

        for (id, counter) in drop_counts.iter().enumerate() {
            assert_eq!(
                counter.load(Ordering::SeqCst),
                1,
                "item {id} should be dropped exactly once"
            );
        }
    }

    fn safe_longer_stress_under_contention() {
        let mut values = safe_collect_all_values(17, 8, 8, 4_000);
        values.sort_unstable();
        let expected: Vec<usize> = (0..(8 * 4_000)).collect();
        assert_eq!(values, expected);
    }

    fn safe_pseudo_randomized_capacities_preserve_all_values_helper() {
        let mut seed = 0xC0FFEEusize;

        for _ in 0..8 {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let capacity = 1 + (seed % 31);

            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let producers = 2 + (seed % 4);

            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let consumers = 2 + (seed % 4);

            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let items_per_producer = 200 + (seed % 300);

            let mut values =
                safe_collect_all_values(capacity, producers, consumers, items_per_producer);
            values.sort_unstable();
            let expected: Vec<usize> = (0..(producers * items_per_producer)).collect();
            assert_eq!(values, expected, "failed for capacity {capacity}");
        }
    }

    fn safe_soak_under_contention() {
        let mut values = safe_collect_all_values(17, 8, 8, 20_000);
        values.sort_unstable();
        let expected: Vec<usize> = (0..(8 * 20_000)).collect();
        assert_eq!(values, expected);
    }

    #[test]
    fn safe_fifo_single_thread() {
        fifo_single_thread_for::<SafeQueue<usize>>();
    }

    #[test]
    fn hybrid_fifo_single_thread() {
        fifo_single_thread_for::<HybridQueue<usize>>();
    }

    #[test]
    fn safe_try_methods_full_and_empty() {
        try_methods_full_and_empty_for::<SafeQueue<usize>>();
    }

    #[test]
    fn hybrid_try_methods_full_and_empty() {
        try_methods_full_and_empty_for::<HybridQueue<usize>>();
    }

    #[test]
    fn safe_push_blocks_until_space_is_available() {
        push_blocks_until_space_is_available_for::<SafeQueue<usize>>();
    }

    #[test]
    fn hybrid_push_blocks_until_space_is_available() {
        push_blocks_until_space_is_available_for::<HybridQueue<usize>>();
    }

    #[test]
    fn safe_pop_blocks_until_item_arrives() {
        pop_blocks_until_item_arrives_for::<SafeQueue<usize>>();
    }

    #[test]
    fn hybrid_pop_blocks_until_item_arrives() {
        pop_blocks_until_item_arrives_for::<HybridQueue<usize>>();
    }

    #[test]
    fn safe_mpmc_all_values_consumed_once() {
        mpmc_all_values_consumed_once_for::<SafeQueue<usize>>();
    }

    #[test]
    fn hybrid_mpmc_all_values_consumed_once() {
        mpmc_all_values_consumed_once_for::<HybridQueue<usize>>();
    }

    #[test]
    fn safe_non_power_of_two_capacity_wraps_correctly() {
        safe_wraps_correctly_with_non_power_of_two_capacity();
    }

    #[test]
    fn hybrid_non_power_of_two_capacity_wraps_correctly() {
        hybrid_wraps_correctly_with_non_power_of_two_capacity();
    }

    #[test]
    fn hybrid_non_power_of_two_capacity_under_contention() {
        hybrid_concurrent_non_power_of_two_stress();
    }

    #[test]
    fn safe_try_methods_and_blocking_ops_work_together() {
        try_methods_and_blocking_ops_interleave_correctly_for::<SafeQueue<usize>>();
    }

    #[test]
    fn hybrid_try_methods_and_blocking_ops_work_together() {
        try_methods_and_blocking_ops_interleave_correctly_for::<HybridQueue<usize>>();
    }

    #[test]
    fn safe_drop_releases_remaining_items_exactly_once() {
        dropping_queue_releases_remaining_items_exactly_once_for::<SafeQueue<DropTracker>>();
    }

    #[test]
    fn hybrid_drop_releases_remaining_items_exactly_once() {
        dropping_queue_releases_remaining_items_exactly_once_for::<HybridQueue<DropTracker>>();
    }

    #[test]
    fn safe_longer_stress_under_contention_preserves_all_values() {
        safe_longer_stress_under_contention();
    }

    #[test]
    fn safe_pseudo_randomized_capacities_preserve_all_values() {
        safe_pseudo_randomized_capacities_preserve_all_values_helper();
    }

    #[test]
    #[ignore = "long-running soak test for manual stress runs"]
    fn safe_soak_under_contention_preserves_all_values() {
        safe_soak_under_contention();
    }
}
