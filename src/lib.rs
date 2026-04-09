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
}

impl<T> Inner<T> {
    fn new(capacity: usize) -> Self {
        Self {
            buffer: (0..capacity).map(|_| None).collect(),
            head: 0,
            tail: 0,
            len: 0,
            capacity,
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
        self.tail = (self.tail + 1) % self.capacity;
        self.len += 1;
    }

    fn pop(&mut self) -> T {
        let item = self.buffer[self.head]
            .take()
            .expect("queue slot should contain an item");
        self.head = (self.head + 1) % self.capacity;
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

#[cfg(test)]
mod tests {
    use super::{BoundedQueue, SafeQueue};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn fifo_single_thread() {
        let queue = SafeQueue::new(4);
        queue.push(10);
        queue.push(20);
        queue.push(30);

        assert_eq!(queue.pop(), 10);
        assert_eq!(queue.pop(), 20);
        assert_eq!(queue.pop(), 30);
    }

    #[test]
    fn try_methods_full_and_empty() {
        let queue = SafeQueue::new(2);

        assert_eq!(queue.try_pop(), None);
        assert_eq!(queue.try_push(1), Ok(()));
        assert_eq!(queue.try_push(2), Ok(()));
        assert_eq!(queue.try_push(3), Err(3));
        assert_eq!(queue.try_pop(), Some(1));
        assert_eq!(queue.try_pop(), Some(2));
        assert_eq!(queue.try_pop(), None);
    }

    #[test]
    fn push_blocks_until_space_is_available() {
        let queue = Arc::new(SafeQueue::new(1));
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

    #[test]
    fn pop_blocks_until_item_arrives() {
        let queue = Arc::new(SafeQueue::new(1));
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

    #[test]
    fn mpmc_all_values_consumed_once() {
        let producers = 4usize;
        let consumers = 4usize;
        let items_per_producer = 2_000usize;
        let total_items = producers * items_per_producer;

        let queue = Arc::new(SafeQueue::new(64));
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
}
