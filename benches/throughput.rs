use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use kyan_mpmc_queue::{BoundedQueue, HybridQueue, SafeQueue};

const SENTINEL: Option<usize> = None;
const ITEMS_PER_PRODUCER: usize = 20_000;

struct Scenario {
    name: &'static str,
    producers: usize,
    consumers: usize,
    capacity: usize,
}

struct BenchResult {
    elapsed: Duration,
    item_count: usize,
    checksum: usize,
}

fn scenarios() -> Vec<Scenario> {
    let pair_counts = [1usize, 2, 4, 8, 16];
    let capacities = [64usize, 256, 1024];
    let mut scenarios = Vec::new();

    for pair_count in pair_counts {
        for capacity in capacities {
            scenarios.push(Scenario {
                name: "balanced",
                producers: pair_count,
                consumers: pair_count,
                capacity,
            });
        }
    }

    scenarios.push(Scenario {
        name: "prod-heavy",
        producers: 8,
        consumers: 2,
        capacity: 256,
    });
    scenarios.push(Scenario {
        name: "cons-heavy",
        producers: 2,
        consumers: 8,
        capacity: 256,
    });

    scenarios
}

fn run_scenario<Q>(scenario: &Scenario) -> BenchResult
where
    Q: BoundedQueue<Option<usize>> + 'static,
{
    let queue = Arc::new(Q::new(scenario.capacity));
    let barrier = Arc::new(Barrier::new(scenario.producers + scenario.consumers + 1));

    let mut producer_handles = Vec::with_capacity(scenario.producers);
    let mut consumer_handles = Vec::with_capacity(scenario.consumers);

    for producer_id in 0..scenario.producers {
        let queue = Arc::clone(&queue);
        let barrier = Arc::clone(&barrier);
        producer_handles.push(thread::spawn(move || {
            barrier.wait();

            let base = producer_id * ITEMS_PER_PRODUCER;
            for offset in 0..ITEMS_PER_PRODUCER {
                queue.push(Some(base + offset));
            }
        }));
    }

    for _ in 0..scenario.consumers {
        let queue = Arc::clone(&queue);
        let barrier = Arc::clone(&barrier);
        consumer_handles.push(thread::spawn(move || {
            barrier.wait();

            let mut local_count = 0usize;
            let mut local_checksum = 0usize;

            loop {
                match queue.pop() {
                    Some(value) => {
                        local_count += 1;
                        local_checksum ^= value;
                    }
                    None => break,
                }
            }

            (local_count, local_checksum)
        }));
    }

    let start = Instant::now();
    barrier.wait();

    for handle in producer_handles {
        handle.join().unwrap();
    }

    for _ in 0..scenario.consumers {
        queue.push(SENTINEL);
    }

    let mut consumed_items = 0usize;
    let mut checksum = 0usize;
    for handle in consumer_handles {
        let (local_count, local_checksum) = handle.join().unwrap();
        consumed_items += local_count;
        checksum ^= local_checksum;
    }

    BenchResult {
        elapsed: start.elapsed(),
        item_count: consumed_items,
        checksum,
    }
}

fn print_result(scenario: &Scenario, result: &BenchResult) {
    let total_ops = scenario.producers * ITEMS_PER_PRODUCER + result.item_count;
    let seconds = result.elapsed.as_secs_f64();
    let throughput = total_ops as f64 / seconds;

    println!(
        "{:<18} {:>2}P/{:>2}C cap {:>4} | {:>8.2} ms | {:>10.2} ops/s | items {:>7} | checksum {}",
        scenario.name,
        scenario.producers,
        scenario.consumers,
        scenario.capacity,
        result.elapsed.as_secs_f64() * 1_000.0,
        throughput,
        result.item_count,
        black_box(result.checksum),
    );
}

fn run_suite<Q>(label: &str, scenarios: &[Scenario])
where
    Q: BoundedQueue<Option<usize>> + 'static,
{
    println!("{label} throughput benchmark");
    println!("items per producer: {ITEMS_PER_PRODUCER}");
    for scenario in scenarios {
        let result = run_scenario::<Q>(scenario);
        print_result(scenario, &result);
    }
    println!();
}

fn main() {
    let scenarios = scenarios();
    run_suite::<SafeQueue<Option<usize>>>("SafeQueue", &scenarios);
    run_suite::<HybridQueue<Option<usize>>>("HybridQueue", &scenarios);
}
