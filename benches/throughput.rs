use std::hint::black_box;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use kyan_mpmc_queue::{BoundedQueue, HybridQueue, SafeQueue};

const SENTINEL: Option<usize> = None;
const ITEMS_PER_PRODUCER: usize = 200_000;
const WARMUP_REPS: usize = 1;
const MEASURED_REPS: usize = 5;
const TRY_ROUNDTRIP_ITERS: usize = 1_000_000;

struct Scenario {
    name: &'static str,
    producers: usize,
    consumers: usize,
    capacity: usize,
}

#[derive(Clone)]
struct BenchResult {
    elapsed: Duration,
    item_count: usize,
    checksum: usize,
}

#[derive(Clone)]
struct BenchSummary {
    median: BenchResult,
    mean_ops_per_sec: f64,
    stddev_ops_per_sec: f64,
    p25_ops_per_sec: f64,
    p75_ops_per_sec: f64,
}

#[derive(Clone)]
struct TryBenchResult {
    elapsed: Duration,
    iterations: usize,
    checksum: usize,
}

#[derive(Clone)]
struct TryBenchSummary {
    median: TryBenchResult,
    mean_ops_per_sec: f64,
    stddev_ops_per_sec: f64,
    p25_ops_per_sec: f64,
    p75_ops_per_sec: f64,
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

fn expected_checksum(item_count: usize) -> usize {
    (0..item_count).fold(0usize, |acc, value| acc ^ value)
}

fn ops_per_second(total_ops: usize, elapsed: Duration) -> f64 {
    total_ops as f64 / elapsed.as_secs_f64()
}

fn percentile_index(len: usize, numerator: usize, denominator: usize) -> usize {
    ((len - 1) * numerator) / denominator
}

fn summarize_results(results: &[BenchResult], total_ops: usize) -> BenchSummary {
    let mut by_elapsed = results.to_vec();
    by_elapsed.sort_by_key(|result| result.elapsed);

    let mut throughputs = results
        .iter()
        .map(|result| ops_per_second(total_ops, result.elapsed))
        .collect::<Vec<_>>();
    throughputs.sort_by(f64::total_cmp);

    let mean_ops_per_sec = throughputs.iter().sum::<f64>() / throughputs.len() as f64;
    let variance = throughputs
        .iter()
        .map(|ops| {
            let delta = ops - mean_ops_per_sec;
            delta * delta
        })
        .sum::<f64>()
        / throughputs.len() as f64;

    BenchSummary {
        median: by_elapsed[by_elapsed.len() / 2].clone(),
        mean_ops_per_sec,
        stddev_ops_per_sec: variance.sqrt(),
        p25_ops_per_sec: throughputs[percentile_index(throughputs.len(), 1, 4)],
        p75_ops_per_sec: throughputs[percentile_index(throughputs.len(), 3, 4)],
    }
}

fn summarize_try_results(results: &[TryBenchResult]) -> TryBenchSummary {
    let total_ops = results[0].iterations * 2;
    let mut by_elapsed = results.to_vec();
    by_elapsed.sort_by_key(|result| result.elapsed);

    let mut throughputs = results
        .iter()
        .map(|result| ops_per_second(total_ops, result.elapsed))
        .collect::<Vec<_>>();
    throughputs.sort_by(f64::total_cmp);

    let mean_ops_per_sec = throughputs.iter().sum::<f64>() / throughputs.len() as f64;
    let variance = throughputs
        .iter()
        .map(|ops| {
            let delta = ops - mean_ops_per_sec;
            delta * delta
        })
        .sum::<f64>()
        / throughputs.len() as f64;

    TryBenchSummary {
        median: by_elapsed[by_elapsed.len() / 2].clone(),
        mean_ops_per_sec,
        stddev_ops_per_sec: variance.sqrt(),
        p25_ops_per_sec: throughputs[percentile_index(throughputs.len(), 1, 4)],
        p75_ops_per_sec: throughputs[percentile_index(throughputs.len(), 3, 4)],
    }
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

    barrier.wait();
    let start = Instant::now();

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

    let elapsed = start.elapsed();
    let expected_items = scenario.producers * ITEMS_PER_PRODUCER;
    assert_eq!(consumed_items, expected_items, "benchmark lost or duplicated items");
    assert_eq!(
        checksum,
        expected_checksum(expected_items),
        "benchmark checksum mismatch"
    );

    BenchResult {
        elapsed,
        item_count: consumed_items,
        checksum,
    }
}

/// Run a scenario multiple times, discard warmup, return median measured result.
fn run_scenario_summary<Q>(scenario: &Scenario) -> BenchSummary
where
    Q: BoundedQueue<Option<usize>> + 'static,
{
    // Warmup: discard these results
    for _ in 0..WARMUP_REPS {
        let r = run_scenario::<Q>(scenario);
        black_box(r.checksum);
    }

    // Measured reps
    let results: Vec<BenchResult> = (0..MEASURED_REPS)
        .map(|_| run_scenario::<Q>(scenario))
        .collect();

    summarize_results(&results, scenario.producers * ITEMS_PER_PRODUCER * 2)
}

fn print_result(scenario: &Scenario, summary: &BenchSummary) {
    let result = &summary.median;
    let total_ops = scenario.producers * ITEMS_PER_PRODUCER + result.item_count;
    let throughput = ops_per_second(total_ops, result.elapsed);
    let stddev_percent = (summary.stddev_ops_per_sec / summary.mean_ops_per_sec) * 100.0;

    println!(
        "{:<12} {:>2}P/{:>2}C cap {:>4} | {:>8.2} ms | {:>8.2} Mops/s | p25/p75 {:>6.2}/{:>6.2} | sd {:>5.2}% | items {:>8} | ck {}",
        scenario.name,
        scenario.producers,
        scenario.consumers,
        scenario.capacity,
        result.elapsed.as_secs_f64() * 1_000.0,
        throughput / 1_000_000.0,
        summary.p25_ops_per_sec / 1_000_000.0,
        summary.p75_ops_per_sec / 1_000_000.0,
        stddev_percent,
        result.item_count,
        black_box(result.checksum),
    );
}

fn run_suite<Q>(label: &str, scenarios: &[Scenario])
where
    Q: BoundedQueue<Option<usize>> + 'static,
{
    println!("── {label} ──");
    println!(
        "  items/producer: {}  |  warmup: {}  |  reps: {} (median, p25/p75, sd)",
        ITEMS_PER_PRODUCER, WARMUP_REPS, MEASURED_REPS
    );
    for scenario in scenarios {
        let summary = run_scenario_summary::<Q>(scenario);
        print_result(scenario, &summary);
    }
    println!();
}

fn run_try_roundtrip<Q>(capacity: usize) -> TryBenchResult
where
    Q: BoundedQueue<Option<usize>>,
{
    let queue = Q::new(capacity);
    let start = Instant::now();
    let mut checksum = 0usize;

    for value in 0..TRY_ROUNDTRIP_ITERS {
        assert_eq!(queue.try_push(Some(value)), Ok(()));
        let popped = queue
            .try_pop()
            .expect("successful try_push should make an item available")
            .expect("roundtrip queue should only contain real values");
        checksum ^= black_box(popped);
    }

    let elapsed = start.elapsed();
    assert_eq!(
        checksum,
        expected_checksum(TRY_ROUNDTRIP_ITERS),
        "try roundtrip checksum mismatch"
    );

    TryBenchResult {
        elapsed,
        iterations: TRY_ROUNDTRIP_ITERS,
        checksum,
    }
}

fn run_try_roundtrip_summary<Q>(capacity: usize) -> TryBenchSummary
where
    Q: BoundedQueue<Option<usize>>,
{
    for _ in 0..WARMUP_REPS {
        let result = run_try_roundtrip::<Q>(capacity);
        black_box(result.checksum);
    }

    let results = (0..MEASURED_REPS)
        .map(|_| run_try_roundtrip::<Q>(capacity))
        .collect::<Vec<_>>();

    summarize_try_results(&results)
}

fn print_try_result(capacity: usize, summary: &TryBenchSummary) {
    let result = &summary.median;
    let total_ops = result.iterations * 2;
    let throughput = ops_per_second(total_ops, result.elapsed);
    let stddev_percent = (summary.stddev_ops_per_sec / summary.mean_ops_per_sec) * 100.0;

    println!(
        "roundtrip cap {:>4} | {:>8.2} ms | {:>8.2} Mops/s | p25/p75 {:>6.2}/{:>6.2} | sd {:>5.2}% | ck {}",
        capacity,
        result.elapsed.as_secs_f64() * 1_000.0,
        throughput / 1_000_000.0,
        summary.p25_ops_per_sec / 1_000_000.0,
        summary.p75_ops_per_sec / 1_000_000.0,
        stddev_percent,
        black_box(result.checksum),
    );
}

fn run_try_suite<Q>(label: &str)
where
    Q: BoundedQueue<Option<usize>>,
{
    println!("── {label} try_push/try_pop ──");
    println!(
        "  iterations: {}  |  warmup: {}  |  reps: {} (median, p25/p75, sd)",
        TRY_ROUNDTRIP_ITERS, WARMUP_REPS, MEASURED_REPS
    );
    for capacity in [64usize, 256, 1024] {
        let summary = run_try_roundtrip_summary::<Q>(capacity);
        print_try_result(capacity, &summary);
    }
    println!();
}

fn main() {
    let scenarios = scenarios();
    run_suite::<SafeQueue<Option<usize>>>("SafeQueue", &scenarios);
    run_suite::<HybridQueue<Option<usize>>>("HybridQueue", &scenarios);
    run_try_suite::<SafeQueue<Option<usize>>>("SafeQueue");
    run_try_suite::<HybridQueue<Option<usize>>>("HybridQueue");
}
