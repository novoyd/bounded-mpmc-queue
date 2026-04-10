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

// =============================================================================
// Latency benchmark
//
// Throughput numbers answer "how many ops/sec can the queue sustain?".
// For a trading system, the money metric is usually tail latency: if 99% of
// pushes take 200ns but 1% take 500us, a market-making strategy gets picked
// off on those tail events. This suite records per-op nanos and reports
// p50/p95/p99/p99.9 push and pop latency under balanced contention.
// =============================================================================

const LATENCY_SAMPLES_PER_THREAD: usize = 50_000;
const LATENCY_CAPACITY: usize = 1024;

struct LatencyStats {
    push_p50: u64,
    push_p95: u64,
    push_p99: u64,
    push_p999: u64,
    push_max: u64,
    pop_p50: u64,
    pop_p95: u64,
    pop_p99: u64,
    pop_p999: u64,
    pop_max: u64,
}

fn percentile_ns(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx]
}

fn run_latency_scenario<Q>(producers: usize, consumers: usize) -> LatencyStats
where
    Q: BoundedQueue<usize> + 'static,
{
    let queue = Arc::new(Q::new(LATENCY_CAPACITY));

    // Pre-fill to half capacity so neither producers nor consumers start in
    // the degenerate full/empty state. That biases the first few samples
    // heavily toward the slow path and distorts the distribution.
    for i in 0..LATENCY_CAPACITY / 2 {
        queue.try_push(i).expect("prefill should fit");
    }

    let barrier = Arc::new(Barrier::new(producers + consumers));

    let mut producer_handles = Vec::with_capacity(producers);
    let mut consumer_handles = Vec::with_capacity(consumers);

    for _ in 0..producers {
        let queue = Arc::clone(&queue);
        let barrier = Arc::clone(&barrier);
        producer_handles.push(thread::spawn(move || {
            let mut samples = Vec::with_capacity(LATENCY_SAMPLES_PER_THREAD);
            barrier.wait();
            for i in 0..LATENCY_SAMPLES_PER_THREAD {
                let start = Instant::now();
                queue.push(i);
                let elapsed = start.elapsed().as_nanos() as u64;
                samples.push(elapsed);
            }
            samples
        }));
    }

    for _ in 0..consumers {
        let queue = Arc::clone(&queue);
        let barrier = Arc::clone(&barrier);
        consumer_handles.push(thread::spawn(move || {
            let mut samples = Vec::with_capacity(LATENCY_SAMPLES_PER_THREAD);
            barrier.wait();
            for _ in 0..LATENCY_SAMPLES_PER_THREAD {
                let start = Instant::now();
                let _ = black_box(queue.pop());
                let elapsed = start.elapsed().as_nanos() as u64;
                samples.push(elapsed);
            }
            samples
        }));
    }

    let mut push_nanos = Vec::with_capacity(producers * LATENCY_SAMPLES_PER_THREAD);
    for handle in producer_handles {
        push_nanos.extend(handle.join().unwrap());
    }

    let mut pop_nanos = Vec::with_capacity(consumers * LATENCY_SAMPLES_PER_THREAD);
    for handle in consumer_handles {
        pop_nanos.extend(handle.join().unwrap());
    }

    push_nanos.sort_unstable();
    pop_nanos.sort_unstable();

    LatencyStats {
        push_p50: percentile_ns(&push_nanos, 0.50),
        push_p95: percentile_ns(&push_nanos, 0.95),
        push_p99: percentile_ns(&push_nanos, 0.99),
        push_p999: percentile_ns(&push_nanos, 0.999),
        push_max: *push_nanos.last().unwrap_or(&0),
        pop_p50: percentile_ns(&pop_nanos, 0.50),
        pop_p95: percentile_ns(&pop_nanos, 0.95),
        pop_p99: percentile_ns(&pop_nanos, 0.99),
        pop_p999: percentile_ns(&pop_nanos, 0.999),
        pop_max: *pop_nanos.last().unwrap_or(&0),
    }
}

fn print_latency_header() {
    println!(
        "  {:<11} | {:>6} {:>6} {:>6} {:>7} {:>7} | {:>6} {:>6} {:>6} {:>7} {:>7}",
        "scenario",
        "push50", "push95", "push99", "push999", "pushMx",
        "pop50", "pop95", "pop99", "pop999", "popMx"
    );
    println!(
        "  {:<11} | {:>6} {:>6} {:>6} {:>7} {:>7} | {:>6} {:>6} {:>6} {:>7} {:>7}",
        "", "ns", "ns", "ns", "ns", "ns", "ns", "ns", "ns", "ns", "ns"
    );
}

fn print_latency_row(label: &str, stats: &LatencyStats) {
    println!(
        "  {:<11} | {:>6} {:>6} {:>6} {:>7} {:>7} | {:>6} {:>6} {:>6} {:>7} {:>7}",
        label,
        stats.push_p50, stats.push_p95, stats.push_p99, stats.push_p999, stats.push_max,
        stats.pop_p50, stats.pop_p95, stats.pop_p99, stats.pop_p999, stats.pop_max,
    );
}

fn run_latency_suite<Q>(label: &str)
where
    Q: BoundedQueue<usize> + 'static,
{
    println!("── {label} latency (nanoseconds, cap {LATENCY_CAPACITY}, {LATENCY_SAMPLES_PER_THREAD} samples/thread) ──");
    print_latency_header();
    for (p, c) in [(1usize, 1usize), (4, 4), (16, 16)] {
        let stats = run_latency_scenario::<Q>(p, c);
        let label = format!("{p:>2}P/{c:>2}C");
        print_latency_row(&label, &stats);
    }
    println!();
}

fn main() {
    let scenarios = scenarios();
    run_suite::<SafeQueue<Option<usize>>>("SafeQueue", &scenarios);
    run_suite::<HybridQueue<Option<usize>>>("HybridQueue", &scenarios);
    run_try_suite::<SafeQueue<Option<usize>>>("SafeQueue");
    run_try_suite::<HybridQueue<Option<usize>>>("HybridQueue");
    run_latency_suite::<SafeQueue<usize>>("SafeQueue");
    run_latency_suite::<HybridQueue<usize>>("HybridQueue");
}
