use dbuff::*;
use std::collections::HashMap;
use std::time::Duration;

// --- Domain data: the shared state your app reads from ---
#[derive(Debug, Clone, Default)]
struct AppData {
    counter: i32,
    // T is i32 here, so TaskStatus<i32> can hold Resolved(42), Resolved(99), etc.
    task_statuses: HashMap<String, TaskStatus<i32>>,
}

#[tokio::main]
async fn main() {
    // --- Tokio runtime handle: lets the pool spawn tasks on this runtime ---
    let rt = tokio::runtime::Handle::current();

    // --- SharedDomainData: dbuff's coalesced state wrapper ---
    //     Wraps AppData so reads/writes are batched at 500µs intervals
    let (domain, wh) =
        SharedDomainData::with_coalesce(AppData::default(), Duration::from_micros(500));
    tokio::spawn(wh.run()); // starts the coalescing worker

    // --- Clone for the callback closure (moved into TaskPool) ---
    let domain_for_pool = domain.clone();

    // --- TaskPool<String, i32> ---
    //   K = String  → task identifier (e.g. "compute", "slow", "alpha")
    //   T = i32    → what the async closure returns (e.g. 42, 99)
    //
    // The callback fires on every status transition:
    //   TaskStatus::Pending          → task started
    //   TaskStatus::Resolved(42)     → task finished, returned 42
    //   TaskStatus::Error(...)       → task panicked/errored
    //   TaskStatus::Aborted          → task was cancelled
    let pool: TaskPool<String, i32> = TaskPool::new(rt, move |key: &String, status| {
        //   ^^^ key is a reference to the K you passed to spawn()
        //                     ^^^^^^ status is TaskStatus<T> = TaskStatus<i32>
        let key = key.clone();
        domain_for_pool.modify(move |d: &mut AppData| {
            // Store the status into shared state so the UI can read it
            d.task_statuses.insert(key, status);
        });
    });

    // --- Spawning tasks ---
    // key = "compute" (K), closure returns 42 (T = i32)
    pool.spawn("compute".to_string(), || async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        42  // ← this becomes TaskStatus::Resolved(42) in the callback
    });

    // --- Reading results from shared state ---
    let snap = domain.read(); // snapshot of AppData
    match snap.task_statuses.get("compute") {
        Some(TaskStatus::Pending) => println!("still running..."),
        Some(TaskStatus::Idle) => println!("idle"),
        Some(TaskStatus::Resolved(v)) => println!("done: {v}"), // v: &i32 = 42
        Some(TaskStatus::Aborted) => println!("cancelled"),
        Some(TaskStatus::Error(e)) => println!("failed: {e}"),
        None => println!("never spawned"),
    }

    // --- Re-spawning the same key auto-aborts the previous task ---
    pool.spawn("compute".to_string(), || async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        99  // ← new result, old task was cancelled
    });

    // --- Different keys run independently ---
    pool.spawn("alpha".to_string(), || async { 1 }); // key="alpha", returns 1
    pool.spawn("beta".to_string(), || async { 2 });  // key="beta",  returns 2

    // --- Abort a running task by key ---
    pool.abort(&"slow".to_string()); // returns true if it existed

    // --- Graceful shutdown (waits for tasks, force-aborts after timeout) ---
    pool.shutdown(Duration::from_secs(1)).await;
}
