use dbuff::*;
use kanal::{unbounded_async, AsyncReceiver, AsyncSender};
use std::time::Duration;

// --- TaskEvent: a typed message sent through the channel ---
// The on_status_change callback wraps each (key, status) pair into
// this struct before sending it. This gives consumers a clean API
// instead of working with raw tuples.
struct TaskEvent {
    key: String,
    status: TaskStatus<String>,
}

#[tokio::main]
async fn main() {
    // --- Tokio runtime handle: lets the pool spawn tasks on this runtime ---
    let rt = tokio::runtime::Handle::current();

    // --- Channel: callback pushes events here, main loop reads from here ---
    // kanal is an async channel — both send and recv are async-compatible.
    // We use unbounded() so the callback (which is sync) never blocks.
    let (tx, rx): (AsyncSender<TaskEvent>, AsyncReceiver<TaskEvent>) = unbounded_async();

    // --- TaskPool<String, String> ---
    //   K = String  → task identifier (e.g. "fetch-user", "fetch-config")
    //   T = String  → task result (e.g. a simulated API response body)
    //
    // Instead of writing into SharedDomainData, the callback sends a
    // typed event through the channel. This decouples the producer
    // (TaskPool) from the consumer (your event loop).
    //
    // Why use channels instead of SharedDomainData?
    //   - You want to process events in an async loop (e.g. forward to a websocket)
    //   - TaskPool lives in a different module than the consumer
    //   - You need to fan-out events to multiple listeners
    //   - You prefer push-based (channel) over pull-based (poll domain.read())
    let pool: TaskPool<String, String> = TaskPool::new(rt, move |key: &String, status| {
        //   ^^^ key is a reference to the K you passed to spawn()
        //                     ^^^^^^ status is TaskStatus<T> = TaskStatus<String>
        let _ = tx.send(TaskEvent {
            key: key.clone(),
            status,
        });
        // Note: we ignore send errors. If the receiver is dropped,
        // events are silently discarded. Use tx.send()? if you want
        // to propagate errors (but the callback can't return Result).
    });

    // --- Spawn tasks under different keys ---
    // Each task simulates fetching some data and returning a string result.
    println!("=== Spawning tasks ===");

    pool.spawn("fetch-user".to_string(), || {
        async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            "Alice (age 30, role=admin)".to_string()
            // ← becomes TaskEvent { key: "fetch-user", status: Resolved("Alice ...") }
        }
    });

    pool.spawn("fetch-config".to_string(), || {
        async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            "debug=true, cache_ttl=300".to_string()
            // ← becomes TaskEvent { key: "fetch-config", status: Resolved("debug=true...") }
        }
    });

    pool.spawn("fetch-stats".to_string(), || {
        async {
            tokio::time::sleep(Duration::from_millis(70)).await;
            "requests=1423, errors=3".to_string()
            // ← becomes TaskEvent { key: "fetch-stats", status: Resolved("requests=1423...") }
        }
    });

    // --- Spawn a slow task that we'll abort ---
    pool.spawn("slow-query".to_string(), || {
        async {
            tokio::time::sleep(Duration::from_secs(10)).await;
            "this should never arrive".to_string()
        }
    });

    // --- Event loop: receive and process events from the channel ---
    // Each task produces exactly 2 events: Pending (on spawn) then
    // Resolved/Aborted/Error (on completion).
    println!("\n=== Event loop ===");
    let mut event_count = 0;
    let mut resolved_count = 0;

    // We expect 8 events total:
    //   4 × Pending  (one per spawn)
    //   3 × Resolved (fetch-user, fetch-config, fetch-stats)
    //   1 × Aborted  (slow-query — we abort it below)
    while event_count < 8 {
        match rx.recv().await {
            Ok(event) => {
                event_count += 1;
                match event.status {
                    TaskStatus::Idle => {
                        println!("  [{}] {}: idle", event_count, event.key);
                    }
                    TaskStatus::Pending => {
                        println!("  [{}] {}: started...", event_count, event.key);
                    }
                    TaskStatus::Resolved(ref result) => {
                        resolved_count += 1;
                        println!("  [{}] {}: done → \"{}\"", event_count, event.key, result);
                    }
                    TaskStatus::Aborted => {
                        println!("  [{}] {}: cancelled", event_count, event.key);
                    }
                    TaskStatus::Error(ref e) => {
                        println!("  [{}] {}: failed → {}", event_count, event.key, e);
                    }
                }
            }
            Err(_) => {
                println!("  channel closed");
                break;
            }
        }
    }

    // --- Abort the slow task before it finishes ---
    // We already received its Pending event above. Calling abort()
    // will cancel it and fire one more Aborted event through the channel.
    println!("\n=== Aborting slow-query ===");
    let was_running = pool.abort(&"slow-query".to_string());
    println!("  abort returned: {was_running} (true = task was found and cancelled)");

    // Drain the Aborted event
    if let Ok(event) = rx.recv().await {
        println!("  received: {} → {:?}", event.key, event.status);
    }

    // --- Verify results ---
    println!("\n=== Summary ===");
    println!("  total events: {event_count}");
    println!("  resolved tasks: {resolved_count}");
    assert_eq!(resolved_count, 3, "exactly 3 tasks should have resolved");
    assert_eq!(event_count, 8, "should have received all 8 events (4 pending + 3 resolved + 1 aborted)");

    // --- Graceful shutdown ---
    println!("\n=== Shutting down ===");
    pool.shutdown(Duration::from_secs(1)).await;
    println!("  shutdown complete");

    println!("\nAll examples passed!");
}
