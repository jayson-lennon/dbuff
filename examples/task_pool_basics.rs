use dbuff::{TaskPool, TaskStatus};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

async fn wait_until(
    tracker: &Arc<Mutex<HashMap<String, Vec<TaskStatus<String>>>>>,
    key: &str,
    predicate: impl Fn(&TaskStatus<String>) -> bool,
    timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if let Some(log) = tracker.lock().get(key) {
            if log.iter().any(|s| predicate(s)) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("timeout waiting for status transition on key '{key}'");
}

#[tokio::main]
async fn main() {
    let rt = tokio::runtime::Handle::current();

    let tracker: Arc<Mutex<HashMap<String, Vec<TaskStatus<String>>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let tracker_clone = tracker.clone();

    let pool: TaskPool<String, String> = TaskPool::new(rt, move |key: &String, status| {
        tracker_clone
            .lock()
            .entry(key.clone())
            .or_default()
            .push(status);
    });

    println!("=== Spawn a fast task ===");
    pool.spawn("greet".to_string(), || async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        "hello, world!".to_string()
    });
    wait_until(&tracker, "greet", |s| s.is_pending(), Duration::from_millis(100)).await;
    println!("  greet: pending");
    wait_until(&tracker, "greet", |s| s.is_resolved(), Duration::from_millis(200)).await;
    let greet_log = tracker.lock()["greet"].clone();
    let resolved = greet_log.iter().find(|s| s.is_resolved()).unwrap();
    println!("  greet: resolved ({:?})", resolved.resolved().unwrap());

    println!("\n=== Abort a slow task ===");
    pool.spawn("slow".to_string(), || async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        "should not reach".to_string()
    });
    wait_until(&tracker, "slow", |s| s.is_pending(), Duration::from_millis(100)).await;
    println!("  slow: pending");
    let was_aborted = pool.abort(&"slow".to_string());
    assert!(was_aborted);
    wait_until(&tracker, "slow", |s| s.is_aborted(), Duration::from_millis(100)).await;
    println!("  slow: aborted");

    println!("\n=== Clone shares state ===");
    let pool2 = pool.clone();
    pool2.spawn("from_clone".to_string(), || async { "cloned!".to_string() });
    wait_until(&tracker, "from_clone", |s| s.is_resolved(), Duration::from_millis(200)).await;
    let clone_log = tracker.lock()["from_clone"].clone();
    let resolved = clone_log.iter().find(|s| s.is_resolved()).unwrap();
    println!("  from_clone: resolved ({:?})", resolved.resolved().unwrap());

    println!("\n=== Abort unknown key ===");
    let was_aborted = pool.abort(&"nonexistent".to_string());
    assert!(!was_aborted);
    println!("  nonexistent: abort returned false (expected)");

    println!("\n=== Graceful shutdown ===");
    pool.spawn("last".to_string(), || async {
        tokio::time::sleep(Duration::from_millis(10)).await;
        "last task".to_string()
    });
    tokio::time::sleep(Duration::from_millis(5)).await;
    pool.shutdown(Duration::from_secs(1)).await;
    println!("  shutdown complete");

    println!("\nAll examples passed!");
}
