use dbuff::TaskPool;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() {
    let rt = tokio::runtime::Handle::current();

    let cancelled = Arc::new(AtomicBool::new(false));
    let cooperative_count = Arc::new(AtomicUsize::new(0));
    let stubborn_completed = Arc::new(AtomicBool::new(false));

    let pool: TaskPool<String, ()> = TaskPool::new(rt, |_, _| {});

    println!("=== Spawning tasks ===");

    for i in 0..3 {
        let cancelled = cancelled.clone();
        let count = cooperative_count.clone();
        pool.spawn(format!("cooperative-{i}"), move || {
            async move {
                loop {
                    if cancelled.load(Ordering::Relaxed) {
                        println!("  cooperative-{i}: observed cancellation, exiting");
                        count.fetch_add(1, Ordering::SeqCst);
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        });
    }

    let stubborn = stubborn_completed.clone();
    pool.spawn("stubborn".to_string(), move || {
        async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            stubborn.store(true, Ordering::SeqCst);
        }
    });

    tokio::time::sleep(Duration::from_millis(50)).await;
    println!("  3 cooperative + 1 stubborn task running");

    println!("\n=== Cancellation + shutdown ===");
    cancelled.store(true, Ordering::Relaxed);
    println!("  cancellation flag set");

    let shutdown_start = std::time::Instant::now();
    pool.shutdown(Duration::from_millis(200)).await;
    let elapsed = shutdown_start.elapsed();
    println!("  shutdown completed in {:?}", elapsed.as_millis());

    println!("\n=== Results ===");
    let coop = cooperative_count.load(Ordering::SeqCst);
    let stubborn = stubborn_completed.load(Ordering::SeqCst);
    println!("  cooperative tasks completed: {coop}/3");
    println!("  stubborn task completed: {stubborn}");

    assert_eq!(coop, 3, "all cooperative tasks should have exited cleanly");
    assert!(!stubborn, "stubborn task should have been force-aborted");
    assert!(
        elapsed.as_millis() < 500,
        "shutdown should be fast (cooperative tasks exit quickly)"
    );

    println!("\nAll examples passed!");
}
