use dbuff::TaskPool;
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let rt = tokio::runtime::Handle::current();

    let (tx, rx) = kanal::unbounded::<usize>();

    let pool: TaskPool<String, ()> = TaskPool::new(rt, |_, _| {});

    println!("=== Debounce: 5 rapid mutations ===");
    let start = Instant::now();

    for i in 0..5 {
        let tx = tx.clone();
        pool.spawn("save_debounce".to_string(), move || {
            async move {
                tokio::time::sleep(Duration::from_millis(200)).await;
                let _ = tx.send(i);
            }
        });
        println!("  mutation {i} at {:?}ms", start.elapsed().as_millis());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let result = rx.recv().unwrap();
    let elapsed = start.elapsed();
    println!("\n  received: mutation {result} at {:?}ms", elapsed.as_millis());

    assert_eq!(result, 4);
    assert!(elapsed.as_millis() >= 350);
    println!("  only the last mutation was saved (expected)");

    let extra = rx.try_recv();
    assert_eq!(extra, Ok(None));
    println!("  no extra messages (previous spawns were aborted)");

    println!("\nAll examples passed!");
}
