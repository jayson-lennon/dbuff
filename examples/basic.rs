use dbuff::*;
use std::time::Duration;

#[derive(Debug, Clone, Default)]
struct AppData {
    counter: i32,
}

#[derive(Debug, Clone, wherror::Error)]
#[error(debug)]
struct IncrError;

struct Increment;

#[async_trait::async_trait]
impl Command<Services> for Increment {
    type Output = i32;
    type Error = IncrError;

    async fn execute<F>(self, _: Services, on_complete: F) -> ControlFlow
    where
        F: OnComplete<Result<Self::Output, Self::Error>>,
    {
        on_complete.run(Ok(1));
        ControlFlow::Continue
    }
}

#[tokio::main]
async fn main() {
    let rt = tokio::runtime::Handle::current();
    let services = Services { rt: rt.clone() };
    let ctx = SystemCtx { services };

    let (domain, write_handle) =
        SharedDomainData::with_coalesce(AppData::default(), Duration::from_micros(500));
    tokio::spawn(write_handle.run());

    ctx.execute(
        Increment,
        domain.handler(|data, result| {
            if let Ok(val) = result {
                data.counter += val;
            }
        }),
    )
    .go();

    tokio::time::sleep(Duration::from_millis(10)).await;

    let guard = domain.read();
    assert_eq!(guard.counter, 1);
    println!("counter = {}", guard.counter);
}
