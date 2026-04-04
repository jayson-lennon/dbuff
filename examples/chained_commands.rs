use dbuff::*;
use std::time::Duration;

#[derive(Debug, Clone, Default)]
struct AppData {
    total: i32,
    log: Vec<String>,
}

#[derive(Debug, Clone, wherror::Error)]
#[error(debug)]
struct CmdError;

struct Add(i32);

#[async_trait::async_trait]
impl Command<Services> for Add {
    type Output = i32;
    type Error = CmdError;

    async fn execute<F>(self, _: Services, on_complete: F) -> ControlFlow
    where
        F: OnComplete<Result<Self::Output, Self::Error>>,
    {
        on_complete.run(Ok(self.0));
        ControlFlow::Continue
    }
}

struct Log(String);

#[async_trait::async_trait]
impl Command<Services> for Log {
    type Output = String;
    type Error = CmdError;

    async fn execute<F>(self, _: Services, on_complete: F) -> ControlFlow
    where
        F: OnComplete<Result<Self::Output, Self::Error>>,
    {
        on_complete.run(Ok(self.0));
        ControlFlow::Continue
    }
}

#[tokio::main]
async fn main() {
    let rt = tokio::runtime::Handle::current();
    let services = Services { rt: rt.clone() };
    let ctx = SystemCtx { services };

    let (domain, write_handle) = SharedDomainData::with_coalesce(
        AppData::default(),
        Duration::from_millis(1),
    );
    tokio::spawn(write_handle.run());

    let add_handler = domain.handler(|data, result: Result<i32, CmdError>| {
        if let Ok(val) = result {
            data.total += val;
        }
    });

    let log_handler = domain.handler(|data, result: Result<String, CmdError>| {
        if let Ok(msg) = result {
            data.log.push(msg);
        }
    });

    // Chain: Add(10) → Add(20) → Log("done") → Add(5)
    // All four updates arrive within the coalesce window → single batch
    let handle = ctx
        .execute(Add(10), add_handler.clone())
        .then(Add(20), add_handler.clone())
        .then(Log("done".into()), log_handler)
        .then(Add(5), add_handler)
        .go();

    let flow = handle.await.unwrap();
    assert_eq!(flow, ControlFlow::Continue);

    tokio::time::sleep(Duration::from_millis(10)).await;

    let guard = domain.read();
    assert_eq!(guard.total, 35);
    assert_eq!(guard.log, vec!["done"]);
    println!("total = {}, log = {:?}", guard.total, guard.log);
}
