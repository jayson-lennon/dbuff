use std::future::Future;
use std::sync::Arc;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use kanal::{unbounded, Receiver, Sender};
use wherror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlFlow {
    Continue,
    Break,
}

#[derive(Debug, Clone, Error)]
#[error(debug)]
pub struct FooError;

struct Foo;

#[async_trait]
impl Command<Services> for Foo {
    type Output = i32;
    type Error = FooError;

    /// Execute the command with the given services and reply handle.
    async fn execute<F>(self, _: Services, on_complete: F) -> ControlFlow
    where
        F: OnComplete<Result<Self::Output, Self::Error>>,
    {
        let i = 42;
        on_complete.run(Ok(i));
        ControlFlow::Continue
    }
}

#[derive(Debug, Clone)]
pub struct Services {
    /// Handle to the async runtime for spawning tasks.
    pub rt: tokio::runtime::Handle,
}

/// A domain command that can be executed asynchronously.
///
/// Each command specifies its own output type and receives a [`OnComplete`] handle
/// to process the result (ie: apply it to some state or send something via channel).
#[async_trait]
pub trait Command<S>: Send {
    /// The type of value produced by this command.
    type Output: Send + Sync + 'static;
    type Error: Send + Sync + 'static;

    /// Execute the command with the given services and reply handle.
    async fn execute<F>(self, services: S, on_complete: F) -> ControlFlow
    where
        F: OnComplete<Result<Self::Output, Self::Error>>;
}

/// Run this after command execution completes.
pub trait OnComplete<T>: Send {
    /// `value` is the output of the command.
    fn run(self, value: T);
}

/// Single source of truth for data shared between core and TUI.
///
/// This is a double-buffered _snapshot_ of domain data.
///
/// # Development Notes
///
/// All entries should be semantically immutable (ie: use `rpds` crate).
#[derive(Clone, Default, Debug)]
pub struct DomainData {
    pub foo_field: i32,
}

/// Application-wide context holding services and configuration.
#[derive(Debug)]
pub struct SystemCtx {
    /// Application service container.
    pub services: Services,
}

impl SystemCtx {
    /// Begin a chained command execution.
    ///
    /// Returns an [`ExecutionBuilder`] that can be used to chain additional
    /// commands via [`then`](ExecutionBuilder::then). Call [`go`](ExecutionBuilder::go)
    /// to spawn the entire chain on the tokio runtime.
    ///
    /// Commands in the chain execute sequentially — each completes before
    /// the next begins.
    pub fn execute<C, F>(&self, cmd: C, on_complete: F) -> ExecutionBuilder
    where
        C: Command<Services> + 'static,
        F: OnComplete<Result<C::Output, C::Error>> + Send + 'static,
    {
        let services = self.services.clone();
        let fut = async move { cmd.execute(services, on_complete).await };
        ExecutionBuilder {
            tasks: vec![Box::pin(fut)],
            services: self.services.clone(),
        }
    }
}

/// A builder for chaining sequential async command executions.
///
/// Each command added via [`SystemCtx::execute`] or [`then`](ExecutionBuilder::then)
/// is queued and executed in order when [`go`](ExecutionBuilder::go) is called.
/// Commands within a chain are guaranteed to run one after another,
/// with each completing before the next begins.
pub struct ExecutionBuilder {
    tasks: Vec<std::pin::Pin<Box<dyn Future<Output = ControlFlow> + Send>>>,
    services: Services,
}

impl ExecutionBuilder {
    /// Append a command to the execution chain.
    ///
    /// The command will execute after all previously added commands
    /// have completed.
    #[must_use = "the builder must be consumed with `.go()` to spawn execution"]
    pub fn then<C, F>(mut self, cmd: C, on_complete: F) -> Self
    where
        C: Command<Services> + 'static,
        F: OnComplete<Result<C::Output, C::Error>> + Send + 'static,
    {
        let services = self.services.clone();
        let fut = async move { cmd.execute(services, on_complete).await };
        self.tasks.push(Box::pin(fut));
        self
    }

    /// Spawn all chained commands as a single sequential task on the tokio runtime.
    ///
    /// Each command completes before the next one begins.
    /// Returns a [`JoinHandle`](tokio::task::JoinHandle) that resolves to the final
    /// [`ControlFlow`] — [`Break`](ControlFlow::Break) if any command short-circuited,
    /// otherwise [`Continue`](ControlFlow::Continue).
    pub fn go(self) -> tokio::task::JoinHandle<ControlFlow> {
        self.services.rt.spawn(async move {
            for task in self.tasks {
                if task.await == ControlFlow::Break {
                    return ControlFlow::Break;
                }
            }
            ControlFlow::Continue
        })
    }
}

/// Error type for system context initialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error(debug)]
pub struct SystemCtxError;

type DomainUpdate = Box<dyn FnOnce(&mut DomainData) + Send>;

pub struct DomainWriteHandle {
    swap: Arc<ArcSwap<DomainData>>,
    rx: Receiver<DomainUpdate>,
}

impl DomainWriteHandle {
    pub async fn run(self) {
        let rx = self.rx.as_async();
        while let Ok(update) = rx.recv().await {
            let current = self.swap.load();
            let mut new_data = (**current).clone();
            update(&mut new_data);
            drop(current);
            self.swap.store(Arc::new(new_data));
        }
    }
}

pub struct SharedDomainData {
    swap: Arc<ArcSwap<DomainData>>,
    write_tx: Sender<DomainUpdate>,
}

impl Clone for SharedDomainData {
    fn clone(&self) -> Self {
        Self {
            swap: self.swap.clone(),
            write_tx: self.write_tx.clone(),
        }
    }
}

impl SharedDomainData {
    pub fn new(initial: DomainData) -> (Self, DomainWriteHandle) {
        let (tx, rx) = unbounded();
        let swap = Arc::new(ArcSwap::from_pointee(initial));
        (
            Self {
                swap: swap.clone(),
                write_tx: tx,
            },
            DomainWriteHandle { swap, rx },
        )
    }

    pub fn read(&self) -> arc_swap::Guard<Arc<DomainData>> {
        self.swap.load()
    }

    pub fn modify(&self, f: impl FnOnce(&mut DomainData) + Send + 'static) {
        let _ = self.write_tx.send(Box::new(f));
    }

    /// Creates a [`DomainHandler<T>`] that writes back into domain data via `setter`.
    pub fn handler<T>(
        &self,
        setter: impl Fn(&mut DomainData, T) + Send + Sync + 'static,
    ) -> DomainHandler<T> {
        DomainHandler {
            write_tx: self.write_tx.clone(),
            setter: Arc::new(setter),
        }
    }

    /// Creates a noop handler that discards the value on completion.
    pub fn handler_noop<T>(&self) -> DomainHandler<T>
    where
        T: Send + 'static,
    {
        self.handler(|_, _| {})
    }
}

/// A handle that writes results back into [`SharedDomainData`].
///
/// Holds a reference to the shared data and a setter closure that determines
/// which field receives the completed value.
pub struct DomainHandler<T> {
    write_tx: Sender<DomainUpdate>,
    setter: Arc<dyn Fn(&mut DomainData, T) + Send + Sync>,
}

impl<T> Clone for DomainHandler<T> {
    fn clone(&self) -> Self {
        Self {
            write_tx: self.write_tx.clone(),
            setter: self.setter.clone(),
        }
    }
}

impl<T: Send + 'static> OnComplete<T> for DomainHandler<T> {
    fn run(self, value: T) {
        let setter = self.setter;
        let update: DomainUpdate = Box::new(move |data: &mut DomainData| {
            setter(data, value);
        });
        let _ = self.write_tx.send(update);
    }
}

fn example_usage() {
    let rt = tokio::runtime::Builder::new_multi_thread().build().unwrap();
    let services = Services {
        rt: rt.handle().clone(),
    };
    let ctx = SystemCtx { services };
    let (domain, write_handle) = SharedDomainData::new(DomainData::default());
    rt.spawn(write_handle.run());

    let handler = domain.handler(|data, result: Result<i32, FooError>| {
        if let Ok(output) = result {
            data.foo_field += output;
        }
    });

    ctx.execute(Foo, handler);
}
