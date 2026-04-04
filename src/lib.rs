use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use kanal::{unbounded, Receiver, Sender};
use wherror::Error;

/// Signals whether a command chain should continue or abort.
///
/// Returned by [`Command::execute`]. [`ExecutionBuilder::go`] inspects
/// each command's result and short-circuits the chain on [`ControlFlow::Break`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlFlow {
    /// The command succeeded — proceed to the next command in the chain.
    Continue,
    /// The command failed — abort the remaining chain immediately.
    Break,
}

#[doc(hidden)]
#[derive(Debug, Clone, Error)]
#[error(debug)]
pub struct FooError;

#[doc(hidden)]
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
    /// The error type produced by this command on failure.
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
    /// Example field — replace with real domain state.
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

/// Handle to the write side of a [`SharedDomainData`] double buffer.
///
/// Returned by [`SharedDomainData::new`] or [`SharedDomainData::with_coalesce`].
/// Must be spawned as a tokio task via [`run`](DomainWriteHandle::run) at startup
/// to process pending updates.
///
/// The write task exits automatically when all [`SharedDomainData`] clones are
/// dropped (the underlying channel closes).
///
/// # Batching
///
/// Updates are coalesced into batches to minimize cloning and `ArcSwap` store
/// operations. After the first update arrives, the task drains any
/// immediately-available updates, waits for the configured coalesce interval,
/// drains again, then applies the entire batch in a single clone → apply → store
/// cycle.
pub struct DomainWriteHandle<D> {
    swap: Arc<ArcSwap<D>>,
    rx: Receiver<Box<dyn FnOnce(&mut D) + Send>>,
    coalesce_interval: Duration,
}

impl<D: Clone + Send + 'static> DomainWriteHandle<D> {
    /// Run the write loop until the channel closes.
    ///
    /// Spawn this as a tokio task: `tokio::spawn(write_handle.run())`.
    ///
    /// Each iteration:
    /// 1. Awaits the first pending update (blocks).
    /// 2. Drains all immediately-available updates (non-blocking).
    /// 3. Sleeps for the [`coalesce_interval`](SharedDomainData::with_coalesce).
    /// 4. Drains again for any stragglers.
    /// 5. Clones the current data **once**, applies all closures, stores **once**.
    ///
    /// The loop exits when all [`SharedDomainData`] senders are dropped.
    pub async fn run(self) {
        loop {
            let first = match self.rx.as_async().recv().await {
                Ok(update) => update,
                Err(_) => return,
            };

            let mut batch: Vec<Box<dyn FnOnce(&mut D) + Send>> = vec![first];

            while let Ok(Some(update)) = self.rx.try_recv() {
                batch.push(update);
            }

            tokio::time::sleep(self.coalesce_interval).await;

            while let Ok(Some(update)) = self.rx.try_recv() {
                batch.push(update);
            }

            let current = self.swap.load();
            let mut new_data = (**current).clone();
            drop(current);
            for update in batch {
                update(&mut new_data);
            }
            self.swap.store(Arc::new(new_data));
        }
    }
}

/// Lock-free, double-buffered shared state with batched writes.
///
/// Reads via [`read`](SharedDomainData::read) are instantaneous — they return
/// a guard that dereferences to `&D` without acquiring any lock.
///
/// Writes go through an unbounded channel to a dedicated async task
/// ([`DomainWriteHandle`]) that batches and applies them. This means
/// [`modify`](SharedDomainData::modify), [`handler`](SharedDomainData::handler),
/// and [`handler_noop`](SharedDomainData::handler_noop) are non-blocking and
/// safe to call from sync contexts.
///
/// # Type parameters
///
/// - `D`: The domain data type. Must be `Clone` (the write task clones before
///   applying updates) and `Send + 'static` (sent across the channel).
///
/// # Example
///
/// ```
/// use dbuff::*;
/// use std::time::Duration;
///
/// #[derive(Clone, Default)]
/// struct MyData { count: i32 }
///
/// # async fn example() {
/// let (domain, write_handle) = SharedDomainData::new(MyData::default());
/// tokio::spawn(write_handle.run());
///
/// domain.modify(|data| data.count += 1);
///
/// tokio::time::sleep(Duration::from_millis(1)).await;
/// assert_eq!(domain.read().count, 1);
/// # }
/// ```
pub struct SharedDomainData<D> {
    swap: Arc<ArcSwap<D>>,
    write_tx: Sender<Box<dyn FnOnce(&mut D) + Send>>,
}

impl<D: Clone> Clone for SharedDomainData<D> {
    fn clone(&self) -> Self {
        Self {
            swap: self.swap.clone(),
            write_tx: self.write_tx.clone(),
        }
    }
}

impl<D: Clone + Send + 'static> SharedDomainData<D> {
    /// Create a new shared data instance with the default 500µs coalesce interval.
    ///
    /// Returns the data handle and a [`DomainWriteHandle`] that must be spawned
    /// as a tokio task. See [`with_coalesce`](Self::with_coalesce) for a
    /// configurable interval.
    pub fn new(initial: D) -> (Self, DomainWriteHandle<D>) {
        Self::with_coalesce(initial, Duration::from_micros(500))
    }

    /// Create a new shared data instance with a custom coalesce interval.
    ///
    /// `coalesce_interval` controls how long the write task waits after the
    /// first update arrives before applying the batch. Shorter intervals
    /// reduce latency; longer intervals improve throughput by coalescing
    /// more updates into a single clone+store cycle.
    ///
    /// Returns the data handle and a [`DomainWriteHandle`] that must be spawned
    /// as a tokio task.
    pub fn with_coalesce(
        initial: D,
        coalesce_interval: Duration,
    ) -> (Self, DomainWriteHandle<D>) {
        let (tx, rx) = unbounded();
        let swap = Arc::new(ArcSwap::from_pointee(initial));
        (
            Self {
                swap: swap.clone(),
                write_tx: tx,
            },
            DomainWriteHandle {
                swap,
                rx,
                coalesce_interval,
            },
        )
    }

    /// Read the current snapshot of domain data.
    ///
    /// Returns an [`arc_swap::Guard`] that dereferences to `&D`. The guard
    /// is valid until the next write is applied. Reads are lock-free.
    pub fn read(&self) -> arc_swap::Guard<Arc<D>> {
        self.swap.load()
    }

    /// Enqueue an arbitrary mutation to be applied by the write task.
    ///
    /// The closure `f` receives `&mut D` and is executed asynchronously on the
    /// write task. This method is non-blocking — it sends the closure over
    /// the channel and returns immediately.
    ///
    /// The mutation will be batched with other pending updates within the
    /// coalesce window.
    pub fn modify(&self, f: impl FnOnce(&mut D) + Send + 'static) {
        let _ = self.write_tx.send(Box::new(f));
    }

    pub fn handler<T>(
        &self,
        setter: impl Fn(&mut D, T) + Send + Sync + 'static,
    ) -> DomainHandler<D, T> {
        DomainHandler {
            write_tx: self.write_tx.clone(),
            setter: Arc::new(setter),
        }
    }

    pub fn handler_noop<T>(&self) -> DomainHandler<D, T>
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
pub struct DomainHandler<D, T> {
    write_tx: Sender<Box<dyn FnOnce(&mut D) + Send>>,
    setter: Arc<dyn Fn(&mut D, T) + Send + Sync>,
}

impl<D, T> Clone for DomainHandler<D, T> {
    fn clone(&self) -> Self {
        Self {
            write_tx: self.write_tx.clone(),
            setter: self.setter.clone(),
        }
    }
}

impl<D: Send + 'static, T: Send + 'static> OnComplete<T> for DomainHandler<D, T> {
    fn run(self, value: T) {
        let setter = self.setter;
        let update: Box<dyn FnOnce(&mut D) + Send> = Box::new(move |data: &mut D| {
            setter(data, value);
        });
        let _ = self.write_tx.send(update);
    }
}

#[doc(hidden)]
fn example_usage() {
    let rt = tokio::runtime::Builder::new_multi_thread().build().unwrap();
    let services = Services {
        rt: rt.handle().clone(),
    };
    let ctx = SystemCtx { services };
    let (domain, write_handle) = SharedDomainData::with_coalesce(
        DomainData::default(),
        Duration::from_micros(500),
    );
    rt.spawn(write_handle.run());

    let handler = domain.handler(|data, result: Result<i32, FooError>| {
        if let Ok(output) = result {
            data.foo_field += output;
        }
    });

    ctx.execute(Foo, handler);
}
