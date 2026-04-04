use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use kanal::{Receiver, Sender, unbounded};
use wherror::Error;

#[cfg(feature = "error-stack")]
use error_stack::Report;

/// A type-erased error that implements [`std::error::Error`].
///
/// Used as the context type for [`error_stack::Report`] in the
/// [`on_error`](DomainExecutor::on_error) handler when the `error-stack`
/// feature is enabled. Wraps `Box<dyn Error + Send + Sync>` to allow
/// any command error to be captured in a `Report` with full stack traces.
#[cfg(feature = "error-stack")]
pub struct BoxError(pub Box<dyn std::error::Error + Send + Sync>);

#[cfg(feature = "error-stack")]
impl std::fmt::Display for BoxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(feature = "error-stack")]
impl std::fmt::Debug for BoxError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(feature = "error-stack")]
impl std::error::Error for BoxError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

/// Signals whether a command chain should continue or abort.
///
/// The framework automatically maps `Ok` from [`Command::execute`] to
/// [`Continue`](ControlFlow::Continue) and `Err` to [`Break`](ControlFlow::Break).
/// [`ExecutionBuilder::go`] and [`DomainChain::go`] inspect each command's result
/// and short-circuit the chain on [`Break`](ControlFlow::Break).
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

    async fn execute(self, _: Services) -> Result<Self::Output, Self::Error> {
        Ok(42)
    }
}

#[derive(Debug, Clone)]
pub struct Services {
    /// Handle to the async runtime for spawning tasks.
    pub rt: tokio::runtime::Handle,
}

/// A domain command that can be executed asynchronously.
///
/// Implementors return [`Result<Self::Output, Self::Error>`]. The framework
/// automatically invokes the [`OnComplete`] callback and maps `Ok` to
/// [`ControlFlow::Continue`] / `Err` to [`ControlFlow::Break`].
#[async_trait]
pub trait Command<S>: Send {
    /// The type of value produced by this command.
    type Output: Send + Sync + 'static;
    /// The error type produced by this command on failure.
    type Error: Send + Sync + 'static;

    /// Execute the command with the given services.
    ///
    /// Return `Ok(output)` on success or `Err(e)` on failure.
    /// The framework handles calling the [`OnComplete`] callback and
    /// converting the result into [`ControlFlow`].
    async fn execute(self, services: S) -> Result<Self::Output, Self::Error>;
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
    /// Begin a chained command execution (low-level API).
    ///
    /// Returns an [`ExecutionBuilder`] that can be used to chain additional
    /// commands via [`then`](ExecutionBuilder::then). Call [`go`](ExecutionBuilder::go)
    /// to spawn the entire chain on the tokio runtime.
    ///
    /// Commands in the chain execute sequentially — each completes before
    /// the next begins.
    ///
    /// For a more ergonomic API, see [`SharedDomainData::bind`].
    pub fn execute<C, F>(&self, cmd: C, on_complete: F) -> ExecutionBuilder
    where
        C: Command<Services> + 'static,
        F: OnComplete<Result<C::Output, C::Error>> + Send + 'static,
    {
        let services = self.services.clone();
        let fut = async move {
            let result = cmd.execute(services).await;
            let flow = if result.is_ok() {
                ControlFlow::Continue
            } else {
                ControlFlow::Break
            };
            on_complete.run(result);
            flow
        };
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
        let fut = async move {
            let result = cmd.execute(services).await;
            let flow = if result.is_ok() {
                ControlFlow::Continue
            } else {
                ControlFlow::Break
            };
            on_complete.run(result);
            flow
        };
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

/// A domain-bound executor for chaining commands with ergonomic setters.
///
/// Created via [`SharedDomainData::bind`]. Add commands with [`exec`](DomainExecutor::exec)
/// or [`exec_discard`](DomainExecutor::exec_discard) to produce a [`DomainChain`], then
/// extend it with more [`exec`](DomainChain::exec), [`then`](DomainChain::then), or
/// [`exec_discard`](DomainChain::exec_discard) calls. Finish with [`go`](DomainChain::go)
/// to spawn the entire chain as a single sequential task.
///
/// # Execution model
///
/// All commands in a chain execute **sequentially** — each command completes fully
/// before the next one begins. The chain is composed into a single async future,
/// so there is no parallelism between commands within the same chain.
///
/// # Building chains
///
/// ```ignore
/// // Start a chain
/// domain.bind(&ctx)
///     // Add commands — each runs after the previous completes
///     .exec(FetchUser(1), |d, user: &User| d.current_user = user.clone())
///     .then(|user: &User| FetchPosts(user.id), |d, posts: &Vec<Post>| d.posts = posts.clone())
///     .exec_discard(Log("done".into()))
///     // Spawn the entire chain as one sequential task
///     .go();
/// ```
///
/// # Type parameters
///
/// - `D`: The domain data type.
pub struct DomainExecutor<D> {
    domain: SharedDomainData<D>,
    services: Services,
    #[cfg(feature = "error-stack")]
    error_handler: Option<Arc<dyn Fn(Report<BoxError>, &mut D) + Send + Sync>>,
    #[cfg(not(feature = "error-stack"))]
    error_handler: Option<Arc<dyn Fn(Box<dyn std::error::Error + Send + Sync>, &mut D) + Send + Sync>>,
}

impl<D: Clone + Send + Sync + 'static> DomainExecutor<D> {
    /// Set a chain-level error callback.
    ///
    /// When any command in the chain returns `Err`, this callback is invoked
    /// with the error report and a mutable reference to the domain data.
    /// The callback runs on the write task via [`SharedDomainData::modify`].
    #[cfg(feature = "error-stack")]
    pub fn on_error(
        mut self,
        f: impl Fn(Report<BoxError>, &mut D) + Send + Sync + 'static,
    ) -> Self {
        self.error_handler = Some(Arc::new(f));
        self
    }

    /// Set a chain-level error callback.
    ///
    /// When any command in the chain returns `Err`, this callback is invoked
    /// with the boxed error and a mutable reference to the domain data.
    /// The callback runs on the write task via [`SharedDomainData::modify`].
    #[cfg(not(feature = "error-stack"))]
    pub fn on_error(
        mut self,
        f: impl Fn(Box<dyn std::error::Error + Send + Sync>, &mut D) + Send + Sync + 'static,
    ) -> Self {
        self.error_handler = Some(Arc::new(f));
        self
    }

    /// Execute a command and apply its output to domain state.
    ///
    /// This command runs **after** the previous command in the chain completes.
    /// The previous command's output is **dropped** — this command runs independently.
    /// If you need the previous output, use [`then`](DomainChain::then) instead.
    ///
    /// The `setter` receives `&C::Output` (by reference) and is called on success
    /// to update domain state. On error, the [`on_error`](Self::on_error) callback
    /// is invoked (if set) and the chain short-circuits (remaining commands are skipped).
    ///
    /// Returns a [`DomainChain`] that can be extended with more commands.
    pub fn exec<C>(
        self,
        cmd: C,
        setter: impl Fn(&mut D, &C::Output) + Send + Sync + 'static,
    ) -> DomainChain<D, C::Output>
    where
        C: Command<Services> + 'static,
        C::Output: Clone + Send + 'static,
        C::Error: std::error::Error + Send + Sync + 'static,
    {
        let domain = self.domain.clone();
        let services = self.services.clone();
        let err_handler = self.error_handler.clone();
        let setter = Arc::new(setter);

        let future: std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<C::Output>> + Send + 'static>,
        > = Box::pin(async move {
            match cmd.execute(services).await {
                Ok(output) => {
                    let setter = setter;
                    let output_for_setter = output.clone();
                    domain.modify(move |d| setter(d, &output_for_setter));
                    Some(output)
                }
                Err(e) => {
                    if let Some(h) = &err_handler {
                        let h = h.clone();
                        #[cfg(feature = "error-stack")]
                        domain.modify(move |d| h(Report::new(BoxError(Box::new(e))), d));
                        #[cfg(not(feature = "error-stack"))]
                        domain.modify(move |d| h(Box::new(e), d));
                    }
                    None
                }
            }
        });

        DomainChain {
            future,
            domain: self.domain.clone(),
            services: self.services.clone(),
            error_handler: self.error_handler,
        }
    }

    /// Execute a command and discard its output.
    ///
    /// This command runs **after** the previous command in the chain completes.
    /// The output is thrown away — no setter is needed. Useful for fire-and-forget
    /// side effects (logging, notifications).
    ///
    /// Returns a [`DomainChain`] with output type `()` that can still be extended
    /// with more commands.
    pub fn exec_discard<C>(self, cmd: C) -> DomainChain<D, ()>
    where
        C: Command<Services> + 'static,
        C::Error: std::error::Error + Send + Sync + 'static,
    {
        let services = self.services.clone();
        let err_handler = self.error_handler.clone();
        let domain = self.domain.clone();

        let future: std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<()>> + Send + 'static>,
        > = Box::pin(async move {
            match cmd.execute(services).await {
                Ok(_) => Some(()),
                Err(e) => {
                    if let Some(h) = &err_handler {
                        let h = h.clone();
                        #[cfg(feature = "error-stack")]
                        domain.modify(move |d| h(Report::new(BoxError(Box::new(e))), d));
                        #[cfg(not(feature = "error-stack"))]
                        domain.modify(move |d| h(Box::new(e), d));
                    }
                    None
                }
            }
        });

        DomainChain {
            future,
            domain: self.domain.clone(),
            services: self.services.clone(),
            error_handler: self.error_handler,
        }
    }
}

/// A typed chain of sequential async command executions bound to a domain.
///
/// Created by [`DomainExecutor::exec`] or [`DomainExecutor::exec_discard`].
/// Extend the chain with [`exec`](DomainChain::exec), [`then`](DomainChain::then),
/// or [`exec_discard`](DomainChain::exec_discard). Finish with [`go`](DomainChain::go)
/// to spawn the entire chain.
///
/// Generic over `T` — the output type of the last executed command — which
/// enables type-safe inter-command data passing via [`then`](DomainChain::then).
///
/// # Execution model
///
/// All commands run **sequentially**: each completes fully before the next begins.
/// The chain is a single composed future — there is no parallelism within a chain.
/// If any command fails, the [`on_error`](DomainExecutor::on_error) callback is
/// invoked and remaining commands are skipped (short-circuit).
///
/// # Type parameters
///
/// - `D`: The domain data type.
/// - `T`: The output type of the last command in the chain.
pub struct DomainChain<D, T> {
    future: std::pin::Pin<Box<dyn std::future::Future<Output = Option<T>> + Send + 'static>>,
    domain: SharedDomainData<D>,
    services: Services,
    #[cfg(feature = "error-stack")]
    error_handler: Option<Arc<dyn Fn(Report<BoxError>, &mut D) + Send + Sync>>,
    #[cfg(not(feature = "error-stack"))]
    error_handler: Option<Arc<dyn Fn(Box<dyn std::error::Error + Send + Sync>, &mut D) + Send + Sync>>,
}

impl<D: Clone + Send + Sync + 'static, T: Send + 'static> DomainChain<D, T> {
    /// Execute a command independently, ignoring the previous output.
    ///
    /// This command runs **after** the previous command completes. The previous
    /// output is **dropped** — use [`then`](DomainChain::then) instead if you
    /// need to pass data forward.
    ///
    /// If the chain has already short-circuited (previous error), this command
    /// is skipped.
    pub fn exec<C>(
        self,
        cmd: C,
        setter: impl Fn(&mut D, &C::Output) + Send + Sync + 'static,
    ) -> DomainChain<D, C::Output>
    where
        C: Command<Services> + 'static,
        C::Output: Clone + Send + 'static,
        C::Error: std::error::Error + Send + Sync + 'static,
    {
        let domain = self.domain.clone();
        let services = self.services.clone();
        let err_handler = self.error_handler.clone();
        let setter = Arc::new(setter);

        let future: std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<C::Output>> + Send + 'static>,
        > = Box::pin(async move {
            if self.future.await.is_none() {
                return None;
            }
            match cmd.execute(services).await {
                Ok(output) => {
                    let setter = setter;
                    let output_for_setter = output.clone();
                    domain.modify(move |d| setter(d, &output_for_setter));
                    Some(output)
                }
                Err(e) => {
                    if let Some(h) = &err_handler {
                        let h = h.clone();
                        #[cfg(feature = "error-stack")]
                        domain.modify(move |d| h(Report::new(BoxError(Box::new(e))), d));
                        #[cfg(not(feature = "error-stack"))]
                        domain.modify(move |d| h(Box::new(e), d));
                    }
                    None
                }
            }
        });

        DomainChain {
            future,
            domain: self.domain.clone(),
            services: self.services.clone(),
            error_handler: self.error_handler,
        }
    }

    /// Execute a command and discard its output, ignoring the previous output.
    ///
    /// This command runs **after** the previous command completes. The output
    /// is thrown away — no setter is needed.
    ///
    /// Returns a chain with output type `()`.
    pub fn exec_discard<C>(self, cmd: C) -> DomainChain<D, ()>
    where
        C: Command<Services> + 'static,
        C::Error: std::error::Error + Send + Sync + 'static,
    {
        let services = self.services.clone();
        let err_handler = self.error_handler.clone();
        let domain = self.domain.clone();

        let future: std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<()>> + Send + 'static>,
        > = Box::pin(async move {
            if self.future.await.is_none() {
                return None;
            }
            match cmd.execute(services).await {
                Ok(_) => Some(()),
                Err(e) => {
                    if let Some(h) = &err_handler {
                        let h = h.clone();
                        #[cfg(feature = "error-stack")]
                        domain.modify(move |d| h(Report::new(BoxError(Box::new(e))), d));
                        #[cfg(not(feature = "error-stack"))]
                        domain.modify(move |d| h(Box::new(e), d));
                    }
                    None
                }
            }
        });

        DomainChain {
            future,
            domain: self.domain.clone(),
            services: self.services.clone(),
            error_handler: self.error_handler,
        }
    }

    /// Execute a command whose input depends on the previous command's output.
    ///
    /// This command runs **after** the previous command completes. The `factory`
    /// closure receives `&T` (the previous output) and returns the next command,
    /// enabling multi-step pipelines where each step feeds the next:
    ///
    /// ```ignore
    /// .exec(FetchUser(1), |d, id| d.user_id = *id)
    ///     .then(|id: &i32| FetchPosts(*id), |d, posts| d.posts = posts.clone())
    ///     .then(|posts: &Vec<Post| FetchComments(posts.len()), |d, n| d.comments = *n)
    /// ```
    ///
    /// If you don't need the previous output, use [`exec`](DomainChain::exec) instead.
    ///
    /// If the chain has already short-circuited (previous error), the factory
    /// is not called and the chain remains short-circuited.
    pub fn then<C, F>(
        self,
        factory: F,
        setter: impl Fn(&mut D, &C::Output) + Send + Sync + 'static,
    ) -> DomainChain<D, C::Output>
    where
        C: Command<Services> + 'static,
        C::Output: Clone + Send + 'static,
        C::Error: std::error::Error + Send + Sync + 'static,
        F: FnOnce(&T) -> C + Send + 'static,
    {
        let domain = self.domain.clone();
        let services = self.services.clone();
        let err_handler = self.error_handler.clone();
        let setter = Arc::new(setter);

        let future: std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<C::Output>> + Send + 'static>,
        > = Box::pin(async move {
            let prev = match self.future.await {
                Some(v) => v,
                None => return None,
            };
            let cmd = factory(&prev);
            match cmd.execute(services).await {
                Ok(output) => {
                    let setter = setter;
                    let output_for_setter = output.clone();
                    domain.modify(move |d| setter(d, &output_for_setter));
                    Some(output)
                }
                Err(e) => {
                    if let Some(h) = &err_handler {
                        let h = h.clone();
                        #[cfg(feature = "error-stack")]
                        domain.modify(move |d| h(Report::new(BoxError(Box::new(e))), d));
                        #[cfg(not(feature = "error-stack"))]
                        domain.modify(move |d| h(Box::new(e), d));
                    }
                    None
                }
            }
        });

        DomainChain {
            future,
            domain: self.domain.clone(),
            services: self.services.clone(),
            error_handler: self.error_handler,
        }
    }

    /// Spawn the entire chain as a single sequential task on the tokio runtime.
    ///
    /// Commands execute one at a time — each completes before the next begins.
    /// Returns a [`JoinHandle`](tokio::task::JoinHandle) that resolves to
    /// [`ControlFlow::Continue`] if all commands succeeded, or
    /// [`ControlFlow::Break`] if any command failed (short-circuit).
    #[must_use = "the chain must be consumed with `.go()` to spawn execution"]
    pub fn go(self) -> tokio::task::JoinHandle<ControlFlow> {
        self.services.rt.spawn(async move {
            if self.future.await.is_some() {
                ControlFlow::Continue
            } else {
                ControlFlow::Break
            }
        })
    }
}

macro_rules! impl_parallel {
    ($n:tt; $($cmd:ident, $setter:ident, $idx:tt),+ $(,)?) => {
        paste::paste! {
            #[allow(non_snake_case)]
            impl<D: Clone + Send + Sync + 'static> DomainExecutor<D> {
                pub fn [<exec_parallel_ $n>]<$($cmd, $setter),+>(
                    self,
                    $($cmd: ($cmd, $setter)),+
                ) -> DomainChain<D, ()>
                where
                    $($cmd: Command<Services> + 'static,)+
                    $($cmd::Output: Clone + Send + 'static,)+
                    $($cmd::Error: std::error::Error + Send + Sync + 'static,)+
                    $($setter: Fn(&mut D, &$cmd::Output) + Send + Sync + 'static,)+
                {
                    let domain = self.domain.clone();
                    let services = self.services.clone();
                    let err_handler = self.error_handler.clone();

                    $(
                        let ($cmd, $setter) = $cmd;
                        let $setter = Arc::new($setter);
                        let [<domain_ $idx>] = domain.clone();
                        let [<services_ $idx>] = services.clone();
                        let [<err_handler_ $idx>] = err_handler.clone();
                    )+

                    let future: std::pin::Pin<Box<dyn std::future::Future<Output = Option<()>> + Send + 'static>> =
                        Box::pin(async move {
                            let results = tokio::join!(
                                $(
                                    async move {
                                        match $cmd.execute([<services_ $idx>]).await {
                                            Ok(output) => {
                                                let o = output.clone();
                                                [<domain_ $idx>].modify(move |d| $setter(d, &o));
                                                true
                                            }
                                            Err(e) => {
                                                if let Some(h) = &[<err_handler_ $idx>] {
                                                    let h = h.clone();
                                                    #[cfg(feature = "error-stack")]
                                                    [<domain_ $idx>].modify(move |d| h(Report::new(BoxError(Box::new(e))), d));
                                                    #[cfg(not(feature = "error-stack"))]
                                                    [<domain_ $idx>].modify(move |d| h(Box::new(e), d));
                                                }
                                                false
                                            }
                                        }
                                    },
                                )+
                            );
                            if $(results.$idx)&&+ { Some(()) } else { None }
                        });

                    DomainChain {
                        future,
                        domain: self.domain.clone(),
                        services: self.services.clone(),
                        error_handler: self.error_handler,
                    }
                }
            }

            #[allow(non_snake_case)]
            impl<D: Clone + Send + Sync + 'static, T: Send + 'static> DomainChain<D, T> {
                pub fn [<exec_parallel_ $n>]<$($cmd, $setter),+>(
                    self,
                    $($cmd: ($cmd, $setter)),+
                ) -> DomainChain<D, ()>
                where
                    $($cmd: Command<Services> + 'static,)+
                    $($cmd::Output: Clone + Send + 'static,)+
                    $($cmd::Error: std::error::Error + Send + Sync + 'static,)+
                    $($setter: Fn(&mut D, &$cmd::Output) + Send + Sync + 'static,)+
                {
                    let domain = self.domain.clone();
                    let services = self.services.clone();
                    let err_handler = self.error_handler.clone();
                    let prev = self.future;

                    $(
                        let ($cmd, $setter) = $cmd;
                        let $setter = Arc::new($setter);
                        let [<domain_ $idx>] = domain.clone();
                        let [<services_ $idx>] = services.clone();
                        let [<err_handler_ $idx>] = err_handler.clone();
                    )+

                    let future: std::pin::Pin<Box<dyn std::future::Future<Output = Option<()>> + Send + 'static>> =
                        Box::pin(async move {
                            if prev.await.is_none() {
                                return None;
                            }
                            let results = tokio::join!(
                                $(
                                    async move {
                                        match $cmd.execute([<services_ $idx>]).await {
                                            Ok(output) => {
                                                let o = output.clone();
                                                [<domain_ $idx>].modify(move |d| $setter(d, &o));
                                                true
                                            }
                                            Err(e) => {
                                                if let Some(h) = &[<err_handler_ $idx>] {
                                                    let h = h.clone();
                                                    #[cfg(feature = "error-stack")]
                                                    [<domain_ $idx>].modify(move |d| h(Report::new(BoxError(Box::new(e))), d));
                                                    #[cfg(not(feature = "error-stack"))]
                                                    [<domain_ $idx>].modify(move |d| h(Box::new(e), d));
                                                }
                                                false
                                            }
                                        }
                                    },
                                )+
                            );
                            if $(results.$idx)&&+ { Some(()) } else { None }
                        });

                    DomainChain {
                        future,
                        domain: self.domain.clone(),
                        services: self.services.clone(),
                        error_handler: self.error_handler,
                    }
                }
            }

            #[allow(non_snake_case)]
            impl<D: Clone + Send + Sync + 'static> DomainExecutor<D> {
                pub fn [<exec_parallel_discard_ $n>]<$($cmd),+>(
                    self,
                    $($cmd: $cmd),+
                ) -> DomainChain<D, ()>
                where
                    $($cmd: Command<Services> + 'static,)+
                    $($cmd::Error: std::error::Error + Send + Sync + 'static,)+
                {
                    let domain = self.domain.clone();
                    let services = self.services.clone();
                    let err_handler = self.error_handler.clone();

                    $(
                        let [<domain_ $idx>] = domain.clone();
                        let [<services_ $idx>] = services.clone();
                        let [<err_handler_ $idx>] = err_handler.clone();
                    )+

                    let future: std::pin::Pin<Box<dyn std::future::Future<Output = Option<()>> + Send + 'static>> =
                        Box::pin(async move {
                            let results = tokio::join!(
                                $(
                                    async move {
                                        match $cmd.execute([<services_ $idx>]).await {
                                            Ok(_) => true,
                                            Err(e) => {
                                                if let Some(h) = &[<err_handler_ $idx>] {
                                                    let h = h.clone();
                                                    #[cfg(feature = "error-stack")]
                                                    [<domain_ $idx>].modify(move |d| h(Report::new(BoxError(Box::new(e))), d));
                                                    #[cfg(not(feature = "error-stack"))]
                                                    [<domain_ $idx>].modify(move |d| h(Box::new(e), d));
                                                }
                                                false
                                            }
                                        }
                                    },
                                )+
                            );
                            if $(results.$idx)&&+ { Some(()) } else { None }
                        });

                    DomainChain {
                        future,
                        domain: self.domain.clone(),
                        services: self.services.clone(),
                        error_handler: self.error_handler,
                    }
                }
            }

            #[allow(non_snake_case)]
            impl<D: Clone + Send + Sync + 'static, T: Send + 'static> DomainChain<D, T> {
                pub fn [<exec_parallel_discard_ $n>]<$($cmd),+>(
                    self,
                    $($cmd: $cmd),+
                ) -> DomainChain<D, ()>
                where
                    $($cmd: Command<Services> + 'static,)+
                    $($cmd::Error: std::error::Error + Send + Sync + 'static,)+
                {
                    let domain = self.domain.clone();
                    let services = self.services.clone();
                    let err_handler = self.error_handler.clone();
                    let prev = self.future;

                    $(
                        let [<domain_ $idx>] = domain.clone();
                        let [<services_ $idx>] = services.clone();
                        let [<err_handler_ $idx>] = err_handler.clone();
                    )+

                    let future: std::pin::Pin<Box<dyn std::future::Future<Output = Option<()>> + Send + 'static>> =
                        Box::pin(async move {
                            if prev.await.is_none() {
                                return None;
                            }
                            let results = tokio::join!(
                                $(
                                    async move {
                                        match $cmd.execute([<services_ $idx>]).await {
                                            Ok(_) => true,
                                            Err(e) => {
                                                if let Some(h) = &[<err_handler_ $idx>] {
                                                    let h = h.clone();
                                                    #[cfg(feature = "error-stack")]
                                                    [<domain_ $idx>].modify(move |d| h(Report::new(BoxError(Box::new(e))), d));
                                                    #[cfg(not(feature = "error-stack"))]
                                                    [<domain_ $idx>].modify(move |d| h(Box::new(e), d));
                                                }
                                                false
                                            }
                                        }
                                    },
                                )+
                            );
                            if $(results.$idx)&&+ { Some(()) } else { None }
                        });

                    DomainChain {
                        future,
                        domain: self.domain.clone(),
                        services: self.services.clone(),
                        error_handler: self.error_handler,
                    }
                }
            }
        }
    };
}

impl_parallel!(2; C0, S0, 0, C1, S1, 1);
impl_parallel!(3; C0, S0, 0, C1, S1, 1, C2, S2, 2);
impl_parallel!(4; C0, S0, 0, C1, S1, 1, C2, S2, 2, C3, S3, 3);
impl_parallel!(5; C0, S0, 0, C1, S1, 1, C2, S2, 2, C3, S3, 3, C4, S4, 4);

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

impl<D: Clone + Send + Sync + 'static> SharedDomainData<D> {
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
    pub fn with_coalesce(initial: D, coalesce_interval: Duration) -> (Self, DomainWriteHandle<D>) {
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

    /// Create a domain-bound executor for ergonomic command chaining.
    ///
    /// Returns a [`DomainExecutor`] that has the domain pre-bound, so commands
    /// can be added with inline setters without pre-creating or cloning handlers.
    ///
    /// # Example
    ///
    /// ```ignore
    /// domain.bind(&ctx)
    ///     .exec(Add(10), |d, v: &i32| d.total += *v)
    ///     .exec(Add(20), |d, v: &i32| d.total += *v)
    ///     .go();
    /// ```
    pub fn bind(&self, ctx: &SystemCtx) -> DomainExecutor<D> {
        DomainExecutor {
            domain: self.clone(),
            services: ctx.services.clone(),
            error_handler: None,
        }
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
    let (domain, write_handle) =
        SharedDomainData::with_coalesce(DomainData::default(), Duration::from_micros(500));
    rt.spawn(write_handle.run());

    // High-level API: domain-bound executor with inline setter
    domain
        .bind(&ctx)
        .exec(Foo, |d, v: &i32| d.foo_field += *v)
        .go();

    // Low-level API: explicit handler (still available)
    let handler = domain.handler(|data, result: Result<i32, FooError>| {
        if let Ok(output) = result {
            data.foo_field += output;
        }
    });
    ctx.execute(Foo, handler).go();
}
