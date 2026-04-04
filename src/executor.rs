use std::sync::Arc;

use crate::command::{Command, ControlFlow};
use crate::domain::SharedDomainData;

#[cfg(feature = "error-stack")]
use crate::error::BoxError;
#[cfg(feature = "error-stack")]
use error_stack::Report;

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
/// domain.bind(services, rt)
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
/// - `S`: The services type.
pub struct DomainExecutor<D, S> {
    pub(crate) domain: SharedDomainData<D>,
    pub(crate) services: S,
    pub(crate) rt: tokio::runtime::Handle,
    #[cfg(feature = "error-stack")]
    pub(crate) error_handler: Option<Arc<dyn Fn(Report<BoxError>, &mut D) + Send + Sync>>,
    #[cfg(not(feature = "error-stack"))]
    pub(crate) error_handler: Option<Arc<dyn Fn(Box<dyn std::error::Error + Send + Sync>, &mut D) + Send + Sync>>,
}

impl<D: Clone + Send + Sync + 'static, S: Clone + Send + 'static> DomainExecutor<D, S> {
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
    ) -> DomainChain<D, C::Output, S>
    where
        C: Command<S> + 'static,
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
            rt: self.rt.clone(),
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
    pub fn exec_discard<C>(self, cmd: C) -> DomainChain<D, (), S>
    where
        C: Command<S> + 'static,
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
            rt: self.rt.clone(),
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
/// - `S`: The services type.
pub struct DomainChain<D, T, S> {
    future: std::pin::Pin<Box<dyn std::future::Future<Output = Option<T>> + Send + 'static>>,
    domain: SharedDomainData<D>,
    services: S,
    rt: tokio::runtime::Handle,
    #[cfg(feature = "error-stack")]
    error_handler: Option<Arc<dyn Fn(Report<BoxError>, &mut D) + Send + Sync>>,
    #[cfg(not(feature = "error-stack"))]
    error_handler: Option<Arc<dyn Fn(Box<dyn std::error::Error + Send + Sync>, &mut D) + Send + Sync>>,
}

impl<D: Clone + Send + Sync + 'static, T: Send + 'static, S: Clone + Send + 'static> DomainChain<D, T, S> {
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
    ) -> DomainChain<D, C::Output, S>
    where
        C: Command<S> + 'static,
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
            rt: self.rt.clone(),
            error_handler: self.error_handler,
        }
    }

    /// Execute a command and discard its output, ignoring the previous output.
    ///
    /// This command runs **after** the previous command completes. The output
    /// is thrown away — no setter is needed.
    ///
    /// Returns a chain with output type `()`.
    pub fn exec_discard<C>(self, cmd: C) -> DomainChain<D, (), S>
    where
        C: Command<S> + 'static,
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
            rt: self.rt.clone(),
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
    ) -> DomainChain<D, C::Output, S>
    where
        C: Command<S> + 'static,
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
            rt: self.rt.clone(),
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
        self.rt.spawn(async move {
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
            impl<D: Clone + Send + Sync + 'static, S: Clone + Send + 'static> DomainExecutor<D, S> {
                pub fn [<exec_parallel_ $n>]<$($cmd, $setter),+>(
                    self,
                    $($cmd: ($cmd, $setter)),+
                ) -> DomainChain<D, (), S>
                where
                    $($cmd: Command<S> + 'static,)+
                    $($cmd::Output: Clone + Send + 'static,)+
                    $($cmd::Error: std::error::Error + Send + Sync + 'static,)+
                    $($setter: Fn(&mut D, &$cmd::Output) + Send + Sync + 'static,)+
                {
                    let domain = self.domain.clone();
                    let services = self.services.clone();
                    let rt = self.rt.clone();
                    let err_handler = self.error_handler.clone();

                    $(
                        let ($cmd, $setter) = $cmd;
                        let $setter = Arc::new($setter);
                        let [<domain_ $idx>] = domain.clone();
                        let [<services_ $idx>] = services.clone();
                        let _ = rt.clone();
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
                        rt: self.rt.clone(),
                        error_handler: self.error_handler,
                    }
                }
            }

            #[allow(non_snake_case)]
            impl<D: Clone + Send + Sync + 'static, T: Send + 'static, S: Clone + Send + 'static> DomainChain<D, T, S> {
                pub fn [<exec_parallel_ $n>]<$($cmd, $setter),+>(
                    self,
                    $($cmd: ($cmd, $setter)),+
                ) -> DomainChain<D, (), S>
                where
                    $($cmd: Command<S> + 'static,)+
                    $($cmd::Output: Clone + Send + 'static,)+
                    $($cmd::Error: std::error::Error + Send + Sync + 'static,)+
                    $($setter: Fn(&mut D, &$cmd::Output) + Send + Sync + 'static,)+
                {
                    let domain = self.domain.clone();
                    let services = self.services.clone();
                    let rt = self.rt.clone();
                    let err_handler = self.error_handler.clone();
                    let prev = self.future;

                    $(
                        let ($cmd, $setter) = $cmd;
                        let $setter = Arc::new($setter);
                        let [<domain_ $idx>] = domain.clone();
                        let [<services_ $idx>] = services.clone();
                        let _ = rt.clone();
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
                        rt: self.rt.clone(),
                        error_handler: self.error_handler,
                    }
                }
            }

            #[allow(non_snake_case)]
            impl<D: Clone + Send + Sync + 'static, S: Clone + Send + 'static> DomainExecutor<D, S> {
                pub fn [<exec_parallel_discard_ $n>]<$($cmd),+>(
                    self,
                    $($cmd: $cmd),+
                ) -> DomainChain<D, (), S>
                where
                    $($cmd: Command<S> + 'static,)+
                    $($cmd::Error: std::error::Error + Send + Sync + 'static,)+
                {
                    let domain = self.domain.clone();
                    let services = self.services.clone();
                    let rt = self.rt.clone();
                    let err_handler = self.error_handler.clone();

                    $(
                        let [<domain_ $idx>] = domain.clone();
                        let [<services_ $idx>] = services.clone();
                        let _ = rt.clone();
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
                        rt: self.rt.clone(),
                        error_handler: self.error_handler,
                    }
                }
            }

            #[allow(non_snake_case)]
            impl<D: Clone + Send + Sync + 'static, T: Send + 'static, S: Clone + Send + 'static> DomainChain<D, T, S> {
                pub fn [<exec_parallel_discard_ $n>]<$($cmd),+>(
                    self,
                    $($cmd: $cmd),+
                ) -> DomainChain<D, (), S>
                where
                    $($cmd: Command<S> + 'static,)+
                    $($cmd::Error: std::error::Error + Send + Sync + 'static,)+
                {
                    let domain = self.domain.clone();
                    let services = self.services.clone();
                    let rt = self.rt.clone();
                    let err_handler = self.error_handler.clone();
                    let prev = self.future;

                    $(
                        let [<domain_ $idx>] = domain.clone();
                        let [<services_ $idx>] = services.clone();
                        let _ = rt.clone();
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
                        rt: self.rt.clone(),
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
