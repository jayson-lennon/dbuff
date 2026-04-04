/// Lifecycle status for a one-shot async task.
///
/// Track the progress of a command execution through its lifecycle:
/// [`Idle`] → [`Pending`] → [`Resolved`] / [`Error`] / [`Aborted`].
///
/// Designed to be stored in domain state and polled from a render loop via
/// `domain.read()`, enabling UI patterns like:
///
/// ```
/// use dbuff::TaskStatus;
///
/// let status = TaskStatus::Resolved(42);
/// assert!(status.is_resolved());
/// assert_eq!(status.resolved(), Some(&42));
///
/// let pending: TaskStatus<String> = TaskStatus::Pending;
/// assert!(pending.is_pending());
///
/// let err = TaskStatus::<i32>::Error("timeout".into());
/// assert!(err.is_error());
/// assert_eq!(err.error(), Some("timeout"));
/// ```
#[derive(Debug, Clone)]
pub enum TaskStatus<T> {
    /// No computation has been started.
    Idle,
    /// Computation is in progress.
    Pending,
    /// Computation completed successfully with a value.
    Resolved(T),
    /// Computation was cancelled.
    Aborted,
    /// Computation failed with an error message.
    Error(String),
}

impl<T> TaskStatus<T> {
    /// Returns `true` if the status is [`Idle`](TaskStatus::Idle).
    pub fn is_idle(&self) -> bool {
        matches!(self, TaskStatus::Idle)
    }

    /// Returns `true` if the status is [`Pending`](TaskStatus::Pending).
    pub fn is_pending(&self) -> bool {
        matches!(self, TaskStatus::Pending)
    }

    /// Returns `true` if the status is [`Resolved`](TaskStatus::Resolved).
    pub fn is_resolved(&self) -> bool {
        matches!(self, TaskStatus::Resolved(_))
    }

    /// Returns `true` if the status is [`Aborted`](TaskStatus::Aborted).
    pub fn is_aborted(&self) -> bool {
        matches!(self, TaskStatus::Aborted)
    }

    /// Returns `true` if the status is [`Error`](TaskStatus::Error).
    pub fn is_error(&self) -> bool {
        matches!(self, TaskStatus::Error(_))
    }

    /// Returns a reference to the resolved value, if any.
    pub fn resolved(&self) -> Option<&T> {
        match self {
            TaskStatus::Resolved(v) => Some(v),
            _ => None,
        }
    }

    /// Returns a reference to the error message, if any.
    pub fn error(&self) -> Option<&str> {
        match self {
            TaskStatus::Error(msg) => Some(msg),
            _ => None,
        }
    }
}

impl<T> Default for TaskStatus<T> {
    fn default() -> Self {
        TaskStatus::Idle
    }
}

impl<T: PartialEq> PartialEq for TaskStatus<T> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (TaskStatus::Idle, TaskStatus::Idle) => true,
            (TaskStatus::Pending, TaskStatus::Pending) => true,
            (TaskStatus::Resolved(a), TaskStatus::Resolved(b)) => a == b,
            (TaskStatus::Aborted, TaskStatus::Aborted) => true,
            (TaskStatus::Error(a), TaskStatus::Error(b)) => a == b,
            _ => false,
        }
    }
}

impl<T: Eq> Eq for TaskStatus<T> {}
