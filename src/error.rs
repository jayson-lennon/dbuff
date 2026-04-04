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
