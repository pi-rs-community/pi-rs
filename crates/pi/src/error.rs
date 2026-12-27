use pi_contract::ProviderError;
use pi_core::SuspendReason;
use pi_runtime::RuntimeError;
use pi_session::{SessionError, SessionManagerError};

#[derive(Debug, thiserror::Error)]
pub enum PiError {
    #[error("environment variable `{0}` is not set or is empty")]
    MissingEnvironmentVariable(&'static str),
    #[error("invalid model selection `{0}`: expected `<provider>/<model>`")]
    InvalidModelSelection(String),
    #[error(transparent)]
    Provider(#[from] ProviderError),
    #[error("{0}")]
    ProviderFailure(String),
    #[error("prompt aborted")]
    Aborted,
    #[error("maximum tool iterations ({iterations}) reached")]
    MaxToolIterations { iterations: usize },
    #[error("prompt suspended ({:?}): {}", .0.kind, .0.summary)]
    Suspended(SuspendReason),
    #[error(transparent)]
    Runtime(#[from] RuntimeError),
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error(transparent)]
    SessionManager(#[from] SessionManagerError),
    #[error("{0}")]
    Configuration(String),
}
