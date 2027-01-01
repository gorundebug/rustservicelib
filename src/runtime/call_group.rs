use std::sync::Arc;

use crate::runtime::environment::RuntimeError;

#[derive(Debug, thiserror::Error)]
pub enum CallError {
    #[error("call has not finished")]
    NotFinished,
    #[error("call was not started: {cause}")]
    NotStarted {
        #[source]
        cause: Box<CallError>,
        request_error: Option<RuntimeError>,
    },
    #[error("call group was stopped by its function")]
    Stopped {
        #[source]
        cause: Option<RuntimeError>,
    },
    #[error("call group deadline exceeded")]
    DeadlineExceeded,
    #[error("message context is cancelled")]
    Cancelled,
    #[error(transparent)]
    Failed(#[from] RuntimeError),
}

/// The outcome of one call. A business failure travels in the returned value.
pub struct CallResult<R> {
    pub value: Option<Arc<R>>,
    pub err: Option<CallError>,
}

impl<R> Default for CallResult<R> {
    fn default() -> Self {
        Self {
            value: None,
            err: Some(CallError::NotFinished),
        }
    }
}

impl<R> CallResult<R> {
    pub fn ok(&self) -> bool {
        self.err.is_none()
    }
}
