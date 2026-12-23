use aws_sdk_s3::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;

#[derive(Debug, thiserror::Error)]
#[error("{detail}")]
pub struct S3Error {
    pub status: Option<u16>,
    pub code: Option<String>,
    pub io: bool,
    pub detail: String,
}

impl S3Error {
    pub fn timeout(operation: &str) -> Self {
        Self {
            status: None,
            code: None,
            io: true,
            detail: format!("S3 {operation} timed out"),
        }
    }

    pub fn find(error: &anyhow::Error) -> Option<&Self> {
        error.chain().find_map(|cause| cause.downcast_ref())
    }
}

impl<E> From<SdkError<E, HttpResponse>> for S3Error
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    fn from(error: SdkError<E, HttpResponse>) -> Self {
        let io = match &error {
            SdkError::TimeoutError(_) | SdkError::ResponseError(_) => true,
            SdkError::DispatchFailure(failure) => failure.is_io() || failure.is_timeout(),
            _ => false,
        };
        Self {
            status: error.raw_response().map(|raw| raw.status().as_u16()),
            code: error.code().map(str::to_owned),
            io,
            detail: DisplayErrorContext(&error).to_string(),
        }
    }
}
