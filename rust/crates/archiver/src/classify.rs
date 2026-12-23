use jammy_s3::S3Error;

use crate::file::{EncodeError, InvalidParquet};

const THROTTLE_CODES: [&str; 14] = [
    "ProvisionedThroughputExceededException",
    "ThrottledException",
    "Throttling",
    "ThrottlingException",
    "RequestLimitExceeded",
    "RequestThrottled",
    "RequestThrottledException",
    "TooManyRequestsException",
    "PriorRequestNotComplete",
    "TransactionInProgressException",
    "SlowDown",
    "EC2ThrottledException",
    "LimitExceededException",
    "BandwidthLimitExceeded",
];

pub fn caused_by<T: std::error::Error + Send + Sync + 'static>(error: &anyhow::Error) -> bool {
    error.downcast_ref::<T>().is_some() || error.chain().any(|cause| cause.is::<T>())
}

fn failure(error: &anyhow::Error) -> (u16, &str) {
    S3Error::find(error).map_or((0, ""), |found| {
        (
            found.status.unwrap_or_default(),
            found.code.as_deref().unwrap_or_default(),
        )
    })
}

pub fn retry_reason(error: &anyhow::Error) -> &'static str {
    let (status, code) = failure(error);
    match (status, code) {
        (400, "RequestTimeout" | "RequestTimeoutException") => return "io",
        (400, "ExpiredToken" | "ExpiredTokenException") => return "auth",
        _ => {}
    }
    if THROTTLE_CODES.contains(&code) || status == 429 {
        return "throttle";
    }
    let io = || {
        S3Error::find(error).is_some_and(|found| found.io)
            || caused_by::<std::io::Error>(error)
            || caused_by::<tokio::time::error::Elapsed>(error)
    };
    match status {
        401 | 403 => "auth",
        404 if code == "NoSuchBucket" => "bucket",
        500.. => "server",
        408 => "io",
        _ if io() => "io",
        _ => "unknown",
    }
}

pub fn permanent(error: &anyhow::Error) -> bool {
    if caused_by::<EncodeError>(error) || caused_by::<InvalidParquet>(error) {
        return true;
    }
    let (status, code) = failure(error);
    if !(400..500).contains(&status) || status == 408 || (status, code) == (404, "NoSuchKey") {
        return false;
    }
    match retry_reason(error) {
        "auth" | "bucket" | "throttle" => false,
        "io" => status != 400 || !matches!(code, "RequestTimeout" | "RequestTimeoutException"),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use anyhow::Context;

    use super::*;

    fn s3(status: u16, code: &str) -> anyhow::Error {
        anyhow::Error::from(S3Error {
            status: (status > 0).then_some(status),
            code: (!code.is_empty()).then(|| code.to_owned()),
            io: false,
            detail: "failed".to_owned(),
        })
        .context("upload archive key")
    }

    #[test]
    fn classifies_failures() {
        for (status, code, reason, lasting) in [
            (400, "InvalidRequest", "unknown", true),
            (400, "RequestTimeout", "io", false),
            (400, "ExpiredToken", "auth", false),
            (400, "SlowDown", "throttle", false),
            (401, "", "auth", false),
            (403, "AccessDenied", "auth", false),
            (404, "NoSuchBucket", "bucket", false),
            (404, "NoSuchKey", "unknown", false),
            (404, "", "unknown", true),
            (408, "", "io", false),
            (413, "EntityTooLarge", "unknown", true),
            (429, "", "throttle", false),
            (500, "InternalError", "server", false),
            (503, "SlowDown", "throttle", false),
            (0, "", "unknown", false),
        ] {
            let error = s3(status, code);
            assert_eq!(retry_reason(&error), reason, "{status} {code}");
            assert_eq!(permanent(&error), lasting, "{status} {code}");
        }
    }

    #[test]
    fn local_failures() {
        let encode = Err::<(), _>(EncodeError("bad".into())).context("write");
        assert!(permanent(&encode.unwrap_err()));
        let invalid = Err::<(), _>(InvalidParquet("bad".into())).context("write");
        assert!(permanent(&invalid.unwrap_err()));
        let disk = Err::<(), _>(std::io::Error::from_raw_os_error(28)).context("write");
        let disk = disk.unwrap_err();
        assert_eq!(retry_reason(&disk), "io");
        assert!(!permanent(&disk));
        assert_eq!(retry_reason(&S3Error::timeout("PutObject").into()), "io");
    }
}
