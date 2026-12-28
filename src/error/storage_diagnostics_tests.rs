use super::AppError;
use object_store::{
    ClientOptions, ObjectStoreExt, RetryConfig,
    aws::AmazonS3Builder,
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    },
    path::Path,
};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy)]
struct Failure;

impl HttpConnector for Failure {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(*self))
    }
}

#[async_trait::async_trait]
impl HttpService for Failure {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        if request.method() == http::Method::HEAD {
            return Err(HttpError::new(
                HttpErrorKind::Interrupted,
                std::io::Error::other("SECRET_CREDENTIAL"),
            ));
        }
        Ok(http::Response::builder()
            .status(503)
            .body(String::from("SECRET_BODY").into())
            .unwrap())
    }
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn propagate(result: object_store::Result<()>) -> Result<(), AppError> {
    result?;
    Ok(())
}

#[tokio::test]
async fn storage_failure_logs_only_typed_request_metadata_and_conversion_site() {
    let store = AmazonS3Builder::new()
        .with_bucket_name("test-bucket")
        .with_region("us-east-1")
        .with_skip_signature(true)
        .with_http_connector(Failure)
        .with_retry(RetryConfig {
            max_retries: 0,
            ..Default::default()
        })
        .build()
        .unwrap();
    let key = Path::from("SECRET_OBJECT");
    let head = store.head(&key).await.map(|_| ());
    let get = store.get(&key).await.map(|_| ());
    let capture = Capture::default();
    let sink = capture.clone();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .without_time()
        .with_writer(move || sink.clone())
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        for result in [head, get] {
            let error = propagate(result).unwrap_err();
            assert_eq!(error.to_string(), "storage error: object_storage_failed");
        }
    });
    let output = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    assert!(!output.contains("SECRET"));
    assert!(!output.contains("test-bucket"));
    let events = output
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 2);
    for event in &events {
        let fields = &event["fields"];
        assert_eq!(fields["error_kind"], "transport_or_service");
        assert_eq!(fields["caller_file"], file!());
        assert!(fields["caller_line"].as_u64().unwrap() > 0);
        assert_eq!(fields["retries"], 0);
    }
    assert_eq!(events[0]["fields"]["operation"], "HEAD");
    assert_eq!(events[0]["fields"]["status_class"], "interrupted");
    assert!(events[0]["fields"]["http_status"].is_null());
    assert_eq!(events[1]["fields"]["operation"], "GET");
    assert_eq!(events[1]["fields"]["status_class"], "server_error");
    assert_eq!(events[1]["fields"]["http_status"], 503);
}
