use hot_dev::{Error, HotClient, RunWaitOptions};
use serde_json::json;
use wiremock::matchers::{body_json, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn run_event(status: &str, result: &str) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_raw(
        format!(
            "data: {{\"type\":\"run:update\",\"run\":{{\"run_id\":\"r1\",\"status\":\"{status}\",\"result\":\"{result}\"}}}}\n\n"
        ),
        "text/event-stream",
    )
}

#[tokio::test]
async fn run_wait_returns_succeeded_durable_snapshot() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/runs/r1/subscribe"))
        .respond_with(run_event("succeeded", "done"))
        .expect(1)
        .mount(&server)
        .await;
    let client = HotClient::builder("token").base_url(server.uri()).build();
    let run = client
        .runs()
        .wait("r1", RunWaitOptions::default())
        .await
        .unwrap();
    assert_eq!(run["status"], "succeeded");
    assert_eq!(run["result"], "done");
}

#[tokio::test]
async fn run_wait_returns_structured_failure() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/runs/r1/subscribe"))
        .respond_with(run_event("failed", "boom"))
        .mount(&server)
        .await;
    let client = HotClient::builder("token").base_url(server.uri()).build();
    let error = client
        .runs()
        .wait("r1", RunWaitOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::RunWaitFailed { message, run }
            if message == "boom" && run["status"] == "failed"
    ));
}

#[tokio::test]
async fn run_wait_returns_structured_cancellation() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/runs/r1/subscribe"))
        .respond_with(run_event("cancelled", "aborted"))
        .mount(&server)
        .await;
    let client = HotClient::builder("token").base_url(server.uri()).build();
    let error = client
        .runs()
        .wait("r1", RunWaitOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::RunWaitFailed { message, run }
            if message == "aborted" && run["status"] == "cancelled"
    ));
}

#[tokio::test]
async fn run_wait_accepts_duration_max_without_panicking() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/runs/r1/subscribe"))
        .respond_with(run_event("succeeded", "ok"))
        .expect(1)
        .mount(&server)
        .await;
    let client = HotClient::builder("token").base_url(server.uri()).build();
    let run = client
        .runs()
        .wait(
            "r1",
            RunWaitOptions {
                timeout: std::time::Duration::MAX,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(run["status"], "succeeded");
}

#[tokio::test]
async fn cancel_returns_the_run_and_fails_when_it_has_ended() {
    let server = MockServer::start().await;
    for body in [json!({}), json!({ "reason": "Started by mistake" })] {
        Mock::given(method("POST"))
            .and(path("/v1/runs/r1/cancel"))
            .and(body_json(body))
            .respond_with(ResponseTemplate::new(202).set_body_json(json!({
                "data": { "run_id": "r1", "status": "running" },
                "meta": {},
            })))
            .expect(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("POST"))
        .and(path("/v1/runs/ended/cancel"))
        .respond_with(ResponseTemplate::new(409).set_body_json(json!({
            "error": { "code": "run_not_active", "message": "The run has already ended: succeeded" },
        })))
        .expect(1)
        .mount(&server)
        .await;

    let client = HotClient::builder("token").base_url(server.uri()).build();
    let run = client.runs().cancel("r1", None).await.unwrap();
    assert_eq!(run["status"], "running");
    client
        .runs()
        .cancel("r1", Some("Started by mistake"))
        .await
        .unwrap();
    let error = client.runs().cancel("ended", None).await.unwrap_err();
    assert!(matches!(
        error,
        Error::Api(refused)
            if refused.status_code == 409 && refused.code.as_deref() == Some("run_not_active")
    ));
}
