// PLACEHOLDER(#19): moves into `crates/http-api` together with `src/api.rs`.
//! `/api/v1/query` end to end through the axum router, over the demo data.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use prometheus_monolith::api::{self, AppState, QueryParams};
use prometheus_monolith::fake::FakeSource;
use tower::ServiceExt;

/// A time on the 15s scrape grid, so counters give exact rates.
const T: &str = "1700000100";

async fn send(request: Request<Body>) -> (StatusCode, String) {
    let state = Arc::new(AppState::new(Arc::new(FakeSource::default())));
    let response = api::router(state).oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

async fn get(query: &str, time: &str) -> (StatusCode, String) {
    let uri = format!(
        "/api/v1/query?query={}&time={time}",
        form_urlencoded::byte_serialize(query.as_bytes()).collect::<String>()
    );
    send(Request::get(uri).body(Body::empty()).unwrap()).await
}

fn success(result_type: &str, result: &str) -> String {
    format!(r#"{{"status":"success","data":{{"resultType":"{result_type}","result":{result}}}}}"#)
}

#[tokio::test]
async fn vector_selector() {
    assert_eq!(
        get("up", T).await,
        (
            StatusCode::OK,
            success(
                "vector",
                r#"[{"metric":{"__name__":"up","instance":"localhost:9090","job":"prometheus"},"value":[1700000100,"1"]},{"metric":{"__name__":"up","instance":"localhost:9100","job":"node"},"value":[1700000100,"0"]}]"#
            )
        )
    );
}

#[tokio::test]
async fn matchers_filter() {
    assert_eq!(
        get(r#"http_requests_total{code="500"}"#, T).await,
        (
            StatusCode::OK,
            success(
                "vector",
                r#"[{"metric":{"__name__":"http_requests_total","code":"500","instance":"localhost:8080","job":"api"},"value":[1700000100,"850000050"]}]"#
            )
        )
    );
}

#[tokio::test]
async fn aggregation() {
    assert_eq!(
        get("count by (code) (http_requests_total)", T).await,
        (
            StatusCode::OK,
            success(
                "vector",
                r#"[{"metric":{"code":"200"},"value":[1700000100,"2"]},{"metric":{"code":"500"},"value":[1700000100,"1"]}]"#
            )
        )
    );
}

#[tokio::test]
async fn rate_of_a_linear_counter_is_its_slope() {
    let (status, body) = get("sum by (job) (rate(http_requests_total[5m]))", T).await;
    assert_eq!(status, StatusCode::OK);
    let prefix = r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"api"},"value":[1700000100,""#;
    let value = body
        .strip_prefix(prefix)
        .and_then(|rest| rest.strip_suffix(r#""]}]}}"#))
        .unwrap_or_else(|| panic!("unexpected body {body}"));
    let value: f64 = value.parse().unwrap();
    assert!((value - 14.5).abs() < 1e-9, "rate {value}");
}

#[tokio::test]
async fn range_selector_is_a_matrix() {
    assert_eq!(
        get(r#"up{job="node"}[30s]"#, T).await,
        (
            StatusCode::OK,
            success(
                "matrix",
                r#"[{"metric":{"__name__":"up","instance":"localhost:9100","job":"node"},"values":[[1700000085,"0"],[1700000100,"0"]]}]"#
            )
        )
    );
}

#[tokio::test]
async fn scalar_and_string() {
    assert_eq!(
        get("1 + 1", "1700000100.5").await,
        (StatusCode::OK, success("scalar", r#"[1700000100.5,"2"]"#))
    );
    assert_eq!(
        get(r#""a<b""#, T).await,
        (
            StatusCode::OK,
            success("string", r#"[1700000100,"a\u003cb"]"#)
        )
    );
}

#[tokio::test]
async fn no_match_is_an_empty_vector() {
    assert_eq!(
        get("does_not_exist", T).await,
        (StatusCode::OK, success("vector", "[]"))
    );
}

#[tokio::test]
async fn rfc3339_time() {
    let (status, body) = get("up", "2023-11-14T22:15:00Z").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains(r#""value":[1700000100,"1"]"#), "{body}");
}

fn now_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

fn extract_prometheus_up_timestamp_ms(body: &str) -> i64 {
    let rest = body
        .split_once(r#""job":"prometheus"},"value":["#)
        .map(|(_, r)| r)
        .unwrap_or_else(|| panic!("unexpected body {body}"));
    let ts = rest
        .split_once(',')
        .map(|(t, _)| t)
        .unwrap_or_else(|| panic!("missing timestamp in {body}"));
    api::parse_time(ts).unwrap_or_else(|e| panic!("invalid timestamp {ts:?}: {e}"))
}

#[tokio::test]
async fn missing_or_empty_time_means_now() {
    for uri in ["/api/v1/query?query=up", "/api/v1/query?query=up&time="] {
        let before = now_ms();
        let (status, body) = send(Request::get(uri).body(Body::empty()).unwrap()).await;
        let after = now_ms();
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        let ts = extract_prometheus_up_timestamp_ms(&body);
        assert!(
            (before..=after).contains(&ts),
            "{uri}: timestamp {ts} outside [{before}, {after}]"
        );
    }

    let state = AppState::new(Arc::new(FakeSource::default()));
    for time in [None, Some(String::new())] {
        let resp = api::instant_query(
            &state,
            &QueryParams {
                query: Some("up".to_owned()),
                time,
            },
            1_700_000_100_000,
        )
        .await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(
            extract_prometheus_up_timestamp_ms(&resp.body),
            1_700_000_100_000
        );
    }
}

#[tokio::test]
async fn post_form() {
    let request = Request::post("/api/v1/query?query=ignored")
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(format!(
            "query=up%7Bjob%3D%22node%22%7D&time={T}"
        )))
        .unwrap();
    assert_eq!(
        send(request).await,
        (
            StatusCode::OK,
            success(
                "vector",
                r#"[{"metric":{"__name__":"up","instance":"localhost:9100","job":"node"},"value":[1700000100,"0"]}]"#
            )
        )
    );
}

#[tokio::test]
async fn parse_error_is_bad_data() {
    for uri in [
        format!("/api/v1/query?query=up%7B&time={T}"),
        format!("/api/v1/query?query=&time={T}"),
        format!("/api/v1/query?time={T}"),
    ] {
        let (status, body) = send(Request::get(&uri).body(Body::empty()).unwrap()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert!(
            body.starts_with(
                r#"{"status":"error","errorType":"bad_data","error":"invalid parameter \"query\": "#
            ),
            "{uri}: {body}"
        );
    }
}

#[tokio::test]
async fn invalid_regex_is_bad_data_even_over_wide_range() {
    for query in [r#"up{job=~"["}"#, r#"up{job=~"["}[1y]"#] {
        let (status, body) = get(query, T).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{query}: {body}");
        assert!(
            body.starts_with(
                r#"{"status":"error","errorType":"bad_data","error":"invalid parameter \"query\": "#
            ),
            "{query}: {body}"
        );
    }
}

#[tokio::test]
async fn execution_errors_return_unprocessable_entity() {
    for query in ["rate(up)", "up[5m:1m]", "up[1y]"] {
        let (status, body) = get(query, T).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{query}: {body}");
        assert!(
            body.starts_with(r#"{"status":"error","errorType":"execution","error":"#),
            "{query}: {body}"
        );
        assert!(
            !body.contains("datafusion:"),
            "{query}: leaked internal prefix: {body}"
        );
    }
}

#[tokio::test]
async fn unmatched_wide_range_skips_sample_limit() {
    assert_eq!(
        get("does_not_exist[1y]", T).await,
        (StatusCode::OK, success("matrix", "[]"))
    );
}

#[tokio::test]
async fn bad_time_is_bad_data() {
    assert_eq!(
        get("up", "yesterday").await,
        (
            StatusCode::BAD_REQUEST,
            r#"{"status":"error","errorType":"bad_data","error":"invalid parameter \"time\": invalid time value for 'time': cannot parse \"yesterday\" to a valid timestamp"}"#
                .to_owned()
        )
    );
}

#[tokio::test]
async fn responses_are_json() {
    for uri in [
        format!("/api/v1/query?query=up&time={T}"),
        "/api/v1/query?query=up{".to_owned(),
    ] {
        let state = Arc::new(AppState::new(Arc::new(FakeSource::default())));
        let request = Request::get(uri).body(Body::empty()).unwrap();
        let response = api::router(state).oneshot(request).await.unwrap();
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/json"
        );
    }
}

#[tokio::test]
async fn unknown_routes_and_methods() {
    let (status, _) = send(Request::get("/api/v1/nope").body(Body::empty()).unwrap()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(
        Request::put("/api/v1/query?query=up")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
}
