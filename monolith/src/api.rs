// PLACEHOLDER(#19): moves into `crates/http-api`, which owns Go parity and its tests.
//! A minimal Prometheus HTTP API: `GET|POST /api/v1/query`.
//!
//! The request and response format follow Go Prometheus's `web/api/v1`:
//! parameters come from the URL query string or a form-encoded POST body
//! (the body wins, as with Go's `Request.FormValue`), and the JSON body is
//! written byte for byte the way Go's `jsonutil` and jsoniter write it.
//!
//! [`instant_query`] holds the logic and knows nothing about axum, so tests
//! can call it directly and a different HTTP layer can reuse it.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use jiff::civil::DateTime;
use promql_engine::series::{self, Series};
use promql_engine::{Engine, EngineError, InstantResult, SeriesSource};

// Go's `MinTime` and `MaxTime`. Clients send them as an open-ended start or end,
// and their years don't fit RFC 3339.
const MIN_TIME: &str = "-292273086-05-16T16:47:06Z";
const MIN_TIME_MS: i64 = (i64::MIN / 1000 + 62_135_596_801) * 1000;
const MAX_TIME: &str = "292277025-08-18T07:12:54.999999999Z";
const MAX_TIME_MS: i64 = (i64::MAX / 1000 - 62_135_596_801) * 1000 + 999;

/// What every request handler shares.
pub struct AppState {
    engine: Engine,
    source: Arc<dyn SeriesSource>,
}

impl AppState {
    /// State that answers queries from `source` with a stock [`Engine`].
    #[must_use]
    pub fn new(source: Arc<dyn SeriesSource>) -> Self {
        Self {
            engine: Engine::new(),
            source,
        }
    }
}

/// The API routes over `state`.
pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/v1/query", get(query_handler).post(query_handler))
        .with_state(state)
}

/// A finished API response: an HTTP status and a JSON body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiResponse {
    /// HTTP status code.
    pub status: StatusCode,
    /// JSON body.
    pub body: String,
}

impl IntoResponse for ApiResponse {
    fn into_response(self) -> Response {
        (
            self.status,
            [(header::CONTENT_TYPE, "application/json")],
            self.body,
        )
            .into_response()
    }
}

/// The query parameters this API reads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryParams {
    /// The PromQL expression; missing is the same as empty.
    pub query: Option<String>,
    /// The evaluation time as float seconds or RFC 3339; missing or empty means now.
    pub time: Option<String>,
}

impl QueryParams {
    /// Parameters from a URL query string and, for a form-encoded POST,
    /// its body. Body values take precedence over URL values.
    #[must_use]
    pub fn parse(
        method: &Method,
        content_type: Option<&str>,
        url_query: &str,
        body: &[u8],
    ) -> Self {
        let mut params = Self::default();
        if *method == Method::POST && content_type.is_some_and(is_form) {
            params.fill(body);
        }
        params.fill(url_query.as_bytes());
        params
    }

    /// Set each parameter from `form` that is still unset; the first
    /// occurrence wins.
    fn fill(&mut self, form: &[u8]) {
        for (name, value) in form_urlencoded::parse(form) {
            let slot = match name.as_ref() {
                "query" => &mut self.query,
                "time" => &mut self.time,
                _ => continue,
            };
            if slot.is_none() {
                *slot = Some(value.into_owned());
            }
        }
    }
}

fn is_form(content_type: &str) -> bool {
    content_type.split(';').next().is_some_and(|m| {
        m.trim()
            .eq_ignore_ascii_case("application/x-www-form-urlencoded")
    })
}

async fn query_handler(
    State(state): State<Arc<AppState>>,
    method: Method,
    headers: HeaderMap,
    RawQuery(url_query): RawQuery,
    body: Bytes,
) -> ApiResponse {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok());
    let params = QueryParams::parse(
        &method,
        content_type,
        url_query.as_deref().unwrap_or(""),
        &body,
    );
    instant_query(&state, &params, now_ms()).await
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Run an instant query and render the API response. `now_ms` is the
/// evaluation time when `params.time` is missing or empty.
pub async fn instant_query(state: &AppState, params: &QueryParams, now_ms: i64) -> ApiResponse {
    let at_ms = match params.time.as_deref() {
        None | Some("") => now_ms,
        Some(s) => match parse_time(s) {
            Ok(t) => t,
            Err(e) => {
                return bad_data(&format!(
                    "invalid parameter \"time\": invalid time value for 'time': {e}"
                ));
            }
        },
    };
    let query = params.query.as_deref().unwrap_or("");
    match state
        .engine
        .instant_query_async(state.source.as_ref(), query, at_ms)
        .await
    {
        Ok(result) => match render_result(&result, at_ms) {
            Ok(body) => ApiResponse {
                status: StatusCode::OK,
                body,
            },
            Err(e) => error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &e.to_string(),
            ),
        },
        Err(e) => engine_error(&e),
    }
}

/// Map an engine error to Go's error type and status. Go reports parse
/// errors, including invalid regular expressions, as a bad `query`
/// parameter, and evaluation errors as `execution`.
fn engine_error(e: &EngineError) -> ApiResponse {
    match e {
        EngineError::Parse(_) | EngineError::Regex { .. } => {
            bad_data(&format!("invalid parameter \"query\": {e}"))
        }
        // Match `is_user_error()` before the 500 fallback because `EngineError`
        // is `#[non_exhaustive]` and future bad-query variants belong in 422.
        e if matches!(e, EngineError::Unsupported(_)) || e.is_user_error() => error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "execution",
            &e.to_string(),
        ),
        _ => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            &e.to_string(),
        ),
    }
}

fn bad_data(message: &str) -> ApiResponse {
    error(StatusCode::BAD_REQUEST, "bad_data", message)
}

fn error(status: StatusCode, error_type: &str, message: &str) -> ApiResponse {
    let mut body = String::from(r#"{"status":"error","errorType":"#);
    write_string(&mut body, error_type);
    body.push_str(r#","error":"#);
    write_string(&mut body, message);
    body.push('}');
    ApiResponse { status, body }
}

/// Parse an evaluation time the way Go's `parseTime` does: float Unix
/// seconds rounded to the millisecond, or RFC 3339.
///
/// # Errors
///
/// If `s` is neither, or is out of range.
pub fn parse_time(s: &str) -> Result<i64, String> {
    let invalid = || format!("cannot parse {s:?} to a valid timestamp");
    if let Ok(t) = s.parse::<f64>() {
        // Go: `s, ns := math.Modf(t); ns = math.Round(ns*1000) / 1000`.
        let (secs, frac) = (t.trunc(), t.fract());
        if !t.is_finite() || secs.abs() >= (i64::MAX / 1000) as f64 {
            return Err(invalid());
        }
        return Ok(secs as i64 * 1000 + (frac * 1000.0).round() as i64);
    }
    match s {
        MIN_TIME => Ok(MIN_TIME_MS),
        MAX_TIME => Ok(MAX_TIME_MS),
        _ => parse_rfc3339(s).ok_or_else(invalid),
    }
}

/// Matches what Go's `time.Parse(time.RFC3339Nano, s)` accepts, including
/// a one-digit hour, a comma before the fraction and offsets up to 24:60.
fn parse_rfc3339(s: &str) -> Option<i64> {
    const EPOCH: DateTime = DateTime::constant(1970, 1, 1, 0, 0, 0, 0);

    let (local, offset_secs) = match s.strip_suffix('Z') {
        Some(local) => (local, 0),
        None => {
            let (local, offset) = s.split_at_checked(s.len().checked_sub("+00:00".len())?)?;
            (local, parse_offset_secs(offset)?)
        }
    };
    let (date_time, millis) = match local.split_once(['.', ',']) {
        Some((date_time, fraction)) => (date_time, parse_fraction_millis(fraction)?),
        None => (local, 0),
    };
    // jiff also accepts signed, padded or shorter fields and second 60.
    let has_go_shape = matches_shape(date_time, "0000-00-00T00:00:00")
        || matches_shape(date_time, "0000-00-00T0:00:00");
    if !has_go_shape || date_time.ends_with(":60") {
        return None;
    }
    let local_secs = DateTime::strptime("%Y-%m-%dT%H:%M:%S", date_time)
        .ok()?
        .duration_since(EPOCH)
        .as_secs();
    Some((local_secs - offset_secs) * 1000 + millis)
}

fn parse_fraction_millis(digits: &str) -> Option<i64> {
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    format!("{digits:0<3.3}").parse().ok()
}

fn parse_offset_secs(s: &str) -> Option<i64> {
    let (sign, hh_mm) = match s.strip_prefix('+') {
        Some(hh_mm) => (1, hh_mm),
        None => (-1, s.strip_prefix('-')?),
    };
    if !matches_shape(hh_mm, "00:00") {
        return None;
    }
    let hours: i64 = hh_mm[..2].parse().ok()?;
    let minutes: i64 = hh_mm[3..].parse().ok()?;
    (hours <= 24 && minutes <= 60).then_some(sign * (hours * 60 + minutes) * 60)
}

/// `0` in `shape` stands for any ASCII digit.
fn matches_shape(s: &str, shape: &str) -> bool {
    s.len() == shape.len()
        && s.bytes().zip(shape.bytes()).all(|(b, expected)| {
            if expected == b'0' {
                b.is_ascii_digit()
            } else {
                b == expected
            }
        })
}

/// The success body for one instant query result evaluated at `at_ms`.
fn render_result(result: &InstantResult, at_ms: i64) -> Result<String, promql_engine::SeriesError> {
    let mut out = String::from(r#"{"status":"success","data":{"resultType":""#);
    match result {
        InstantResult::Vector(batches) => {
            out.push_str(r#"vector","result":["#);
            for (i, s) in series::coalesce(series::decode(batches)?)?
                .iter()
                .enumerate()
            {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(r#"{"metric":"#);
                write_labels(&mut out, s);
                out.push_str(r#","value":"#);
                // One sample per series at the evaluation time.
                let (t, v) = (s.timestamps()[0], s.values()[0]);
                write_point(&mut out, t, v);
                out.push('}');
            }
            out.push(']');
        }
        InstantResult::Matrix(batches) => {
            out.push_str(r#"matrix","result":["#);
            for (i, s) in series::coalesce(series::decode(batches)?)?
                .iter()
                .enumerate()
            {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(r#"{"metric":"#);
                write_labels(&mut out, s);
                out.push_str(r#","values":["#);
                for (j, (&t, &v)) in s.timestamps().iter().zip(s.values()).enumerate() {
                    if j > 0 {
                        out.push(',');
                    }
                    write_point(&mut out, t, v);
                }
                out.push_str("]}");
            }
            out.push(']');
        }
        // A scalar and a string carry no timestamp in the engine's result;
        // Go stamps both with the evaluation time. Go marshals them with
        // `encoding/json` rather than `jsonutil`: the timestamp is the float
        // `T/1000` and a scalar's value is `FormatFloat(v, 'f', -1, 64)`.
        InstantResult::Scalar(v) => {
            out.push_str(r#"scalar","result":["#);
            write_seconds(&mut out, at_ms);
            out.push_str(",\"");
            write_plain_float(&mut out, *v);
            out.push_str("\"]");
        }
        InstantResult::String(s) => {
            out.push_str(r#"string","result":["#);
            write_seconds(&mut out, at_ms);
            out.push(',');
            write_std_string(&mut out, s);
            out.push(']');
        }
    }
    out.push_str("}}");
    Ok(out)
}

/// `{"name":"value",…}` in the series' label order, which is sorted by name.
/// Go's `marshalLabelsJSON` uses jsoniter's `stream.WriteString`, which does
/// not HTML-escape `<`, `>`, or `&`.
fn write_labels(out: &mut String, s: &Series) {
    out.push('{');
    for (i, (name, value)) in s.labels().enumerate() {
        if i > 0 {
            out.push(',');
        }
        escape(out, name, false, false);
        out.push(':');
        escape(out, value, false, false);
    }
    out.push('}');
}

/// `[<timestamp>,"<value>"]`.
fn write_point(out: &mut String, t_ms: i64, v: f64) {
    out.push('[');
    write_timestamp(out, t_ms);
    out.push_str(",\"");
    write_float(out, v);
    out.push_str("\"]");
}

/// Go's `jsonutil.MarshalTimestamp`: whole seconds, plus exactly three
/// decimals when there is a sub-second part, trailing zeros included
/// (`.500`). Written from integers rather than through a float.
pub fn write_timestamp(out: &mut String, t_ms: i64) {
    use std::fmt::Write;
    let abs = t_ms.unsigned_abs();
    if t_ms < 0 {
        out.push('-');
    }
    let _ = write!(out, "{}", abs / 1000);
    let fraction = abs % 1000;
    if fraction != 0 {
        let _ = write!(out, ".{fraction:03}");
    }
}

/// Go's `jsonutil.MarshalFloat`: `strconv.FormatFloat(f, 'f', -1, 64)`,
/// switching to `'e'` below 1e-6 and from 1e21, with Go's spelling of the
/// special values and of exponents (`1e-07`, `1e+21`).
pub fn write_float(out: &mut String, f: f64) {
    use std::fmt::Write;
    let abs = f.abs();
    if abs.is_finite() && abs != 0.0 && !(1e-6..1e21).contains(&abs) {
        // Rust writes the shortest round-trip mantissa as Go does, but
        // spells the exponent without a sign or padding.
        let formatted = format!("{f:e}");
        let (mantissa, exponent) = formatted.split_once('e').expect("exponent format");
        let exponent: i32 = exponent.parse().expect("exponent digits");
        let sign = if exponent < 0 { '-' } else { '+' };
        let _ = write!(out, "{mantissa}e{sign}{:02}", exponent.unsigned_abs());
    } else {
        write_plain_float(out, f);
    }
}

/// Go's `strconv.FormatFloat(f, 'f', -1, 64)`. Rust's `Display` is the
/// same shortest round-trip decimal without an exponent; only the special
/// values are spelled differently.
pub fn write_plain_float(out: &mut String, f: f64) {
    use std::fmt::Write;
    if f.is_nan() {
        out.push_str("NaN");
    } else if f.is_infinite() {
        out.push_str(if f > 0.0 { "+Inf" } else { "-Inf" });
    } else {
        let _ = write!(out, "{f}");
    }
}

/// `encoding/json`'s encoding of `float64(t_ms) / 1000`: the shortest
/// round-trip decimal. Its exponent form needs a magnitude below 1e-6 or
/// from 1e21, which millisecond timestamps in `i64` never reach.
pub fn write_seconds(out: &mut String, t_ms: i64) {
    use std::fmt::Write;
    let _ = write!(out, "{}", t_ms as f64 / 1000.0);
}

/// A JSON string as jsoniter's standard-library-compatible mode writes it,
/// which Go uses for errors: HTML-sensitive characters, control characters
/// and the JavaScript line separators are escaped.
pub fn write_string(out: &mut String, s: &str) {
    escape(out, s, false, true);
}

/// A JSON string as Go's `encoding/json` writes it, which Go uses for a
/// string result. It differs from [`write_string`] only in writing `\b`
/// and `\f` as short escapes.
pub fn write_std_string(out: &mut String, s: &str) {
    escape(out, s, true, true);
}

fn escape(out: &mut String, s: &str, short_b_f: bool, escape_html: bool) {
    use std::fmt::Write;
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' if short_b_f => out.push_str("\\b"),
            '\u{c}' if short_b_f => out.push_str("\\f"),
            '<' | '>' | '&' if escape_html => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            '\u{2028}' | '\u{2029}' => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c if u32::from(c) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn float(f: f64) -> String {
        let mut s = String::new();
        write_float(&mut s, f);
        s
    }

    fn timestamp(t: i64) -> String {
        let mut s = String::new();
        write_timestamp(&mut s, t);
        s
    }

    fn string(v: &str) -> String {
        let mut s = String::new();
        write_string(&mut s, v);
        s
    }

    #[test]
    fn floats_match_go() {
        assert_eq!(float(1.0), "1");
        assert_eq!(float(0.0), "0");
        assert_eq!(float(-0.0), "-0");
        assert_eq!(float(1.5), "1.5");
        assert_eq!(float(0.1), "0.1");
        assert_eq!(float(123_456_789.0), "123456789");
        assert_eq!(float(1e-6), "0.000001");
        assert_eq!(float(1e-7), "1e-07");
        assert_eq!(float(-2.5e-10), "-2.5e-10");
        assert_eq!(float(1e20), "100000000000000000000");
        assert_eq!(float(1e21), "1e+21");
        assert_eq!(float(1.2345e300), "1.2345e+300");
        assert_eq!(float(f64::NAN), "NaN");
        assert_eq!(float(f64::INFINITY), "+Inf");
        assert_eq!(float(f64::NEG_INFINITY), "-Inf");
    }

    #[test]
    fn timestamps_match_go() {
        assert_eq!(timestamp(0), "0");
        assert_eq!(timestamp(1_700_000_000_000), "1700000000");
        assert_eq!(timestamp(1_700_000_000_500), "1700000000.500");
        assert_eq!(timestamp(1_700_000_000_005), "1700000000.005");
        assert_eq!(timestamp(-1_500), "-1.500");
        assert_eq!(timestamp(-5), "-0.005");
    }

    #[test]
    fn strings_are_escaped_like_jsoniter() {
        assert_eq!(string("up"), r#""up""#);
        assert_eq!(string("a\"b\\c"), r#""a\"b\\c""#);
        assert_eq!(string("a\nb\tc\r"), r#""a\nb\tc\r""#);
        assert_eq!(string("<&>"), r#""\u003c\u0026\u003e""#);
        assert_eq!(string("\u{1}\u{1f}"), r#""\u0001\u001f""#);
        assert_eq!(string("a\u{2028}b\u{2029}"), r#""a\u2028b\u2029""#);
        assert_eq!(string("ünïcødé"), r#""ünïcødé""#);
        assert_eq!(string("\u{8}\u{c}"), r#""\u0008\u000c""#);
        let mut std = String::new();
        write_std_string(&mut std, "\u{8}\u{c}<\u{1}");
        assert_eq!(std, r#""\b\f\u003c\u0001""#);
    }

    #[test]
    fn labels_match_jsoniter_write_string_without_html_escaping() {
        let s = Series::new(
            &[
                ("__name__", "up"),
                ("expr", "a < b && c > d"),
                ("sep", "x\u{2028}y"),
            ],
            vec![0],
            vec![1.0],
        )
        .unwrap();
        let mut out = String::new();
        write_labels(&mut out, &s);
        assert_eq!(
            out,
            r#"{"__name__":"up","expr":"a < b && c > d","sep":"x\u2028y"}"#
        );
    }

    #[test]
    fn scalar_parts_match_encoding_json() {
        let mut s = String::new();
        write_seconds(&mut s, 1_700_000_100_500);
        s.push(' ');
        write_seconds(&mut s, 1_700_000_100_000);
        s.push(' ');
        write_seconds(&mut s, -5);
        assert_eq!(s, "1700000100.5 1700000100 -0.005");
        let mut s = String::new();
        for f in [1e-7, 1e21, f64::NAN, f64::NEG_INFINITY, 2.5] {
            write_plain_float(&mut s, f);
            s.push(' ');
        }
        assert_eq!(s, "0.0000001 1000000000000000000000 NaN -Inf 2.5 ");
    }

    #[test]
    fn times_parse_like_go() {
        assert_eq!(parse_time("1700000000"), Ok(1_700_000_000_000));
        assert_eq!(parse_time("1700000000.123"), Ok(1_700_000_000_123));
        assert_eq!(parse_time("1700000000.1234"), Ok(1_700_000_000_123));
        assert_eq!(parse_time("1700000000.9996"), Ok(1_700_000_001_000));
        assert_eq!(parse_time("-1.5"), Ok(-1_500));
        assert_eq!(parse_time("1e3"), Ok(1_000_000));
        assert_eq!(parse_time("2023-11-14T22:13:20Z"), Ok(1_700_000_000_000));
        assert_eq!(
            parse_time("2023-11-14T23:13:20.5+01:00"),
            Ok(1_700_000_000_500)
        );
        assert_eq!(
            parse_time("2023-11-14T22:13:20.123456789-01:30"),
            Ok(1_700_005_400_123)
        );
        assert_eq!(parse_time("1969-12-31T23:59:59.9995Z"), Ok(-1));
        assert_eq!(parse_time("0000-01-01T00:00:00Z"), Ok(-62_167_219_200_000));
        assert_eq!(
            parse_time("9999-12-31T23:59:59.999Z"),
            Ok(253_402_300_799_999)
        );
        assert_eq!(
            parse_time("2023-11-14T22:13:20+24:00"),
            Ok(1_699_913_600_000)
        );
        assert_eq!(
            parse_time("2023-11-14T22:13:20.1234567891Z"),
            Ok(1_700_000_000_123)
        );
        assert_eq!(parse_time("2023-11-14T22:13:20,05Z"), Ok(1_700_000_000_050));
        assert_eq!(parse_time("2023-11-14T2:13:20Z"), Ok(1_699_928_000_000));
        assert_eq!(
            parse_time("2023-11-14T22:13:20-24:60"),
            Ok(1_700_090_000_000)
        );
        assert_eq!(
            parse_time("-292273086-05-16T16:47:06Z"),
            Ok(-9_223_309_901_257_974_000)
        );
        assert_eq!(
            parse_time("292277025-08-18T07:12:54.999999999Z"),
            Ok(9_223_309_901_257_974_999)
        );
        assert!(parse_time("yesterday").is_err());
        assert!(parse_time("NaN").is_err());
        assert!(parse_time("1e300").is_err());
    }

    #[test]
    fn rfc3339_times_go_rejects_fail() {
        for s in [
            "2023-11-14",
            "2023-11-14T22:13Z",
            "2023-11-14T22:13:20",
            "2023-11-14T22:13:2Z",
            "2023-11-14T22:13:20.Z",
            "2023-11-14T22:13:20.5x",
            "2023-11-14T22:13:20.5xZ",
            "2023-11-14T22:13:20.5,5Z",
            "2023-11-14T22:1:20Z",
            "2023-11-14T022:13:20Z",
            "2023-11-14t22:13:20Z",
            "2023-11-14T22:13:20z",
            "2023-11-14 22:13:20Z",
            " 2023-11-14T22:13:20Z",
            "2023-11-14T22:13:20Z ",
            "+2023-11-14T22:13:20Z",
            "+023-11-14T22:13:20Z",
            "2023- 1-14T22:13:20Z",
            "2023-02-29T00:00:00Z",
            "2023-11-14T24:00:00Z",
            "2016-12-31T23:59:60Z",
            "2023-11-14T22:13:20+01",
            "2023-11-14T22:13:20+0100",
            "2023-11-14T22:13:20+01:00:00",
            "2023-11-14T22:13:20+01:00Z",
            "Z",
            "abc",
            "é01:00",
            "2023-11-14T22:13:20+25:00",
            "2023-11-14T22:13:20+01:61",
            "2023-11-14T22:13:20 01:00",
            "2023-11-14T22:13:20++1:00",
            "2023-11-14T22:13:20-25:00",
            "2023-11-14T22:13:20+01:00[Europe/Warsaw]",
            "10000-01-01T00:00:00Z",
            "２023-11-14T22:13:20Z",
        ] {
            assert!(parse_time(s).is_err(), "{s:?}");
        }
    }

    #[test]
    fn body_parameters_win_over_url_parameters() {
        let params = QueryParams::parse(
            &Method::POST,
            Some("application/x-www-form-urlencoded; charset=utf-8"),
            "query=from_url&time=1",
            b"query=sum%28up%29+by+%28job%29",
        );
        assert_eq!(params.query.as_deref(), Some("sum(up) by (job)"));
        assert_eq!(params.time.as_deref(), Some("1"));
    }

    #[test]
    fn get_ignores_the_body() {
        let params = QueryParams::parse(
            &Method::GET,
            Some("application/x-www-form-urlencoded"),
            "query=up",
            b"query=down",
        );
        assert_eq!(params.query.as_deref(), Some("up"));
        assert_eq!(params.time, None);
    }
}
