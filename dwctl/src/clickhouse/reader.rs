
use std::fmt;
use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, Utc};
use reqwest::header::CONTENT_TYPE;
use serde::de::{self, DeserializeOwned};
use serde::{Deserialize, Deserializer, Serialize};
use url::Url;

use super::{ClickHouseError, ERROR_BODY_LIMIT, KEY_HEADER, USER_HEADER, default_database, is_identifier, redact_url};

const DEFAULT_READER_TIMEOUT_SECS: u64 = 30;

fn default_reader_timeout_secs() -> u64 {
    DEFAULT_READER_TIMEOUT_SECS
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SupplierClickhouseConfig {
    #[serde(alias = "url")]
    pub endpoint_url: String,
    #[serde(default = "default_database")]
    pub database: String,
    #[serde(alias = "username")]
    pub user: String,
    #[serde(skip_serializing)]
    pub password: String,
    #[serde(default = "default_reader_timeout_secs")]
    pub timeout_secs: u64,
}

impl fmt::Debug for SupplierClickhouseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SupplierClickhouseConfig")
            .field("endpoint_url", &redact_url(&self.endpoint_url))
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("timeout_secs", &self.timeout_secs)
            .finish()
    }
}

impl SupplierClickhouseConfig {
    pub fn validate(&self) -> Result<(), String> {
        let url = Url::parse(self.endpoint_url.trim()).map_err(|e| format!("supplier_clickhouse.endpoint_url is not a valid URL: {e}"))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(format!("supplier_clickhouse.endpoint_url must be http(s), got {:?}", url.scheme()));
        }
        if !is_identifier(&self.database) {
            return Err(format!(
                "supplier_clickhouse.database {:?} is not a plain identifier",
                self.database
            ));
        }
        if self.user.trim().is_empty() {
            return Err("supplier_clickhouse.user is empty".to_string());
        }
        if self.password.is_empty() {
            return Err("supplier_clickhouse.password is empty (set DWCTL_SUPPLIER_CLICKHOUSE__PASSWORD)".to_string());
        }
        if url.password().is_some() || !url.username().is_empty() {
            return Err(
                "supplier_clickhouse.endpoint_url must not embed credentials; use supplier_clickhouse.user and supplier_clickhouse.password"
                    .to_string(),
            );
        }
        if self.timeout_secs == 0 {
            return Err("supplier_clickhouse.timeout_secs must be greater than 0".to_string());
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct ClickHouseReader {
    http: reqwest::Client,
    endpoint: Url,
    database: String,
    user: String,
    password: String,
    timeout: Duration,
}

impl fmt::Debug for ClickHouseReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClickHouseReader")
            .field("endpoint", &redact_url(self.endpoint.as_str()))
            .field("database", &self.database)
            .field("user", &self.user)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl ClickHouseReader {
    pub fn from_config(config: &SupplierClickhouseConfig) -> Result<Self, ClickHouseError> {
        config.validate().map_err(ClickHouseError::Config)?;
        let endpoint = Url::parse(config.endpoint_url.trim()).map_err(|e| ClickHouseError::Config(e.to_string()))?;
        let timeout = Duration::from_secs(config.timeout_secs);
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .map_err(ClickHouseError::Transport)?;
        Ok(Self {
            http,
            endpoint,
            database: config.database.clone(),
            user: config.user.clone(),
            password: config.password.clone(),
            timeout,
        })
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    fn query_url(&self, params: &[(&str, String)]) -> Result<Url, ClickHouseError> {
        let mut url = self.endpoint.clone();
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("max_execution_time", &self.timeout.as_secs().max(1).to_string());
            for (name, value) in params {
                if !is_identifier(name) {
                    return Err(ClickHouseError::Config(format!(
                        "query parameter name {name:?} is not a plain identifier"
                    )));
                }
                pairs.append_pair(&format!("param_{name}"), value);
            }
        }
        Ok(url)
    }

    pub async fn query_json<T: DeserializeOwned>(&self, sql: &str, params: &[(&str, String)]) -> Result<Vec<T>, ClickHouseError> {
        let url = self.query_url(params)?;
        let trimmed = sql.trim_end().trim_end_matches(';').trim_end();
        let body = if trimmed.to_ascii_lowercase().ends_with("format jsoneachrow") {
            trimmed.to_string()
        } else {
            format!("{trimmed}\nFORMAT JSONEachRow")
        };

        let response = self
            .http
            .post(url)
            .header(USER_HEADER, &self.user)
            .header(KEY_HEADER, &self.password)
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(body)
            .send()
            .await?;

        let status = response.status();
        if !status.is_success() {
            let mut err_body = response.text().await.unwrap_or_default();
            if err_body.len() > ERROR_BODY_LIMIT {
                let mut cut = ERROR_BODY_LIMIT;
                while !err_body.is_char_boundary(cut) {
                    cut -= 1;
                }
                err_body.truncate(cut);
                err_body.push('…');
            }
            return Err(ClickHouseError::Status {
                status: status.as_u16(),
                body: err_body,
            });
        }

        let text = response.text().await?;
        let mut rows = Vec::new();
        for (idx, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let row = serde_json::from_str::<T>(line).map_err(|e| ClickHouseError::Deserialize(format!("line {}: {e}", idx + 1)))?;
            rows.push(row);
        }
        Ok(rows)
    }
}

pub fn format_ch_datetime64_utc(dt: DateTime<Utc>) -> String {
    dt.format("%Y-%m-%d %H:%M:%S%.3f").to_string()
}

pub fn deserialize_ch_datetime<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    parse_ch_datetime(&raw).ok_or_else(|| de::Error::custom(format!("invalid ClickHouse datetime: {raw:?}")))
}

pub fn parse_ch_datetime(raw: &str) -> Option<DateTime<Utc>> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S%.f") {
        return Some(naive.and_utc());
    }
    if let Ok(naive) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S") {
        return Some(naive.and_utc());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{body_string_contains, header, method, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn sample_config(endpoint_url: String) -> SupplierClickhouseConfig {
        SupplierClickhouseConfig {
            endpoint_url,
            database: default_database(),
            user: "dwctl_supplier".to_string(),
            password: "reader-secret".to_string(),
            timeout_secs: 15,
        }
    }

    #[test]
    fn config_validates_fields_and_redacts_secrets() {
        let valid = sample_config("https://example.clickhouse.cloud:8443".to_string());
        assert!(valid.validate().is_ok());

        let dbg = format!("{valid:?}");
        assert!(dbg.contains("<redacted>"));
        assert!(!dbg.contains("reader-secret"));

        let dumped = serde_json::to_string(&valid).unwrap();
        assert!(!dumped.contains("reader-secret"));

        let mut bad = valid.clone();
        bad.timeout_secs = 0;
        assert!(bad.validate().unwrap_err().contains("timeout_secs"));

        let mut bad = valid.clone();
        bad.endpoint_url = "https://alice:s3cret@example.clickhouse.cloud:8443".to_string();
        assert!(bad.validate().unwrap_err().contains("embed credentials"));
        let bad_dbg = format!("{bad:?}");
        assert!(!bad_dbg.contains("s3cret") && !bad_dbg.contains("alice"), "{bad_dbg}");

        let mut bad = valid.clone();
        bad.database = "clay; DROP".to_string();
        assert!(bad.validate().unwrap_err().contains("identifier"));

        let mut bad = valid;
        bad.password.clear();
        assert!(bad.validate().unwrap_err().contains("password"));
    }

    #[test]
    fn config_accepts_url_and_username_aliases() {
        let cfg: SupplierClickhouseConfig = serde_json::from_value(serde_json::json!({
            "url": "https://example.clickhouse.cloud:8443",
            "username": "dwctl_supplier",
            "password": "pw"
        }))
        .unwrap();
        assert_eq!(cfg.endpoint_url, "https://example.clickhouse.cloud:8443");
        assert_eq!(cfg.database, "clay");
        assert_eq!(cfg.user, "dwctl_supplier");
        assert_eq!(cfg.timeout_secs, 30);
    }

    #[test]
    fn parses_clickhouse_datetime_formats() {
        let expected = DateTime::parse_from_rfc3339("2026-12-02T19:30:00Z").unwrap().with_timezone(&Utc);
        assert_eq!(parse_ch_datetime("2026-12-02T19:30:00Z"), Some(expected));
        assert_eq!(parse_ch_datetime("2026-12-02 19:30:00"), Some(expected));
        assert_eq!(parse_ch_datetime("2026-12-02 19:30:00.000"), Some(expected));
        assert_eq!(format_ch_datetime64_utc(expected), "2026-12-02 19:30:00.000");
        assert_eq!(parse_ch_datetime("not-a-date"), None);
    }

    #[derive(Debug, Deserialize, PartialEq)]
    struct TestRow {
        site: String,
        #[serde(deserialize_with = "deserialize_ch_datetime")]
        ts: DateTime<Utc>,
        value: f64,
    }

    #[tokio::test]
    async fn query_json_sends_params_and_parses_json_each_row() {
        let server = MockServer::start().await;
        let ndjson = concat!(
            "{\"site\":\"us-east-1\",\"ts\":\"2026-12-02 19:30:00.000\",\"value\":12.5}\n",
            "{\"site\":\"eu-west-1\",\"ts\":\"2026-12-02T19:31:00Z\",\"value\":4.0}\n"
        );

        Mock::given(method("POST"))
            .and(header("x-clickhouse-user", "dwctl_supplier"))
            .and(header("x-clickhouse-key", "reader-secret"))
            .and(query_param("max_execution_time", "15"))
            .and(query_param("param_supplier", "acme"))
            .and(query_param("param_site", "all"))
            .and(body_string_contains("FORMAT JSONEachRow"))
            .respond_with(ResponseTemplate::new(200).set_body_string(ndjson))
            .expect(1)
            .mount(&server)
            .await;

        let reader = ClickHouseReader::from_config(&sample_config(server.uri())).unwrap();
        let rows: Vec<TestRow> = reader
            .query_json(
                "SELECT site, ts, value FROM clay.test WHERE supplier = {supplier:String}",
                &[("supplier", "acme".to_string()), ("site", "all".to_string())],
            )
            .await
            .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].site, "us-east-1");
        assert_eq!(rows[0].value, 12.5);
        assert_eq!(rows[1].site, "eu-west-1");
        assert_eq!(rows[1].value, 4.0);
    }

    #[tokio::test]
    async fn query_json_rejects_invalid_param_name() {
        let reader = ClickHouseReader::from_config(&sample_config("http://127.0.0.1:1".to_string())).unwrap();
        let err = reader
            .query_json::<serde_json::Value>("SELECT 1", &[("bad name", "x".to_string())])
            .await
            .unwrap_err();
        assert!(matches!(err, ClickHouseError::Config(_)));
    }

    #[tokio::test]
    async fn query_json_maps_http_error_to_status_variant() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(403).set_body_string("Code: 164. Cannot execute query in readonly mode"))
            .mount(&server)
            .await;

        let reader = ClickHouseReader::from_config(&sample_config(server.uri())).unwrap();
        let err = reader.query_json::<serde_json::Value>("SELECT 1", &[]).await.unwrap_err();
        match err {
            ClickHouseError::Status { status, body } => {
                assert_eq!(status, 403);
                assert!(body.contains("readonly"));
            }
            other => panic!("expected Status error, got {other:?}"),
        }
    }
}
