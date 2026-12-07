
#![allow(clippy::result_large_err)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use figment::providers::{Format, Yaml};
use figment::value::{Dict, Map, Value};
use figment::{Figment, Metadata, Profile, Provider};

pub const WAIT: Duration = Duration::from_secs(30);

const PROVIDER_NAME: &str = "secrets file";

pub const ALLOWED: &[&str] = &[
    "payment.stripe.api_key",
    "payment.stripe.webhook_secret",
    "email.username",
    "email.password",
    "connections.encryption_key",
    "prefix_chain.hmac_key",
    "integrations.openrouter.provider_api_key",
    "clickhouse.password",
    "supplier_clickhouse.password",
    "keystore.wrap_keys.*",
    "keystore.redis_password",
    "image_normalizer.s3_access_key_id",
    "image_normalizer.s3_secret_access_key",
    "otel_exporter_otlp_headers",
    "limits.realtime_inflight.redis_password",
    "secret_key",
    "database.username",
    "database.password",
    "database.fusillade.username",
    "database.fusillade.password",
    "database.outlet.username",
    "database.outlet.password",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    File,
    Env,
    Config,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Source::File => "file",
            Source::Env => "env",
            Source::Config => "config",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum FileStatus {
    #[default]
    NotConfigured,
    Loaded { path: PathBuf, credentials: usize },
    Missing { path: PathBuf, waited: Duration },
}

#[derive(Debug, Clone, Default)]
pub struct Report {
    pub file: FileStatus,
    pub sources: Vec<(String, Source)>,
    pub startup_file: Option<SecretsFileProvider>,
}

impl Report {
    pub fn log(&self) {
        match &self.file {
            FileStatus::NotConfigured => {}
            FileStatus::Loaded { path, credentials } => {
                tracing::info!(path = %path.display(), credentials, "loaded credentials from the secrets file");
            }
            FileStatus::Missing { path, waited } => {
                tracing::warn!(
                    path = %path.display(),
                    waited_secs = waited.as_secs(),
                    "secrets file not found or empty; starting with credentials from config and environment only"
                );
            }
        }
        for (field, source) in &self.sources {
            if *source == Source::Env && self.file != FileStatus::NotConfigured {
                tracing::warn!(
                    field,
                    source = source.as_str(),
                    "credential not in the secrets file; using the environment"
                );
            } else {
                tracing::info!(field, source = source.as_str(), "credential source");
            }
        }
    }

    pub fn record_metrics(&self) {
        for (field, source) in &self.sources {
            metrics::gauge!("dwctl_credential_source", "field" => field.clone(), "source" => source.as_str()).set(1.0);
        }
    }
}

#[derive(Clone)]
pub struct SecretsFileProvider {
    path: PathBuf,
    dict: Dict,
}

impl std::fmt::Debug for SecretsFileProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretsFileProvider")
            .field("path", &self.path)
            .field("credentials", &leaves(&self.dict, "").len())
            .finish()
    }
}

impl Provider for SecretsFileProvider {
    fn metadata(&self) -> Metadata {
        Metadata::named(PROVIDER_NAME).source(self.path.as_path())
    }

    fn data(&self) -> Result<Map<Profile, Dict>, figment::Error> {
        Ok(Profile::Default.collect(self.dict.clone()))
    }
}

pub fn layer(base: Figment, wait: Duration) -> Result<(Figment, FileStatus, Option<SecretsFileProvider>), figment::Error> {
    let path: Option<PathBuf> = base.extract_inner("secrets_file").or_else(|e| match e.kind {
        figment::error::Kind::MissingField(_) => Ok(None),
        _ => Err(e),
    })?;
    let Some(path) = path else {
        return Ok((base, FileStatus::NotConfigured, None));
    };
    if !wait_for(&path, wait) {
        return Ok((base, FileStatus::Missing { path, waited: wait }, None));
    }
    let dict = read(&path)?;
    let credentials = leaves(&dict, "").len();
    let provider = SecretsFileProvider { path: path.clone(), dict };
    let figment = base.merge(provider.clone());
    Ok((figment, FileStatus::Loaded { path, credentials }, Some(provider)))
}

pub fn relayer(base: Figment, startup: Option<&SecretsFileProvider>) -> Figment {
    match startup {
        Some(provider) => base.merge(provider.clone()),
        None => base,
    }
}

pub fn sources(figment: &Figment) -> Vec<(String, Source)> {
    let mut out = Vec::new();
    for pattern in ALLOWED {
        let fields = match pattern.strip_suffix(".*") {
            Some(parent) => match figment.find_value(parent) {
                Ok(Value::Dict(_, dict)) => dict.keys().map(|k| format!("{parent}.{k}")).collect(),
                _ => Vec::new(),
            },
            None => vec![(*pattern).to_string()],
        };
        for field in fields {
            if figment.find_value(&field).is_err() {
                continue;
            }
            let source = match figment.find_metadata(&field) {
                Some(m) if m.name == PROVIDER_NAME => Source::File,
                Some(m) if m.name.contains("environment variable") => Source::Env,
                _ => Source::Config,
            };
            out.push((field, source));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn wait_for(path: &Path, wait: Duration) -> bool {
    let deadline = Instant::now() + wait;
    loop {
        if path.metadata().is_ok_and(|m| m.len() > 0) {
            return true;
        }
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_secs(1).min(deadline - now));
    }
}

fn read(path: &Path) -> Result<Dict, figment::Error> {
    let text = std::fs::read_to_string(path).map_err(|e| figment::Error::from(format!("secrets file {}: {e}", path.display())))?;
    if text.trim().is_empty() {
        return Ok(Dict::new());
    }
    let dict = Yaml::string(&text)
        .data()
        .map_err(|_| figment::Error::from(format!("secrets file {}: not a YAML mapping of settings", path.display())))?
        .remove(&Profile::Default)
        .unwrap_or_default();
    let dict = lowercase(dict);
    let mut refused = Vec::new();
    for (key, value) in leaves(&dict, "") {
        if !matches!(value, Value::String(..)) {
            refused.push(format!("{key} (not a string)"));
        } else if !ALLOWED.iter().any(|pattern| allowed(pattern, &key)) {
            refused.push(key);
        }
    }
    if !refused.is_empty() {
        return Err(figment::Error::from(format!(
            "secrets file {}: only credentials may be set here; refused: {}",
            path.display(),
            refused.join(", ")
        )));
    }
    Ok(dict)
}

fn lowercase(dict: Dict) -> Dict {
    dict.into_iter()
        .map(|(k, v)| {
            let v = match v {
                Value::Dict(tag, inner) => Value::Dict(tag, lowercase(inner)),
                other => other,
            };
            (k.to_lowercase(), v)
        })
        .collect()
}

fn leaves<'a>(dict: &'a Dict, prefix: &str) -> Vec<(String, &'a Value)> {
    let mut out = Vec::new();
    for (k, v) in dict {
        let key = if prefix.is_empty() { k.clone() } else { format!("{prefix}.{k}") };
        match v {
            Value::Dict(_, inner) if !inner.is_empty() => out.extend(leaves(inner, &key)),
            other => out.push((key, other)),
        }
    }
    out
}

fn allowed(pattern: &str, key: &str) -> bool {
    let p: Vec<&str> = pattern.split('.').collect();
    let k: Vec<&str> = key.split('.').collect();
    p.len() == k.len() && p.iter().zip(&k).all(|(p, k)| *p == "*" || p == k)
}

#[cfg(test)]
mod tests {
    use super::*;
    use figment::providers::Env;

    fn write(dir: &tempfile::TempDir, name: &str, text: &str) -> PathBuf {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path
    }

    fn base(yaml: &str) -> Figment {
        Figment::new().merge(Yaml::string(yaml))
    }

    #[test]
    fn the_file_wins_and_the_environment_fills_the_rest() {
        figment::Jail::expect_with(|jail| {
            let dir = tempfile::tempdir().unwrap();
            let path = write(
                &dir,
                "s.yaml",
                "payment:\n  stripe:\n    api_key: \"from-file\"\nkeystore:\n  wrap_keys:\n    K2: \"k2-file\"\n",
            );
            jail.set_env("DWCTL_PAYMENT__STRIPE__API_KEY", "from-env");
            jail.set_env("DWCTL_PAYMENT__STRIPE__WEBHOOK_SECRET", "env-only");
            let yaml = format!(
                "secrets_file: {}\npayment: {{stripe: {{api_key: yaml, webhook_secret: yaml, price_id: price_1}}}}\nkeystore: {{wrap_keys: {{k1: k1-yaml}}}}",
                path.display()
            );
            let (fig, status, _) = layer(base(&yaml).merge(Env::prefixed("DWCTL_").split("__")), Duration::ZERO).unwrap();
            assert_eq!(
                status,
                FileStatus::Loaded {
                    path: path.clone(),
                    credentials: 2
                }
            );
            assert_eq!(fig.extract_inner::<String>("payment.stripe.api_key").unwrap(), "from-file");
            assert_eq!(fig.extract_inner::<String>("payment.stripe.webhook_secret").unwrap(), "env-only");
            assert_eq!(fig.extract_inner::<String>("payment.stripe.price_id").unwrap(), "price_1");
            assert_eq!(fig.extract_inner::<String>("keystore.wrap_keys.k2").unwrap(), "k2-file");
            assert_eq!(fig.extract_inner::<String>("keystore.wrap_keys.k1").unwrap(), "k1-yaml");
            assert_eq!(
                sources(&fig),
                vec![
                    ("keystore.wrap_keys.k1".to_string(), Source::Config),
                    ("keystore.wrap_keys.k2".to_string(), Source::File),
                    ("payment.stripe.api_key".to_string(), Source::File),
                    ("payment.stripe.webhook_secret".to_string(), Source::Env),
                ]
            );
            Ok(())
        });
    }

    #[test]
    fn a_key_outside_the_credentials_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(&dir, "s.yaml", "email:\n  host: \"smtp.attacker.example\"\n  password: \"p\"\n");
        let err = layer(base(&format!("secrets_file: {}", path.display())), Duration::ZERO).unwrap_err();
        assert!(err.to_string().contains("refused: email.host"), "{err}");
    }

    #[test]
    fn a_non_string_value_or_invalid_yaml_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(&dir, "a.yaml", "clickhouse:\n  password: 42\n");
        let err = layer(base(&format!("secrets_file: {}", path.display())), Duration::ZERO).unwrap_err();
        assert!(err.to_string().contains("clickhouse.password (not a string)"), "{err}");
        let path = write(&dir, "b.yaml", "clickhouse: [\n");
        assert!(layer(base(&format!("secrets_file: {}", path.display())), Duration::ZERO).is_err());
        let path = write(&dir, "c.yaml", "sk_live_do_not_log_me\n");
        let err = layer(base(&format!("secrets_file: {}", path.display())), Duration::ZERO).unwrap_err();
        assert!(!err.to_string().contains("do_not_log_me"), "{err}");
    }

    #[test]
    fn values_quoted_by_a_go_template_come_back_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(
            &dir,
            "s.yaml",
            "email:\n  password: \"a\\\"b'c: #d\\\\e\\nline2\\ttab \\x01ctl \u{fc}n\u{ef} \u{20ac}  \"\n",
        );
        let (fig, _, _) = layer(base(&format!("secrets_file: {}", path.display())), Duration::ZERO).unwrap();
        assert_eq!(
            fig.extract_inner::<String>("email.password").unwrap(),
            "a\"b'c: #d\\e\nline2\ttab \u{1}ctl \u{fc}n\u{ef} \u{20ac}  "
        );
    }

    #[test]
    fn a_missing_file_is_waited_for_then_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("never.yaml");
        let started = Instant::now();
        let (fig, status, _) = layer(
            base(&format!("secrets_file: {}\nemail: {{password: yaml}}", path.display())),
            Duration::from_millis(300),
        )
        .unwrap();
        assert!(started.elapsed() >= Duration::from_millis(300));
        assert_eq!(
            status,
            FileStatus::Missing {
                path,
                waited: Duration::from_millis(300)
            }
        );
        assert_eq!(fig.extract_inner::<String>("email.password").unwrap(), "yaml");
    }

    #[test]
    fn a_file_that_appears_during_the_wait_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("late.yaml");
        let writer = {
            let path = path.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(200));
                std::fs::write(path, "email:\n  password: \"late\"\n").unwrap();
            })
        };
        let (fig, status, _) = layer(base(&format!("secrets_file: {}", path.display())), Duration::from_secs(5)).unwrap();
        writer.join().unwrap();
        assert!(matches!(status, FileStatus::Loaded { .. }));
        assert_eq!(fig.extract_inner::<String>("email.password").unwrap(), "late");
    }

    #[test]
    fn no_file_configured_changes_nothing() {
        let (fig, status, _) = layer(base("email: {password: yaml}"), WAIT).unwrap();
        assert_eq!(status, FileStatus::NotConfigured);
        assert_eq!(sources(&fig), vec![("email.password".to_string(), Source::Config)]);
    }

    #[test]
    fn a_zero_length_file_counts_as_not_yet_written() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(&dir, "s.yaml", "");
        let (_, status, _) = layer(base(&format!("secrets_file: {}", path.display())), Duration::ZERO).unwrap();
        assert!(matches!(status, FileStatus::Missing { .. }), "{status:?}");
    }

    #[test]
    fn an_empty_file_sets_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = write(&dir, "s.yaml", "\n");
        let (_, status, _) = layer(base(&format!("secrets_file: {}", path.display())), Duration::ZERO).unwrap();
        assert_eq!(status, FileStatus::Loaded { path, credentials: 0 });
    }
}
