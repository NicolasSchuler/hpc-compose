//! Sharded unit test suite for `src/mcp/`.

use std::fs;
use std::io::BufRead;
use std::path::{Path, PathBuf};

use serde_json::Value as JsonValue;

use super::tools::McpServerConfig;
use crate::process::DEFAULT_CLI_TIMEOUT;

mod cli_runner;
mod fs_scope;
mod log_window;
mod protocol;
mod scrub;
mod tools;

pub(super) fn test_config(
    bin: impl Into<String>,
    project_root: PathBuf,
    archive_root: Option<PathBuf>,
    allow_log_windows: bool,
) -> McpServerConfig {
    McpServerConfig {
        hpc_compose_bin: bin.into(),
        project_root,
        archive_root,
        compose_files: Vec::new(),
        allow_log_windows,
        cli_timeout: DEFAULT_CLI_TIMEOUT,
    }
}

#[cfg(unix)]
pub(super) fn write_test_script(path: &Path, body: &str) {
    use std::os::unix::fs::PermissionsExt;

    #[cfg(target_os = "macos")]
    {
        use std::sync::atomic::{AtomicU64, Ordering};
        static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
        if body.starts_with("#!/bin/sh\n") {
            let cache_dir = std::env::temp_dir().join("hpc-compose-test-trampolines-v1");
            if fs::create_dir_all(&cache_dir).is_ok()
                && fs::symlink_metadata(&cache_dir)
                    .map(|m| m.is_dir())
                    .unwrap_or(false)
                && fs::set_permissions(&cache_dir, fs::Permissions::from_mode(0o700)).is_ok()
            {
                let tramp = cache_dir.join("tramp-sh");
                if fs::symlink_metadata(&tramp).is_err() {
                    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
                    let tmp = cache_dir.join(format!(".tramp-sh.tmp.{}.{seq}", std::process::id()));
                    if fs::write(&tmp, "#!/bin/sh\nexec /bin/sh \"$0.body\" \"$@\"\n").is_ok()
                        && fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755)).is_ok()
                    {
                        let _ = fs::hard_link(&tmp, &tramp).or_else(|_| fs::rename(&tmp, &tramp));
                    }
                    let _ = fs::remove_file(&tmp);
                }
                let mut body_os = path.as_os_str().to_os_string();
                body_os.push(".body");
                let body_path = PathBuf::from(body_os);
                if fs::write(&body_path, body).is_ok()
                    && fs::set_permissions(&body_path, fs::Permissions::from_mode(0o644)).is_ok()
                {
                    let _ = fs::remove_file(path);
                    if fs::hard_link(&tramp, path).is_ok()
                        || std::os::unix::fs::symlink(&tramp, path).is_ok()
                    {
                        return;
                    }
                    let _ = fs::remove_file(&body_path);
                }
            }
        }
    }
    let _ = fs::remove_file(path);
    fs::write(path, body).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

pub(super) struct ChunkedReader<'a> {
    pub(super) data: &'a [u8],
    pub(super) pos: usize,
    pub(super) chunk: usize,
    pub(super) eintr_once: bool,
    pub(super) fail_eof: bool,
}

impl std::io::Read for ChunkedReader<'_> {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        unreachable!()
    }
}

impl BufRead for ChunkedReader<'_> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        if !self.eintr_once {
            self.eintr_once = true;
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "retry",
            ));
        }
        if self.pos >= self.data.len() {
            if self.fail_eof {
                return Err(std::io::Error::other("broken pipe"));
            }
            return Ok(&[]);
        }
        let end = (self.pos + self.chunk).min(self.data.len());
        Ok(&self.data[self.pos..end])
    }

    fn consume(&mut self, amt: usize) {
        self.pos = (self.pos + amt).min(self.data.len());
    }
}

pub(super) fn assert_matches_json_schema(value: &JsonValue, schema: &JsonValue, path: &str) {
    if let Some(ty) = schema.get("type") {
        let allowed: Vec<&str> = match ty {
            JsonValue::String(s) => vec![s.as_str()],
            JsonValue::Array(arr) => arr.iter().filter_map(JsonValue::as_str).collect(),
            _ => Vec::new(),
        };
        let matches_type = allowed.iter().any(|t| match *t {
            "object" => value.is_object(),
            "array" => value.is_array(),
            "string" => value.is_string(),
            "boolean" => value.is_boolean(),
            "null" => value.is_null(),
            "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
            "number" => value.is_number(),
            _ => false,
        });
        assert!(
            matches_type,
            "schema type mismatch at {path}: expected {allowed:?}, got {value}"
        );
    }
    if let Some(min) = schema.get("minimum").and_then(JsonValue::as_f64)
        && let Some(num) = value.as_f64()
    {
        assert!(
            num >= min,
            "schema minimum mismatch at {path}: {num} < {min}"
        );
    }
    if let Some(obj) = value.as_object() {
        if let Some(required) = schema.get("required").and_then(JsonValue::as_array) {
            for key in required.iter().filter_map(JsonValue::as_str) {
                assert!(
                    obj.contains_key(key),
                    "missing required key '{key}' at {path} in {value}"
                );
            }
        }
        if let Some(props) = schema.get("properties").and_then(JsonValue::as_object) {
            for (key, prop_schema) in props {
                if let Some(prop_val) = obj.get(key) {
                    assert_matches_json_schema(prop_val, prop_schema, &format!("{path}.{key}"));
                }
            }
        }
    }
    if let Some(arr) = value.as_array()
        && let Some(item_schema) = schema.get("items")
    {
        for (idx, item) in arr.iter().enumerate() {
            assert_matches_json_schema(item, item_schema, &format!("{path}[{idx}]"));
        }
    }
}
