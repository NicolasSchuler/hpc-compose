//! Sampler wire-row DTOs, typed metric/device parsing, and custom JSON
//! deserializers tolerating both numeric and string-encoded telemetry values.

use std::path::Path;

use serde::Deserialize;

use crate::job::telemetry::CollectorStatus;

use super::CURRENT_SAMPLER_PROTOCOL;

/// Typed interpretation of a raw sampler numeric metric field.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum MetricReading {
    /// A finite numeric reading (after stripping optional `%`, `MiB`, or `W` suffixes).
    Value(f64),
    /// An explicit unavailable sentinel (`n/a`, `[N/A]`, `[Not Supported]`, `Not Supported`).
    NotAvailable,
    /// Absent, `null`, empty, or unparseable value.
    Missing,
}

impl MetricReading {
    /// Parses a raw string metric such as `"85"`, `"88.5 %"`, `"4096 MiB"`,
    /// `"185.5 W"`, `"n/a"`, or `"[N/A]"`.
    #[must_use]
    pub(crate) fn parse_str(raw: Option<&str>) -> Self {
        let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::Missing;
        };
        if text.eq_ignore_ascii_case("n/a")
            || text.eq_ignore_ascii_case("[n/a]")
            || text.eq_ignore_ascii_case("not supported")
            || text.eq_ignore_ascii_case("[not supported]")
        {
            return Self::NotAvailable;
        }
        let cleaned = text
            .strip_suffix('%')
            .or_else(|| text.strip_suffix("MiB"))
            .or_else(|| text.strip_suffix("mib"))
            .or_else(|| text.strip_suffix('W'))
            .unwrap_or(text)
            .trim();
        match cleaned.parse::<f64>() {
            Ok(value) if value.is_finite() => Self::Value(value),
            _ => Self::Missing,
        }
    }

    /// Parses a JSON number or metric string uniformly.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn parse_json(raw: Option<&serde_json::Value>) -> Self {
        match raw {
            None | Some(serde_json::Value::Null) => Self::Missing,
            Some(serde_json::Value::Number(num)) => num
                .as_f64()
                .filter(|v| v.is_finite())
                .map_or(Self::Missing, Self::Value),
            Some(serde_json::Value::String(text)) => Self::parse_str(Some(text.as_str())),
            Some(_) => Self::Missing,
        }
    }

    /// Returns the finite numeric value, if present.
    #[must_use]
    pub(crate) fn value(self) -> Option<f64> {
        match self {
            Self::Value(v) => Some(v),
            Self::NotAvailable | Self::Missing => None,
        }
    }

    /// Returns the finite numeric value when non-negative (`>= 0.0`).
    #[must_use]
    pub(crate) fn non_negative(self) -> Option<f64> {
        self.value().filter(|v| *v >= 0.0)
    }

    /// Returns a rounded non-negative integer value (for MiB/count readings).
    #[must_use]
    pub(crate) fn as_u64_rounded(self) -> Option<u64> {
        self.non_negative()
            .filter(|v| *v <= u64::MAX as f64)
            .map(|v| v.round() as u64)
    }
}

/// Typed kind of a GPU device row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum DeviceKind {
    /// A physical GPU board.
    Physical,
    /// A Multi-Instance GPU (MIG) slice row referencing a physical parent board.
    Mig,
}

impl DeviceKind {
    /// Classifies a raw wire `device_kind` field (`"mig"` -> `Mig`, everything
    /// else -> `Physical`).
    #[must_use]
    pub(crate) fn from_raw(raw: Option<&str>) -> Self {
        if raw.is_some_and(|s| s.trim().eq_ignore_ascii_case("mig")) {
            Self::Mig
        } else {
            Self::Physical
        }
    }

    /// Returns `true` for MIG slice rows.
    #[must_use]
    pub(crate) const fn is_mig(self) -> bool {
        matches!(self, Self::Mig)
    }
}

fn deserialize_opt_string_or_number<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct StringOrNumberVisitor;

    impl<'de> serde::de::Visitor<'de> for StringOrNumberVisitor {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a string, number, or null")
        }

        fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2: serde::Deserializer<'de>>(
            self,
            deserializer: D2,
        ) -> std::result::Result<Self::Value, D2::Error> {
            deserializer.deserialize_any(self)
        }

        fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }

        fn visit_string<E: serde::de::Error>(
            self,
            v: String,
        ) -> std::result::Result<Self::Value, E> {
            Ok(Some(v))
        }

        fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }

        fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }

        fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
    }

    deserializer.deserialize_option(StringOrNumberVisitor)
}

fn deserialize_opt_metric_f64<'de, D>(deserializer: D) -> std::result::Result<Option<f64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct MetricF64Visitor;

    impl<'de> serde::de::Visitor<'de> for MetricF64Visitor {
        type Value = Option<f64>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a number, metric string, or null")
        }

        fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_none<E: serde::de::Error>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D2: serde::Deserializer<'de>>(
            self,
            deserializer: D2,
        ) -> std::result::Result<Self::Value, D2::Error> {
            deserializer.deserialize_any(self)
        }

        fn visit_i64<E: serde::de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v as f64))
        }

        fn visit_u64<E: serde::de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v as f64))
        }

        fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
            Ok(v.is_finite().then_some(v))
        }

        fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
            Ok(MetricReading::parse_str(Some(v)).value())
        }
    }

    deserializer.deserialize_option(MetricF64Visitor)
}

#[derive(Debug, Clone, Deserialize)]
pub(in crate::job) struct SamplerMetaFile {
    #[serde(default)]
    pub(in crate::job) sampler_protocol: Option<u32>,
    pub(in crate::job) interval_seconds: u64,
    #[serde(default)]
    pub(in crate::job) coverage_summary_complete: bool,
    /// Exact byte length of `coverage.jsonl` at the moment `meta.json` was
    /// written (emitted by `metrics_core.bash` so coarse-mtime filesystems
    /// never miss same-second appends).
    #[serde(default)]
    pub(in crate::job) coverage_bytes: Option<u64>,
    pub(in crate::job) collectors: Vec<CollectorStatus>,
}

/// Returns `true` when `meta.json` carries complete sticky coverage summaries
/// written by the sampler AND `coverage.jsonl` has neither grown past
/// `meta.coverage_bytes` nor been modified after `meta.json`, allowing callers
/// to skip reading the full `coverage.jsonl` history.
pub(in crate::job) fn coverage_summary_is_current(
    meta: &SamplerMetaFile,
    meta_path: &Path,
    coverage_path: &Path,
) -> bool {
    if !meta.coverage_summary_complete {
        return false;
    }
    let Ok(cov_meta) = std::fs::metadata(coverage_path) else {
        return meta.coverage_bytes.is_none_or(|bytes| bytes == 0);
    };
    if !cov_meta.is_file() {
        return true;
    }
    if let Some(meta_bytes) = meta.coverage_bytes
        && cov_meta.len() != meta_bytes
    {
        return false;
    }
    if cov_meta.len() == 0 {
        return true;
    }
    let (Ok(meta_mtime), Ok(cov_mtime)) = (
        std::fs::metadata(meta_path).and_then(|m| m.modified()),
        cov_meta.modified(),
    ) else {
        return false;
    };
    cov_mtime <= meta_mtime
}

impl SamplerMetaFile {
    /// Returns a warning note if `sampler_protocol` is newer than
    /// [`CURRENT_SAMPLER_PROTOCOL`]. Legacy files without the field return
    /// `None`.
    #[must_use]
    pub(in crate::job) fn protocol_version_warning(&self) -> Option<String> {
        let version = self.sampler_protocol?;
        (version > CURRENT_SAMPLER_PROTOCOL).then(|| {
            format!(
                "metrics sampler protocol version {version} is newer than supported version {CURRENT_SAMPLER_PROTOCOL}; some fields may not be recognized"
            )
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct GpuDeviceSampleRow {
    pub(crate) sampled_at: String,
    #[serde(default)]
    pub(crate) node: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) rank: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) local_rank: Option<String>,
    #[serde(default)]
    pub(crate) service: Option<String>,
    #[serde(default)]
    pub(crate) collector: Option<String>,
    #[serde(default)]
    pub(crate) vendor: Option<String>,
    #[serde(default)]
    pub(crate) device_kind: Option<String>,
    #[serde(default)]
    pub(crate) parent_uuid: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) mig_gi_id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) mig_ci_id: Option<String>,
    #[serde(default)]
    pub(crate) mig_profile: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) index: Option<String>,
    #[serde(default)]
    pub(crate) uuid: Option<String>,
    #[serde(default)]
    pub(crate) name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) utilization_gpu: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) utilization_memory: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) memory_used_mib: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) memory_total_mib: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) temperature_c: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) power_draw_w: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_string_or_number")]
    pub(crate) power_limit_w: Option<String>,
}

impl GpuDeviceSampleRow {
    /// Typed device kind (`Physical` vs `Mig`).
    #[must_use]
    pub(crate) fn device_kind_typed(&self) -> DeviceKind {
        DeviceKind::from_raw(self.device_kind.as_deref())
    }

    /// Returns `true` when this row describes a MIG slice.
    #[must_use]
    pub(crate) fn is_mig(&self) -> bool {
        self.device_kind_typed().is_mig()
    }

    /// Returns the trimmed physical parent UUID when this row is a MIG slice
    /// that names its parent board.
    #[must_use]
    pub(crate) fn mig_parent_uuid(&self) -> Option<&str> {
        if !self.is_mig() {
            return None;
        }
        self.parent_uuid
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    }

    /// Returns `true` when this row is a MIG slice naming a physical parent GPU.
    #[must_use]
    pub(crate) fn has_mig_parent(&self) -> bool {
        self.mig_parent_uuid().is_some()
    }

    /// Parsed GPU compute utilization reading.
    #[must_use]
    pub(crate) fn utilization_gpu_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.utilization_gpu.as_deref())
    }

    /// Parsed GPU memory used (MiB) reading.
    #[must_use]
    pub(crate) fn memory_used_mib_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.memory_used_mib.as_deref())
    }

    /// Parsed GPU memory total capacity (MiB) reading.
    #[must_use]
    pub(crate) fn memory_total_mib_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.memory_total_mib.as_deref())
    }

    /// Parsed GPU board power draw (W) reading.
    #[must_use]
    pub(crate) fn power_draw_w_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.power_draw_w.as_deref())
    }

    /// Parsed GPU board power limit (W) reading.
    #[must_use]
    pub(crate) fn power_limit_w_reading(&self) -> MetricReading {
        MetricReading::parse_str(self.power_limit_w.as_deref())
    }

    /// Single-source metric-string parser accessible from outside `job` without
    /// duplicating suffix or sentinel rules.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn parse_metric_reading(raw: Option<&str>) -> MetricReading {
        MetricReading::parse_str(raw)
    }

    /// Decodes one JSONL line from `gpu.jsonl`, accepting both quoted strings
    /// and numeric JSON fields uniformly.
    #[must_use]
    pub(crate) fn from_json_line(line: &str) -> Option<Self> {
        let trimmed = line.trim();
        (!trimmed.is_empty())
            .then(|| serde_json::from_str::<Self>(trimmed).ok())
            .flatten()
    }
}

#[derive(Debug, Deserialize)]
pub(in crate::job) struct GpuProcessSampleRow {
    #[serde(rename = "sampled_at")]
    _sampled_at: String,
    #[serde(default)]
    pub(in crate::job) node: Option<String>,
    #[serde(default)]
    pub(in crate::job) rank: Option<String>,
    #[serde(default)]
    pub(in crate::job) local_rank: Option<String>,
    #[serde(default)]
    pub(in crate::job) service: Option<String>,
    #[serde(default)]
    pub(in crate::job) collector: Option<String>,
    pub(in crate::job) gpu_uuid: Option<String>,
    pub(in crate::job) pid: Option<String>,
    pub(in crate::job) process_name: Option<String>,
    pub(in crate::job) used_memory_mib: Option<String>,
    /// Raw `/proc/<pid>/cgroup` content captured live by the sampler with
    /// newlines condensed to `;`. Parsed here (not in the job) so the cgroup
    /// v1/v2 layouts stay unit-testable against fixtures.
    #[serde(default)]
    pub(in crate::job) cgroup: Option<String>,
    /// `SLURM_PROCID` read live from `/proc/<pid>/environ`, if readable.
    #[serde(default)]
    pub(in crate::job) slurm_procid: Option<String>,
    /// `SLURM_LOCALID` read live from `/proc/<pid>/environ`, if readable.
    #[serde(default)]
    pub(in crate::job) slurm_localid: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CpuSampleRow {
    #[serde(default)]
    pub(crate) sampled_at: Option<String>,
    #[serde(default)]
    pub(crate) node: Option<String>,
    #[serde(default, deserialize_with = "deserialize_opt_metric_f64")]
    pub(crate) cpu_util_pct: Option<f64>,
    #[serde(default)]
    pub(crate) core_count: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_opt_metric_f64")]
    pub(in crate::job) loadavg_1m: Option<f64>,
}

impl CpuSampleRow {
    /// Decodes one JSONL line from `cpu.jsonl`, accepting numeric or string
    /// metric values uniformly.
    #[must_use]
    pub(crate) fn from_json_line(line: &str) -> Option<Self> {
        let trimmed = line.trim();
        (!trimmed.is_empty())
            .then(|| serde_json::from_str::<Self>(trimmed).ok())
            .flatten()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(in crate::job) struct SlurmSampleRow {
    pub(in crate::job) sampled_at: String,
    pub(in crate::job) step_id: Option<String>,
    pub(in crate::job) ntasks: Option<String>,
    pub(in crate::job) ave_cpu: Option<String>,
    pub(in crate::job) ave_rss: Option<String>,
    pub(in crate::job) max_rss: Option<String>,
    pub(in crate::job) alloc_tres: Option<String>,
    pub(in crate::job) tres_usage_in_ave: Option<String>,
}
