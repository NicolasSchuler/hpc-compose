//! Early-warning Slurm `--signal` configuration and signal name parsing.

use anyhow::Result;
use serde::{Deserialize, Deserializer, Serialize, de};

use crate::spec::validation::SpecDuration;
use crate::spec_error::SpecError;

/// POSIX signal that Slurm's `--signal` may deliver to a job before its time
/// limit, restricted to the safe early-warning set.
// Manual `Serialize`/`Deserialize` below emit/accept uppercase names; keep the
// generated JSON Schema's enum values in sync so a published output schema
// matches the real serialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, schemars::JsonSchema)]
#[schemars(rename_all = "UPPERCASE")]
pub enum SignalName {
    /// `SIGHUP` (1).
    Hup,
    /// `SIGINT` (2).
    Int,
    /// `SIGQUIT` (3).
    Quit,
    /// `SIGUSR1` (10) — the conventional checkpoint/preemption signal.
    Usr1,
    /// `SIGUSR2` (12).
    Usr2,
    /// `SIGTERM` (15).
    Term,
}

/// Human-readable whitelist reused in the deserialization error.
const SIGNAL_NAME_WHITELIST: &str =
    "HUP, INT, QUIT, USR1, USR2, TERM (or the numeric aliases 1, 2, 3, 10, 12, 15)";

impl SignalName {
    /// Returns the canonical uppercase signal name (no `SIG` prefix).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hup => "HUP",
            Self::Int => "INT",
            Self::Quit => "QUIT",
            Self::Usr1 => "USR1",
            Self::Usr2 => "USR2",
            Self::Term => "TERM",
        }
    }

    /// Returns the token embedded into the `--signal` directive value.
    #[must_use]
    pub fn as_sbatch_token(self) -> &'static str {
        self.as_str()
    }

    /// Whether the batch teardown already installs an INT/TERM trap that
    /// performs graceful shutdown, so no extra forwarding trap is required.
    fn is_teardown_signal(self) -> bool {
        matches!(self, Self::Int | Self::Term)
    }

    fn from_name(value: &str) -> Option<Self> {
        match value {
            "HUP" => Some(Self::Hup),
            "INT" => Some(Self::Int),
            "QUIT" => Some(Self::Quit),
            "USR1" => Some(Self::Usr1),
            "USR2" => Some(Self::Usr2),
            "TERM" => Some(Self::Term),
            _ => None,
        }
    }

    fn from_number(value: u16) -> Option<Self> {
        match value {
            1 => Some(Self::Hup),
            2 => Some(Self::Int),
            3 => Some(Self::Quit),
            10 => Some(Self::Usr1),
            12 => Some(Self::Usr2),
            15 => Some(Self::Term),
            _ => None,
        }
    }
}

impl Serialize for SignalName {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

/// Accepts either the signal name (`USR1`) or its numeric alias (`10`) before
/// the whitelist is enforced, mirroring `MpiType`'s manual parse.
#[derive(Deserialize)]
#[serde(untagged)]
enum RawSignalName {
    Text(String),
    Num(u16),
}

impl<'de> Deserialize<'de> for SignalName {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawSignalName::deserialize(deserializer)?;
        let (resolved, got) = match raw {
            RawSignalName::Text(text) => {
                let normalized = text.trim().to_ascii_uppercase();
                let resolved = Self::from_name(&normalized)
                    .or_else(|| normalized.parse::<u16>().ok().and_then(Self::from_number));
                (resolved, text)
            }
            RawSignalName::Num(number) => (Self::from_number(number), number.to_string()),
        };
        resolved.ok_or_else(|| {
            de::Error::custom(format!(
                "unsupported slurm.signal.name '{got}'; use one of {SIGNAL_NAME_WHITELIST}"
            ))
        })
    }
}

/// Which process the `--signal` reaches.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum SignalShellTarget {
    /// Deliver straight to each service's job step (no directive prefix). The
    /// application handles the signal itself; no trap is rendered.
    #[default]
    Step,
    /// Deliver only to the batch shell (`B:` prefix); a non-exiting forwarding
    /// trap relays the signal to the running services.
    Batch,
}

/// First-class Slurm `--signal` early-warning configuration.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SignalConfig {
    /// Early-warning POSIX signal delivered before walltime expiry.
    pub name: SignalName,
    /// Lead time before the Slurm walltime limit (`1..=65535` seconds).
    pub at: SpecDuration,
    /// Delivery target (`step` directly or `batch` shell with forwarding trap).
    #[serde(default)]
    pub shell: SignalShellTarget,
}

impl SignalConfig {
    /// Returns the signal lead time in seconds.
    #[must_use]
    pub const fn at_seconds(&self) -> u64 {
        self.at.as_seconds()
    }

    /// Validates the `at` bound.
    ///
    /// # Errors
    ///
    /// Returns an error when `at` is outside Slurm's supported
    /// `1..=65535` range (`0` is rejected because it defeats the early warning).
    pub fn validate(&self) -> Result<()> {
        let secs = self.at.as_seconds();
        if !(1..=65_535).contains(&secs) {
            return Err(SpecError::SignalDelayOutOfRange { value: secs }.into());
        }
        Ok(())
    }

    /// Returns the signal name a batch-shell forwarding trap must install, or
    /// `None` when no extra trap is needed: step delivery reaches the job step
    /// directly, and a batch INT/TERM is already handled by the teardown traps.
    #[must_use]
    pub fn extra_trap_target(&self) -> Option<&'static str> {
        (self.shell == SignalShellTarget::Batch && !self.name.is_teardown_signal())
            .then(|| self.name.as_sbatch_token())
    }
}
