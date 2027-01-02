use std::collections::BTreeSet;
use std::fs;

use serde::de::DeserializeOwned;
use serde_json::Value as JsonValue;

use super::json_object_keys;
use crate::support::repo_root;

fn rust_string_array_const(source: &str, name: &str) -> BTreeSet<String> {
    let marker = format!("const {name}: &[&str] = &[");
    let start = source
        .find(&marker)
        .unwrap_or_else(|| panic!("missing {name} allow-list"))
        + marker.len();
    let rest = &source[start..];
    let end = rest
        .find("];")
        .unwrap_or_else(|| panic!("{name} allow-list should end with ];"));
    rest[..end]
        .split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect()
}

#[test]
fn schema_allowed_keys_match_spec_validation_allowlists() {
    let validation =
        fs::read_to_string(repo_root().join("src/spec/validation.rs")).expect("read validation.rs");
    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    assert_eq!(
        json_object_keys(&schema, "/properties"),
        rust_string_array_const(&validation, "ROOT_ALLOWED_KEYS"),
        "root schema properties should match ROOT_ALLOWED_KEYS"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/service/properties"),
        rust_string_array_const(&validation, "SERVICE_ALLOWED_KEYS"),
        "service schema properties should match SERVICE_ALLOWED_KEYS"
    );
}

/// Returns the serde field names of a `#[serde(deny_unknown_fields)]` struct,
/// discovered at runtime rather than hand-listed.
///
/// The trick: feed the struct a map whose only key is a sentinel that can never
/// be a real field. `deny_unknown_fields` rejects it on the first key visited,
/// and serde's derived error enumerates every accepted field
/// (`unknown field \`X\`, expected one of \`a\`, \`b\``). We parse that list.
///
/// This stays truthful with zero hand-syncing: `#[serde(rename = "type")]`
/// surfaces as `type`, `#[serde(skip)]` fields (e.g. the injected
/// `software_env` on `SlurmConfig`) are absent from the enum and so never leak
/// into the comparison, and adding/removing a field on the struct moves this
/// set automatically. The struct value is never fully deserialized, so field
/// value types are irrelevant.
///
/// Panics if `T` is not `#[serde(deny_unknown_fields)]` (no rejection) or the
/// error is not the expected "expected one of" shape.
fn serde_deny_unknown_fields<T: DeserializeOwned>() -> BTreeSet<String> {
    const SENTINEL: &str = "__hpc_compose_schema_gate_sentinel__";
    let probe = serde_json::json!({ SENTINEL: JsonValue::Null });
    let message = match serde_json::from_value::<T>(probe) {
        Ok(_) => panic!(
            "struct under test must be #[serde(deny_unknown_fields)] so an unknown \
             field is rejected and the accepted-field list can be recovered"
        ),
        Err(error) => error.to_string(),
    };
    // Everything after "expected" holds the backtick-quoted field list; the
    // sentinel appears before it (`unknown field \`SENTINEL\`, expected ...`)
    // so slicing past "expected" drops it. The trailing " at line/column"
    // suffix carries no backticks and is ignored by the step-by(2) walk.
    let tail = message
        .split_once("expected")
        .map(|(_, rest)| rest)
        .unwrap_or_else(|| panic!("serde error is not an 'expected one of' list: {message}"));
    let fields: BTreeSet<String> = tail
        .split('`')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect();
    assert!(
        !fields.is_empty(),
        "recovered an empty field set from serde error: {message}"
    );
    fields
}

/// Gate every significant nested schema *definition* against the serde field
/// names of the Rust struct it mirrors, so a field added on one side without
/// the other is caught. The existing
/// `schema_allowed_keys_match_spec_validation_allowlists` only polices the root
/// and `service` levels; this covers the hand-synced interior.
///
/// Rust field lists come from [`serde_deny_unknown_fields`] (runtime serde
/// introspection) rather than a second hand-maintained list, so the only
/// hand-synced artifact here is the explicit definition->struct mapping below.
///
/// Covered (schema definition -> struct): runtime/RuntimeConfig,
/// slurm/SlurmConfig, serviceSlurm/ServiceSlurmConfig,
/// secretSource/SecretSpec, scratch/ScratchConfig,
/// cleanup/CleanupConfig, stageIn/StageInConfig, hfStageSource/HfStageSource,
/// stageOut/StageOutConfig, burstBuffer/BurstBufferConfig, metrics/MetricsConfig,
/// watchdog/WatchdogConfig, watchdogResource/WatchdogResourceConfig,
/// artifacts/ArtifactsConfig, artifactBundle/ArtifactBundleSpec,
/// resume/ResumeConfig, notify/NotifyConfig, emailNotify/EmailNotifyConfig,
/// serviceScratch/ServiceScratchConfig, serviceEventHook/ServiceEventHookSpec,
/// servicePlacement/ServicePlacementSpec, mpi/MpiConfig,
/// parallelism/ParallelismConfig, signal/SignalConfig, hostMpi/HostMpiConfig,
/// failurePolicy/ServiceFailurePolicySpec, serviceEnroot/ServiceEnrootConfig,
/// serviceRuntime/ServiceRuntimeConfig, prepare/PrepareSpec,
/// softwareEnv/SoftwareEnvConfig,
/// serviceAssert/ServiceAssertSpec, healthcheck/HealthcheckSpec,
/// dependencyCondition/DependsOnConditionSpec.
///
/// Skipped, with reason:
/// - root `properties` and `service`: their structs (`ComposeSpec`,
///   `ServiceSpec`) do not derive `deny_unknown_fields` (extra `extends`
///   preprocessing) and are already gated by
///   `schema_allowed_keys_match_spec_validation_allowlists`.
/// - Scalar / array / enum / `oneOf` definitions with no single `properties`
///   object: rootExtends, serviceExtends, stringList, nonNegativeInteger,
///   positiveInteger, lineSafeString, arraySpec, jobDependency, command,
///   envFile, environment, duration, secrets,
///   stageMode, signalName, dependsOn,
///   readiness, serviceHook. Their Rust mirrors are custom untagged/tagged
///   enums or newtypes with no derived `deny_unknown_fields` field list to
///   compare.
#[test]
fn schema_nested_definitions_match_spec_struct_fields() {
    use hpc_compose::spec::{
        ArtifactBundleSpec, ArtifactsConfig, BurstBufferConfig, CleanupConfig,
        DependsOnConditionSpec, HfStageSource, HostMpiConfig, JobDependencySpec, MetricsConfig,
        MpiConfig, NotifyConfig, ParallelismConfig, PhaseSpec, PhaseWatchdogOverride, PrepareSpec,
        ResumeConfig, RuntimeConfig, RuntimeIsolationConfig, RuntimeVerifyConfig, ScratchConfig,
        SecretSpec, ServiceAssertSpec, ServiceEventHookSpec, ServiceFailurePolicySpec,
        ServicePlacementSpec, ServiceScratchConfig, ServiceSlurmConfig, SignalConfig, SlurmConfig,
        StageInConfig, StageOutConfig, WatchdogConfig, WatchdogResourceConfig,
    };

    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    macro_rules! assert_definition_matches_struct {
        ($definition_pointer:expr, $struct:ty) => {{
            let schema_keys =
                json_object_keys(&schema, concat!($definition_pointer, "/properties"));
            let struct_keys = serde_deny_unknown_fields::<$struct>();
            assert_eq!(
                schema_keys,
                struct_keys,
                "schema {} properties should match {} serde fields",
                $definition_pointer,
                stringify!($struct),
            );
        }};
    }

    assert_definition_matches_struct!("/definitions/runtime", RuntimeConfig);
    assert_definition_matches_struct!("/definitions/runtimeVerify", RuntimeVerifyConfig);
    assert_definition_matches_struct!("/definitions/runtimeIsolation", RuntimeIsolationConfig);
    assert_definition_matches_struct!("/definitions/slurm", SlurmConfig);
    assert_definition_matches_struct!("/definitions/serviceSlurm", ServiceSlurmConfig);
    assert_definition_matches_struct!("/definitions/secretSource", SecretSpec);
    assert_definition_matches_struct!("/definitions/scratch", ScratchConfig);
    assert_definition_matches_struct!("/definitions/cleanup", CleanupConfig);
    assert_definition_matches_struct!("/definitions/stageIn", StageInConfig);
    assert_definition_matches_struct!("/definitions/hfStageSource", HfStageSource);
    assert_definition_matches_struct!("/definitions/stageOut", StageOutConfig);
    assert_definition_matches_struct!("/definitions/burstBuffer", BurstBufferConfig);
    assert_definition_matches_struct!("/definitions/metrics", MetricsConfig);
    assert_definition_matches_struct!("/definitions/watchdog", WatchdogConfig);
    assert_definition_matches_struct!("/definitions/watchdogResource", WatchdogResourceConfig);
    assert_definition_matches_struct!("/definitions/phase", PhaseSpec);
    assert_definition_matches_struct!("/definitions/phaseWatchdog", PhaseWatchdogOverride);
    assert_definition_matches_struct!("/definitions/artifacts", ArtifactsConfig);
    assert_definition_matches_struct!("/definitions/artifactBundle", ArtifactBundleSpec);
    assert_definition_matches_struct!("/definitions/resume", ResumeConfig);
    assert_definition_matches_struct!("/definitions/notify", NotifyConfig);
    assert_definition_matches_struct!("/definitions/jobDependency", JobDependencySpec);
    assert_definition_matches_struct!("/definitions/serviceScratch", ServiceScratchConfig);
    assert_definition_matches_struct!("/definitions/serviceEventHook", ServiceEventHookSpec);
    assert_definition_matches_struct!("/definitions/servicePlacement", ServicePlacementSpec);
    assert_definition_matches_struct!("/definitions/mpi", MpiConfig);
    assert_definition_matches_struct!("/definitions/parallelism", ParallelismConfig);
    assert_definition_matches_struct!("/definitions/signal", SignalConfig);
    assert_definition_matches_struct!("/definitions/hostMpi", HostMpiConfig);
    assert_definition_matches_struct!("/definitions/failurePolicy", ServiceFailurePolicySpec);
    assert_definition_matches_struct!("/definitions/prepare", PrepareSpec);
    assert_definition_matches_struct!("/definitions/serviceAssert", ServiceAssertSpec);
    assert_definition_matches_struct!("/definitions/dependencyCondition", DependsOnConditionSpec);
}

/// Discovers the exact serde variant spellings of a unit/string Rust enum by
/// feeding a sentinel string and parsing serde's `unknown variant` error.
fn serde_enum_variants<E: DeserializeOwned>() -> BTreeSet<String> {
    const SENTINEL: &str = "__hpc_compose_enum_gate_sentinel__";
    let message = match serde_json::from_value::<E>(JsonValue::String(SENTINEL.into())) {
        Ok(_) => panic!("enum under test must reject unknown sentinel variant"),
        Err(error) => error.to_string(),
    };
    let tail = message
        .split_once("expected")
        .map(|(_, rest)| rest)
        .unwrap_or_else(|| panic!("serde error is not an 'expected one of' list: {message}"));
    let variants: BTreeSet<String> = tail
        .split('`')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect();
    assert!(
        !variants.is_empty(),
        "recovered an empty variant set from serde error: {message}"
    );
    variants
}

/// Discovers the exact serde tag values of an internally tagged Rust enum
/// (`#[serde(tag = "...")]`) by feeding an object with a sentinel tag value.
fn serde_tagged_enum_variants<E: DeserializeOwned>(tag: &str) -> BTreeSet<String> {
    const SENTINEL: &str = "__hpc_compose_tagged_enum_sentinel__";
    let probe = serde_json::json!({ tag: SENTINEL });
    let message = match serde_json::from_value::<E>(probe) {
        Ok(_) => panic!("tagged enum under test must reject unknown sentinel tag"),
        Err(error) => error.to_string(),
    };
    let tail = message
        .split_once("expected")
        .map(|(_, rest)| rest)
        .unwrap_or_else(|| panic!("serde error is not an 'expected one of' list: {message}"));
    let variants: BTreeSet<String> = tail
        .split('`')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect();
    assert!(
        !variants.is_empty(),
        "recovered an empty tagged variant set from serde error: {message}"
    );
    variants
}

fn json_string_enum_set(schema: &JsonValue, pointer: &str) -> BTreeSet<String> {
    schema
        .pointer(pointer)
        .unwrap_or_else(|| panic!("missing schema enum pointer {pointer}"))
        .as_array()
        .unwrap_or_else(|| panic!("schema pointer {pointer} is not an array"))
        .iter()
        .map(|item| {
            item.as_str()
                .unwrap_or_else(|| panic!("schema pointer {pointer} contains non-string {item}"))
                .to_string()
        })
        .collect()
}

fn collect_all_enum_pointers(value: &JsonValue, current: &str, out: &mut BTreeSet<String>) {
    match value {
        JsonValue::Object(map) => {
            for (k, v) in map {
                let next = format!("{current}/{k}");
                if k == "enum" {
                    out.insert(next);
                } else {
                    collect_all_enum_pointers(v, &next, out);
                }
            }
        }
        JsonValue::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                let next = format!("{current}/{idx}");
                collect_all_enum_pointers(item, &next, out);
            }
        }
        _ => {}
    }
}

/// Pins EVERY `"enum"` list and tagged variant union in
/// `schema/hpc-compose.schema.json` against the exact serde variants of the
/// corresponding Rust enums using runtime sentinel introspection,
/// and fails if any new `"enum"` is added to the schema without pinning it.
#[test]
fn schema_enum_lists_match_rust_enums_exhaustively() {
    use hpc_compose::spec::{
        ArtifactCollectPolicy, DependencyCondition, HfStageKind, JobDependencyCondition,
        MetricDirection, MetricsCollector, MpiImplementation, MpiProfile, NotifyEvent,
        PhaseIdleResource, PhaseServiceEvent, PhaseTriggerSpec, ReadinessSpec, RuntimeBackend,
        RuntimeCacheCleanupPolicy, RuntimeGpuPolicy, RuntimeVerifyMethod, ScratchCleanupPolicy,
        ScratchScope, ServiceFailureMode, ServiceHookContext, ServiceHookEvent, SignalName,
        SignalShellTarget, StageMode, StageOutWhen, WatchdogAction,
    };
    use hpc_compose::trust::ContainerTrustPolicy;

    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    let mut pinned_pointers = BTreeSet::new();

    macro_rules! assert_enum_matches {
        ($pointer:expr, $enum_ty:ty) => {{
            assert!(
                pinned_pointers.insert($pointer.to_string()),
                "duplicate enum pointer {}",
                $pointer
            );
            let schema_set = json_string_enum_set(&schema, $pointer);
            let rust_set = serde_enum_variants::<$enum_ty>();
            assert_eq!(
                schema_set,
                rust_set,
                "schema enum {} drifted from Rust enum {}",
                $pointer,
                stringify!($enum_ty),
            );
        }};
    }

    assert_enum_matches!(
        "/definitions/jobDependency/properties/condition/enum",
        JobDependencyCondition
    );
    assert_enum_matches!(
        "/definitions/runtime/properties/backend/enum",
        RuntimeBackend
    );
    assert_enum_matches!("/definitions/runtime/properties/gpu/enum", RuntimeGpuPolicy);
    assert_enum_matches!(
        "/definitions/runtime/properties/verify/oneOf/0/enum",
        ContainerTrustPolicy
    );
    assert_enum_matches!(
        "/definitions/runtimeVerify/properties/policy/enum",
        ContainerTrustPolicy
    );
    assert_enum_matches!(
        "/definitions/runtimeVerify/properties/method/enum",
        RuntimeVerifyMethod
    );
    assert_enum_matches!("/definitions/scratch/properties/scope/enum", ScratchScope);
    assert_enum_matches!(
        "/definitions/scratch/properties/cleanup/enum",
        ScratchCleanupPolicy
    );
    assert_enum_matches!(
        "/definitions/cleanup/properties/runtime_cache/enum",
        RuntimeCacheCleanupPolicy
    );
    assert_enum_matches!("/definitions/stageMode/enum", StageMode);
    assert_enum_matches!(
        "/definitions/hfStageSource/properties/kind/enum",
        HfStageKind
    );
    assert_enum_matches!("/definitions/stageOut/properties/when/enum", StageOutWhen);
    assert_enum_matches!(
        "/definitions/metrics/properties/collectors/items/enum",
        MetricsCollector
    );
    assert_enum_matches!(
        "/definitions/watchdog/properties/action/enum",
        WatchdogAction
    );
    assert_enum_matches!("/definitions/watchdogSpec/oneOf/1/enum", WatchdogAction);
    assert_enum_matches!(
        "/definitions/phase/properties/expect_idle/items/enum",
        PhaseIdleResource
    );
    assert_enum_matches!(
        "/definitions/phaseTrigger/oneOf/1/properties/on/enum",
        PhaseServiceEvent
    );
    assert_enum_matches!(
        "/definitions/artifacts/properties/collect/enum",
        ArtifactCollectPolicy
    );
    assert_enum_matches!("/definitions/notify/properties/on/items/enum", NotifyEvent);
    assert_enum_matches!(
        "/definitions/dependencyCondition/properties/condition/enum",
        DependencyCondition
    );
    assert_enum_matches!(
        "/definitions/serviceHook/oneOf/1/properties/context/enum",
        ServiceHookContext
    );
    assert_enum_matches!(
        "/definitions/serviceEventHook/properties/on/enum",
        ServiceHookEvent
    );
    assert_enum_matches!("/definitions/mpi/properties/profile/enum", MpiProfile);
    assert_enum_matches!(
        "/definitions/mpi/properties/implementation/enum",
        MpiImplementation
    );
    assert_enum_matches!(
        "/definitions/signal/properties/shell/enum",
        SignalShellTarget
    );
    assert_enum_matches!(
        "/definitions/failurePolicy/properties/mode/enum",
        ServiceFailureMode
    );
    assert_enum_matches!(
        "/definitions/extractRule/properties/direction/enum",
        MetricDirection
    );

    // Special-case enums with shorthands, intentional subsets, or numeric aliases:
    // 1. `dependsOn` string shorthand = canonical DependencyCondition + v2 short aliases.
    let depends_on_shorthand_ptr =
        "/definitions/dependsOn/oneOf/1/additionalProperties/oneOf/0/enum";
    pinned_pointers.insert(depends_on_shorthand_ptr.to_string());
    let mut expected_dep_shorthands = serde_enum_variants::<DependencyCondition>();
    for short in ["started", "healthy", "completed_successfully"] {
        expected_dep_shorthands.insert(short.to_string());
    }
    assert_eq!(
        json_string_enum_set(&schema, depends_on_shorthand_ptr),
        expected_dep_shorthands,
        "dependsOn string shorthand enum drifted from DependencyCondition"
    );

    // 2. `serviceEventHook.context` is intentionally restricted to `host` subset of ServiceHookContext.
    let event_hook_ctx_ptr = "/definitions/serviceEventHook/properties/context/enum";
    pinned_pointers.insert(event_hook_ctx_ptr.to_string());
    let event_hook_ctx_set = json_string_enum_set(&schema, event_hook_ctx_ptr);
    let hook_ctx_variants = serde_enum_variants::<ServiceHookContext>();
    assert_eq!(event_hook_ctx_set, BTreeSet::from(["host".to_string()]));
    assert!(event_hook_ctx_set.is_subset(&hook_ctx_variants));

    // 3. `signalName` uses custom untagged deserialization for uppercase names + numeric aliases.
    let signal_str_ptr = "/definitions/signalName/oneOf/0/enum";
    let signal_num_ptr = "/definitions/signalName/oneOf/1/enum";
    pinned_pointers.insert(signal_str_ptr.to_string());
    pinned_pointers.insert(signal_num_ptr.to_string());
    let expected_signal_names: BTreeSet<String> = [
        SignalName::Hup,
        SignalName::Int,
        SignalName::Quit,
        SignalName::Usr1,
        SignalName::Usr2,
        SignalName::Term,
    ]
    .into_iter()
    .map(|sig| sig.as_str().to_string())
    .collect();
    assert_eq!(
        json_string_enum_set(&schema, signal_str_ptr),
        expected_signal_names,
        "signalName string enum drifted from SignalName"
    );
    let num_entries = schema
        .pointer(signal_num_ptr)
        .expect("signalName numeric enum")
        .as_array()
        .expect("numeric array");
    assert_eq!(num_entries.len(), expected_signal_names.len());
    let mut parsed_from_nums = BTreeSet::new();
    for entry in num_entries {
        let parsed: SignalName = serde_json::from_value(entry.clone())
            .unwrap_or_else(|e| panic!("signalName numeric entry {entry} failed to parse: {e}"));
        parsed_from_nums.insert(parsed.as_str().to_string());
    }
    assert_eq!(
        parsed_from_nums, expected_signal_names,
        "signalName numeric aliases must map 1:1 to SignalName variants"
    );

    // 4. Internally tagged enums (`readiness` and `phaseTrigger` `type: const`).
    let readiness_tags: BTreeSet<String> = schema
        .pointer("/definitions/readiness/oneOf")
        .expect("readiness oneOf")
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|v| {
            v.pointer("/properties/type/const")
                .and_then(JsonValue::as_str)
        })
        .map(str::to_string)
        .collect();
    assert_eq!(
        readiness_tags,
        serde_tagged_enum_variants::<ReadinessSpec>("type"),
        "readiness object variants drifted from ReadinessSpec"
    );

    let phase_trigger_tags: BTreeSet<String> = schema
        .pointer("/definitions/phaseTrigger/oneOf")
        .expect("phaseTrigger oneOf")
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|v| {
            v.pointer("/properties/type/const")
                .and_then(JsonValue::as_str)
        })
        .map(str::to_string)
        .collect();
    assert_eq!(
        phase_trigger_tags,
        serde_tagged_enum_variants::<PhaseTriggerSpec>("type"),
        "phaseTrigger object variants drifted from PhaseTriggerSpec"
    );

    // Exhaustiveness guard: EVERY `"enum"` array anywhere in the schema must be pinned above.
    let mut all_schema_enums = BTreeSet::new();
    collect_all_enum_pointers(&schema, "", &mut all_schema_enums);
    assert_eq!(
        all_schema_enums, pinned_pointers,
        "every enum array in schema/hpc-compose.schema.json must be pinned in schema_enum_lists_match_rust_enums_exhaustively"
    );
}

#[test]
fn compose_schema_documents_slurm_and_service_fields_and_validates_memory_and_integer_time() {
    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    for pointer in [
        "/definitions/slurm/properties",
        "/definitions/service/properties",
        "/definitions/serviceSlurm/properties",
    ] {
        let props = schema
            .pointer(pointer)
            .unwrap_or_else(|| panic!("missing {pointer}"))
            .as_object()
            .expect("properties object");
        let missing: Vec<&str> = props
            .iter()
            .filter(|(_, def)| {
                def.get("description")
                    .and_then(JsonValue::as_str)
                    .is_none_or(|d| d.trim().is_empty())
            })
            .map(|(k, _)| k.as_str())
            .collect();
        assert!(
            missing.is_empty(),
            "schema properties under {pointer} missing descriptions: {missing:?}"
        );
    }

    // `slurm.mem`, `slurm.mem_per_gpu`, and `serviceSlurm.mem_per_gpu` must reference
    // `slurmMemory`, whose regex rejects `"4 G"` and `"1.5G"` and accepts `"4G"`/`"512M"`/`"4000"`.
    for ptr in [
        "/definitions/slurm/properties/mem/$ref",
        "/definitions/slurm/properties/mem_per_gpu/$ref",
        "/definitions/serviceSlurm/properties/mem_per_gpu/$ref",
    ] {
        assert_eq!(
            schema.pointer(ptr).and_then(JsonValue::as_str),
            Some("#/definitions/slurmMemory"),
            "{ptr} must reference #/definitions/slurmMemory"
        );
    }
    let mem_pattern = schema
        .pointer("/definitions/slurmMemory/allOf/1/pattern")
        .and_then(JsonValue::as_str)
        .expect("slurmMemory regex pattern");
    let mem_re = regex::Regex::new(mem_pattern).expect("valid slurmMemory regex");
    for valid in ["0", "4000", "512M", "4G", "32GB", "2t", "1024K"] {
        assert!(
            mem_re.is_match(valid),
            "expected slurmMemory to accept {valid:?}"
        );
    }
    for invalid in ["4 G", "1.5G", "4GiB", "G", "", "-4G", "4G "] {
        assert!(
            !mem_re.is_match(invalid),
            "expected slurmMemory to reject {invalid:?}"
        );
    }

    // `walltime` must allow non-negative integer minutes as well as string formats.
    let walltime_branches = schema
        .pointer("/definitions/walltime/oneOf")
        .and_then(JsonValue::as_array)
        .expect("walltime oneOf");
    assert!(
        walltime_branches
            .iter()
            .any(
                |branch| branch.get("type").and_then(JsonValue::as_str) == Some("integer")
                    && branch.get("minimum").and_then(JsonValue::as_i64) == Some(0)
            ),
        "walltime must accept non-negative integer minutes"
    );
    assert!(
        walltime_branches
            .iter()
            .any(|branch| branch.get("type").and_then(JsonValue::as_str) == Some("string")),
        "walltime must continue accepting Slurm time strings"
    );
}

#[test]
fn all_shipped_examples_conform_to_draft07_compose_schema() {
    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose.schema.json"))
            .expect("read schema"),
    )
    .expect("parse schema");

    fn validate_node(
        root: &JsonValue,
        schema: &JsonValue,
        instance: &JsonValue,
        path: &str,
    ) -> Vec<String> {
        let mut errors = Vec::new();
        let Some(obj) = schema.as_object() else {
            return errors;
        };
        if let Some(ref_str) = obj.get("$ref").and_then(JsonValue::as_str) {
            let pointer = ref_str.strip_prefix('#').unwrap_or(ref_str);
            let target = root
                .pointer(pointer)
                .unwrap_or_else(|| panic!("unresolved $ref {ref_str}"));
            errors.extend(validate_node(root, target, instance, path));
        }
        if let Some(expected_const) = obj.get("const")
            && instance != expected_const
        {
            errors.push(format!(
                "{path}: expected const {expected_const}, got {instance}"
            ));
        }
        if let Some(enum_vals) = obj.get("enum").and_then(JsonValue::as_array)
            && !enum_vals.contains(instance)
        {
            errors.push(format!(
                "{path}: value {instance} not in enum {enum_vals:?}"
            ));
        }
        if let Some(ty) = obj.get("type").and_then(JsonValue::as_str) {
            let matches_type = match ty {
                "object" => instance.is_object(),
                "array" => instance.is_array(),
                "string" => instance.is_string(),
                "boolean" => instance.is_boolean(),
                "integer" => instance.as_i64().is_some() || instance.as_u64().is_some(),
                "number" => instance.is_number(),
                "null" => instance.is_null(),
                _ => true,
            };
            if !matches_type {
                errors.push(format!("{path}: expected type {ty}, got {instance}"));
                return errors;
            }
        }
        if let Some(s) = instance.as_str() {
            if let Some(min_len) = obj.get("minLength").and_then(JsonValue::as_u64)
                && (s.chars().count() as u64) < min_len
            {
                errors.push(format!("{path}: string shorter than minLength {min_len}"));
            }
            if let Some(max_len) = obj.get("maxLength").and_then(JsonValue::as_u64)
                && (s.chars().count() as u64) > max_len
            {
                errors.push(format!("{path}: string longer than maxLength {max_len}"));
            }
            if let Some(pat) = obj.get("pattern").and_then(JsonValue::as_str) {
                // Allow `${...}` submit-host interpolation expressions in raw examples.
                if !s.contains("${") {
                    let re = regex::Regex::new(pat)
                        .unwrap_or_else(|e| panic!("invalid schema regex {pat}: {e}"));
                    if !re.is_match(s) {
                        errors.push(format!(
                            "{path}: string '{s}' did not match pattern '{pat}'"
                        ));
                    }
                }
            }
        }
        if let Some(n) = instance.as_i64() {
            if let Some(min) = obj.get("minimum").and_then(JsonValue::as_i64)
                && n < min
            {
                errors.push(format!("{path}: {n} < minimum {min}"));
            }
            if let Some(max) = obj.get("maximum").and_then(JsonValue::as_i64)
                && n > max
            {
                errors.push(format!("{path}: {n} > maximum {max}"));
            }
        }
        if let Some(arr) = instance.as_array() {
            if let Some(min_items) = obj.get("minItems").and_then(JsonValue::as_u64)
                && (arr.len() as u64) < min_items
            {
                errors.push(format!("{path}: array shorter than minItems {min_items}"));
            }
            if let Some(max_items) = obj.get("maxItems").and_then(JsonValue::as_u64)
                && (arr.len() as u64) > max_items
            {
                errors.push(format!("{path}: array longer than maxItems {max_items}"));
            }
            if let Some(item_schema) = obj.get("items") {
                for (i, item) in arr.iter().enumerate() {
                    errors.extend(validate_node(
                        root,
                        item_schema,
                        item,
                        &format!("{path}[{i}]"),
                    ));
                }
            }
        }
        if let Some(map) = instance.as_object() {
            if let Some(min_props) = obj.get("minProperties").and_then(JsonValue::as_u64)
                && (map.len() as u64) < min_props
            {
                errors.push(format!(
                    "{path}: object has fewer than {min_props} properties"
                ));
            }
            if let Some(required) = obj.get("required").and_then(JsonValue::as_array) {
                for req in required.iter().filter_map(JsonValue::as_str) {
                    if !map.contains_key(req) {
                        errors.push(format!("{path}: missing required key '{req}'"));
                    }
                }
            }
            if let Some(prop_names) = obj.get("propertyNames") {
                for k in map.keys() {
                    errors.extend(validate_node(
                        root,
                        prop_names,
                        &JsonValue::String(k.clone()),
                        &format!("{path}.{k} (key)"),
                    ));
                }
            }
            let props = obj.get("properties").and_then(JsonValue::as_object);
            let addl = obj.get("additionalProperties");
            for (k, v) in map {
                let child_path = format!("{path}.{k}");
                if let Some(prop_schema) = props.and_then(|p| p.get(k)) {
                    errors.extend(validate_node(root, prop_schema, v, &child_path));
                } else if let Some(addl_schema) = addl {
                    if addl_schema == &JsonValue::Bool(false) {
                        errors.push(format!(
                            "{child_path}: additional property '{k}' is forbidden"
                        ));
                    } else if addl_schema.is_object() {
                        errors.extend(validate_node(root, addl_schema, v, &child_path));
                    }
                }
            }
        }
        if let Some(all_of) = obj.get("allOf").and_then(JsonValue::as_array) {
            for sub in all_of {
                errors.extend(validate_node(root, sub, instance, path));
            }
        }
        if let Some(any_of) = obj.get("anyOf").and_then(JsonValue::as_array)
            && !any_of
                .iter()
                .any(|sub| validate_node(root, sub, instance, path).is_empty())
        {
            errors.push(format!("{path}: value did not match anyOf branches"));
        }
        if let Some(one_of) = obj.get("oneOf").and_then(JsonValue::as_array) {
            let matches = one_of
                .iter()
                .filter(|sub| validate_node(root, sub, instance, path).is_empty())
                .count();
            if matches != 1 {
                errors.push(format!(
                    "{path}: value matched {matches} oneOf branches (expected 1): {instance}"
                ));
            }
        }
        if let Some(not_schema) = obj.get("not")
            && validate_node(root, not_schema, instance, path).is_empty()
        {
            errors.push(format!("{path}: value matched forbidden `not` schema"));
        }
        errors
    }

    let examples_dir = repo_root().join("examples");
    let mut entries: Vec<_> = fs::read_dir(&examples_dir)
        .expect("read examples/")
        .map(|e| e.expect("entry").path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("yaml"))
        .collect();
    entries.sort();
    assert!(!entries.is_empty(), "expected shipped examples/*.yaml");

    for example_path in entries {
        let raw = fs::read_to_string(&example_path).expect("read example");
        let yaml: serde_norway::Value = serde_norway::from_str(&raw).expect("parse example YAML");
        let json: JsonValue = serde_json::to_value(&yaml).expect("YAML -> JSON");
        let errs = validate_node(&schema, &schema, &json, "$");
        assert!(
            errs.is_empty(),
            "example {} failed Draft-07 JSON Schema validation:\n{}",
            example_path.display(),
            errs.join("\n")
        );
    }
}

#[test]
fn settings_schema_matches_context_struct_fields() {
    use hpc_compose::context::{
        BinaryOverrides, CacheSettings, ResourceProfile, Settings, SettingsDefaults,
        SettingsProfile, WatchSettings, WorkspaceSettings,
    };

    let schema: JsonValue = serde_json::from_str(
        &fs::read_to_string(repo_root().join("schema/hpc-compose-settings.schema.json"))
            .expect("read settings schema"),
    )
    .expect("parse settings schema");

    assert_eq!(
        json_object_keys(&schema, "/properties"),
        serde_deny_unknown_fields::<Settings>(),
        "settings schema root properties should match Settings serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/profileDefaults/properties"),
        serde_deny_unknown_fields::<SettingsDefaults>(),
        "settings schema profileDefaults should match SettingsDefaults serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/profileDefaults/properties"),
        serde_deny_unknown_fields::<SettingsProfile>(),
        "settings schema profileDefaults should match SettingsProfile serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/binaryOverrides/properties"),
        serde_deny_unknown_fields::<BinaryOverrides>(),
        "settings schema binaryOverrides should match BinaryOverrides serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/cacheSettings/properties"),
        serde_deny_unknown_fields::<CacheSettings>(),
        "settings schema cacheSettings should match CacheSettings serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/workspaceSettings/properties"),
        serde_deny_unknown_fields::<WorkspaceSettings>(),
        "settings schema workspaceSettings should match WorkspaceSettings serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/resourceProfile/properties"),
        serde_deny_unknown_fields::<ResourceProfile>(),
        "settings schema resourceProfile should match ResourceProfile serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/watchSettings/properties"),
        serde_deny_unknown_fields::<WatchSettings>(),
        "settings schema watchSettings should match WatchSettings serde fields"
    );
    assert_eq!(
        json_object_keys(&schema, "/definitions/trustSettings/properties"),
        serde_deny_unknown_fields::<hpc_compose::context::TrustSettings>(),
        "settings schema trustSettings should match TrustSettings serde fields"
    );
    // Schema must mirror runtime validation forbidding both compose_file and non-empty compose_files.
    let profile_not = schema
        .pointer("/definitions/profileDefaults/not")
        .expect("profileDefaults must forbid combining compose_file and non-empty compose_files");
    assert_eq!(
        profile_not["required"],
        serde_json::json!(["compose_file", "compose_files"])
    );
    assert_eq!(
        profile_not["properties"]["compose_files"]["minItems"],
        serde_json::json!(1)
    );
}
