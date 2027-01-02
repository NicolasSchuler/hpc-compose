use std::cell::RefCell;
use std::env;
use std::fs;
use std::io::{BufReader, Cursor};
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::rc::Rc;
use std::thread::{self, ThreadId};

use super::*;
use crate::planner::{
    ExecutionSpec, ImageSource, Plan, PlannedService, PreparedImageSpec, ServicePlacement,
};
use crate::runtime_plan::{image_label, prepared_image_cache_key_from_plan};
use crate::spec::{
    ReadinessSpec, RuntimeConfig, ServiceDependency, ServiceFailurePolicy, ServiceSlurmConfig,
    SlurmConfig,
};
use crate::test_support::env_lock;

struct ScopedEnvVar {
    key: &'static str,
    previous: Option<std::ffi::OsString>,
}

impl ScopedEnvVar {
    fn capture(key: &'static str) -> Self {
        Self {
            key,
            previous: env::var_os(key),
        }
    }

    fn set(&self, value: impl AsRef<std::ffi::OsStr>) {
        unsafe {
            env::set_var(self.key, value);
        }
    }

    fn remove(&self) {
        unsafe {
            env::remove_var(self.key);
        }
    }
}

impl Drop for ScopedEnvVar {
    fn drop(&mut self) {
        match &self.previous {
            Some(value) => unsafe { env::set_var(self.key, value) },
            None => unsafe { env::remove_var(self.key) },
        }
    }
}

fn test_prepare_options() -> PrepareOptions {
    PrepareOptions {
        verbose: Some(false),
        gpu_hook: Some(false),
        ..PrepareOptions::default()
    }
}

fn fake_service(tmpdir: &Path) -> RuntimeService {
    RuntimeService {
        read_only: false,
        name: "svc".into(),
        runtime_image: tmpdir.join("prepared/svc.sqsh"),
        execution: ExecutionSpec::Shell("echo ready".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: Some(PreparedImageSpec {
            commands: vec!["echo setup".into()],
            mounts: Vec::new(),
            env: vec![("A".into(), "B".into())],
            root: true,
            force_rebuild: false,
        }),
        source: ImageSource::Remote("docker://redis:7".into()),
    }
}

#[test]
fn runtime_plan_conversion_preserves_planned_service_contract() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let prepare = PreparedImageSpec {
        commands: vec!["echo setup".into()],
        mounts: vec!["/host/input:/input:ro".into()],
        env: vec![("A".into(), "B".into())],
        root: true,
        force_rebuild: true,
    };
    let planned = PlannedService {
        read_only: false,
        name: "app".into(),
        wrap: None,
        image: ImageSource::Remote("docker://python:3.11-slim".into()),
        execution: ExecutionSpec::Exec(vec!["python".into(), "-m".into(), "app".into()]),
        environment: vec![("ENV".into(), "prod".into())],
        volumes: vec!["/host/app:/app".into()],
        working_dir: Some("/app".into()),
        depends_on: vec![ServiceDependency {
            name: "db".into(),
            condition: crate::spec::DependencyCondition::ServiceStarted,
            implicit: false,
        }],
        readiness: Some(ReadinessSpec::Sleep {
            duration: crate::spec::SpecDuration(1),
        }),
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement {
            nodes: 2,
            ntasks: Some(4),
            node_indices: Some(vec![0, 1]),
            ..ServicePlacement::default()
        },
        slurm: ServiceSlurmConfig {
            cpus_per_task: Some(2),
            ..ServiceSlurmConfig::default()
        },
        prepare: Some(prepare),
    };
    let plan = Plan {
        name: "demo".into(),
        project_dir: tmpdir.path().to_path_buf(),
        spec_path: tmpdir.path().join("compose.yaml"),
        runtime: RuntimeConfig::default(),
        cache_dir: tmpdir.path().join("cache"),
        slurm: SlurmConfig {
            time: Some("00:10:00".into()),
            ..SlurmConfig::default()
        },
        ordered_services: vec![planned.clone()],
    };

    let runtime_plan = build_runtime_plan(&plan);
    assert_eq!(runtime_plan.name, plan.name);
    assert_eq!(runtime_plan.cache_dir, plan.cache_dir);
    assert_eq!(runtime_plan.runtime.backend, plan.runtime.backend);
    assert_eq!(runtime_plan.slurm.time, plan.slurm.time);
    let runtime = runtime_plan.ordered_services.first().expect("service");
    assert_eq!(runtime.name, planned.name);
    assert_eq!(runtime.execution, planned.execution);
    assert_eq!(runtime.environment, planned.environment);
    assert_eq!(runtime.volumes, planned.volumes);
    assert_eq!(runtime.working_dir, planned.working_dir);
    assert_eq!(runtime.depends_on, planned.depends_on);
    assert_eq!(runtime.readiness, planned.readiness);
    assert_eq!(runtime.failure_policy, planned.failure_policy);
    assert_eq!(runtime.placement, planned.placement);
    assert_eq!(runtime.slurm.cpus_per_task, planned.slurm.cpus_per_task);
    assert_eq!(runtime.prepare, planned.prepare);
    assert_eq!(runtime.source, planned.image);
    assert!(
        runtime
            .runtime_image
            .starts_with(plan.cache_dir.join("prepared"))
    );
}

fn write_fake_enroot(tmpdir: &Path, log_path: &Path) -> PathBuf {
    write_fake_enroot_with_export_body(tmpdir, log_path, "touch \"$output\"")
}

fn write_fake_enroot_with_export_body(
    tmpdir: &Path,
    log_path: &Path,
    export_body: &str,
) -> PathBuf {
    let script = tmpdir.join("fake-enroot.sh");
    let template = r#"#!/bin/bash
set -euo pipefail
echo "$@" >> __LOG_PATH__
cmd="$1"
shift
case "$cmd" in
  import)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output)
          output="$2"
          shift 2
          ;;
        *)
          shift
          ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    touch "$output"
    ;;
  create)
    name=""
    while (($#)); do
      case "$1" in
        -n|--name)
          name="$2"
          shift 2
          ;;
        -f|--force)
          shift
          ;;
        *)
          image="$1"
          shift
          ;;
      esac
    done
    mkdir -p "$ENROOT_DATA_PATH/$name"
    ;;
  start)
    if printf '%s\n' "$@" | grep -q "fail-me"; then
      exit 41
    fi
    ;;
  export)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output|--output=*)
          if [[ "$1" == *=* ]]; then
            output="${1#*=}"
            shift
          else
            output="$2"
            shift 2
          fi
          ;;
        -f|--force)
          shift
          ;;
        *)
          shift
          ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    __EXPORT_BODY__
    ;;
  remove)
    while (($#)); do
      case "$1" in
        -f|--force)
          shift
          ;;
        *)
          rm -rf "$ENROOT_DATA_PATH/$1"
          shift
          ;;
      esac
    done
    ;;
esac
"#;
    let content = template
        .replace(
            "__LOG_PATH__",
            &shell_quote_for_test(&log_path.display().to_string()),
        )
        .replace("__EXPORT_BODY__", export_body);
    fs::write(&script, content).expect("write fake enroot");
    let mut perms = fs::metadata(&script).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script, perms).expect("chmod");
    script
}

fn write_fake_import_failure(
    tmpdir: &Path,
    counter_path: &Path,
    marker: &str,
    succeeds_on_retry: bool,
) -> PathBuf {
    let script = tmpdir.join("fake-importer.sh");
    let template = r#"#!/bin/bash
set -euo pipefail
count=0
if [[ -f __COUNTER__ ]]; then
  count="$(cat __COUNTER__)"
fi
count=$((count + 1))
printf '%s\n' "$count" > __COUNTER__

output=""
while (($#)); do
  case "$1" in
    -o|--output)
      output="$2"
      shift 2
      ;;
    *)
      shift
      ;;
  esac
done

if [[ __SUCCEEDS_ON_RETRY__ == 1 && "$count" -ge 2 ]]; then
  mkdir -p "$(dirname "$output")"
  printf 'complete' > "$output"
  exit 0
fi

printf '%s\n' __MARKER__ >&2
for ((i=0; i<2500; i++)); do
  printf 'filler-%05d-abcdefghijklmnopqrstuvwxyz0123456789-ABCDEFGHIJKLMNOPQRSTUVWXYZ\n' "$i" >&2
done
exit 41
"#;
    let content = template
        .replace(
            "__COUNTER__",
            &shell_quote_for_test(&counter_path.display().to_string()),
        )
        .replace("__MARKER__", &shell_quote_for_test(marker))
        .replace(
            "__SUCCEEDS_ON_RETRY__",
            if succeeds_on_retry { "1" } else { "0" },
        );
    fs::write(&script, content).expect("write fake importer");
    let mut perms = fs::metadata(&script).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script, perms).expect("chmod");
    script
}

fn write_fake_sif_runtime(tmpdir: &Path, log_path: &Path) -> PathBuf {
    let script = tmpdir.join("fake-sif-runtime.sh");
    let template = r#"#!/bin/bash
set -euo pipefail
echo "$@" >> __LOG_PATH__
cmd="${1:-}"
if [[ $# -gt 0 ]]; then
  shift
fi
case "$cmd" in
  build)
    sandbox=0
    target=""
    while (($#)); do
      case "$1" in
        --sandbox)
          sandbox=1
          shift
          ;;
        --force|--fakeroot)
          shift
          ;;
        *)
          target="$1"
          break
          ;;
      esac
    done
    if [[ -z "$target" ]]; then
      echo "missing build target" >&2
      exit 64
    fi
    if (( sandbox )); then
      mkdir -p "$target"
    else
      mkdir -p "$(dirname "$target")"
      touch "$target"
    fi
    ;;
  exec)
    if printf '%s\n' "$@" | grep -q "fail-me"; then
      echo "prepare failed" >&2
      exit 41
    fi
    ;;
esac
"#;
    let content = template.replace(
        "__LOG_PATH__",
        &shell_quote_for_test(&log_path.display().to_string()),
    );
    fs::write(&script, content).expect("write fake sif runtime");
    let mut perms = fs::metadata(&script).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&script, perms).expect("chmod");
    script
}

fn shell_quote_for_test(value: &str) -> String {
    let escaped = value.replace('\'', "'\"'\"'");
    format!("'{escaped}'")
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordedPrepareEvent {
    Started {
        service: String,
        phase: String,
        thread: ThreadId,
    },
    Output {
        service: String,
        line: String,
        thread: ThreadId,
    },
    Bytes {
        service: String,
        bytes: u64,
        thread: ThreadId,
    },
}

#[derive(Debug, Clone, Default)]
struct RecordingReporter {
    events: Rc<RefCell<Vec<RecordedPrepareEvent>>>,
}

impl RecordingReporter {
    fn events(&self) -> Vec<RecordedPrepareEvent> {
        self.events.borrow().clone()
    }
}

impl PrepareReporter for RecordingReporter {
    fn step_started(&self, service: &str, phase: &str) {
        self.events
            .borrow_mut()
            .push(RecordedPrepareEvent::Started {
                service: service.to_string(),
                phase: phase.to_string(),
                thread: thread::current().id(),
            });
    }

    fn step_output(&self, service: &str, line: &str) {
        self.events.borrow_mut().push(RecordedPrepareEvent::Output {
            service: service.to_string(),
            line: line.to_string(),
            thread: thread::current().id(),
        });
    }

    fn step_bytes(&self, service: &str, bytes: u64) {
        self.events.borrow_mut().push(RecordedPrepareEvent::Bytes {
            service: service.to_string(),
            bytes,
            thread: thread::current().id(),
        });
    }
}

fn stream_test_command(script: &str) -> Command {
    let mut command = Command::new("/bin/sh");
    command.args(["-c", script]);
    command
}

fn assert_runtime_artifact_status(
    summary: &PrepareSummary,
    expected_action: ArtifactAction,
    expected_note: Option<&str>,
) {
    let status = &summary
        .services
        .first()
        .expect("prepared service")
        .runtime_image;
    assert_eq!(status.action, expected_action);
    assert_eq!(status.note.as_deref(), expected_note);
}

fn fake_sif_prepared_plan(root: &Path, forced_by_mounts: bool) -> RuntimePlan {
    fs::create_dir_all(root).expect("sif fixture root");
    let local_sif = root.join("base.sif");
    fs::write(&local_sif, "sif").expect("local sif");
    RuntimePlan {
        name: "demo".into(),
        cache_dir: root.join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Apptainer,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "svc".into(),
            runtime_image: root.join("cache/prepared/svc.sif"),
            execution: ExecutionSpec::Shell("echo ready".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: Some(PreparedImageSpec {
                commands: vec!["echo setup".into()],
                mounts: forced_by_mounts
                    .then(|| "/host:/mnt".to_string())
                    .into_iter()
                    .collect(),
                env: Vec::new(),
                root: true,
                force_rebuild: forced_by_mounts,
            }),
            source: ImageSource::LocalSif(local_sif),
        }],
    }
}

#[test]
fn prepare_pipeline_imports_and_exports() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);

    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![fake_service(tmpdir.path())],
    };
    let options = PrepareOptions {
        enroot_bin: fake.display().to_string(),
        keep_failed_prep: false,
        force_rebuild: false,
        ..test_prepare_options()
    };

    let summary = prepare_runtime_plan(&plan, &options).expect("prepare");
    assert!(plan.ordered_services[0].runtime_image.exists());
    assert_eq!(
        summary.services[0].runtime_image.action,
        ArtifactAction::Built
    );
    let log_content = fs::read_to_string(log).expect("log");
    assert!(log_content.contains("import"));
    assert!(log_content.contains("create --force --name"));
    assert!(log_content.contains("export --force --output"));
    assert!(crate::cache::manifest_path_for(&plan.ordered_services[0].runtime_image).exists());
}

#[test]
fn cached_prepared_image_skips_rebuild_without_mounts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);

    let service = fake_service(tmpdir.path());
    let runtime_image = service.runtime_image.clone();
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let options = PrepareOptions {
        enroot_bin: fake.display().to_string(),
        keep_failed_prep: false,
        force_rebuild: false,
        ..test_prepare_options()
    };

    prepare_runtime_plan(&plan, &options).expect("prepare once");
    fs::write(&log, "").expect("clear log");
    fs::write(&runtime_image, "cached").expect("seed");
    prepare_runtime_plan(&plan, &options).expect("prepare twice");
    let log_content = fs::read_to_string(log).expect("log");
    assert!(!log_content.contains("create --force"));
}

/// Records the service named by each lifecycle event, in order.
#[derive(Debug, Default)]
struct LifecycleReporter {
    events: RefCell<Vec<String>>,
}

impl PrepareReporter for LifecycleReporter {
    fn step_started(&self, service: &str, _phase: &str) {
        self.events.borrow_mut().push(format!("started {service}"));
    }

    fn step_completed(&self, service: &str) {
        self.events
            .borrow_mut()
            .push(format!("completed {service}"));
    }

    fn step_reused(&self, service: &str) {
        self.events.borrow_mut().push(format!("reused {service}"));
    }
}

#[test]
fn built_service_reports_completion_before_a_later_service_fails() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);
    let built = fake_service(tmpdir.path());
    // Fails before reporting any event of its own: its local image is missing.
    let missing_image = tmpdir.path().join("missing.sqsh");
    let broken = RuntimeService {
        name: "broken".into(),
        runtime_image: missing_image.clone(),
        prepare: None,
        source: ImageSource::LocalSqsh(missing_image),
        ..fake_service(tmpdir.path())
    };
    let plan = |ordered_services| RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services,
    };
    let options = PrepareOptions {
        enroot_bin: fake.display().to_string(),
        ..test_prepare_options()
    };

    let reporter = LifecycleReporter::default();
    let error =
        prepare_runtime_plan_with_reporter(&plan(vec![built.clone(), broken]), &options, &reporter)
            .expect_err("missing local image must fail");
    assert!(error.to_string().contains("'broken'"), "{error:#}");
    let events = reporter.events.borrow().clone();
    assert!(events.contains(&"started svc".to_string()), "{events:?}");
    assert_eq!(
        events.last().map(String::as_str),
        Some("completed svc"),
        "the built service settles before the failing one runs: {events:?}"
    );
    assert!(
        events.iter().all(|event| event.ends_with(" svc")),
        "{events:?}"
    );

    // A cache hit reports reuse, never completion.
    let reporter = LifecycleReporter::default();
    prepare_runtime_plan_with_reporter(&plan(vec![built]), &options, &reporter)
        .expect("cached prepare");
    assert_eq!(
        reporter.events.borrow().as_slice(),
        ["reused svc".to_string()]
    );
}

#[test]
fn failed_export_target_is_not_reused_without_committed_manifest() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let first_attempt = tmpdir.path().join("first-export-attempted");
    let export_body = format!(
        r#"if [[ ! -e {attempt} ]]; then
      touch {attempt}
      printf 'partial' > "$output"
      exit 41
    fi
    printf 'complete' > "$output""#,
        attempt = shell_quote_for_test(&first_attempt.display().to_string()),
    );
    let fake = write_fake_enroot_with_export_body(tmpdir.path(), &log, &export_body);
    let service = fake_service(tmpdir.path());
    let runtime_image = service.runtime_image.clone();
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let options = PrepareOptions {
        enroot_bin: fake.display().to_string(),
        ..test_prepare_options()
    };

    prepare_runtime_plan(&plan, &options).expect_err("first export fails after writing output");
    let second = prepare_runtime_plan(&plan, &options).expect("second prepare rebuilds");

    assert_eq!(
        second.services[0].runtime_image.action,
        ArtifactAction::Built,
        "an artifact without its matching manifest is not committed cache state"
    );
    assert_eq!(
        fs::read_to_string(&runtime_image).expect("committed runtime image"),
        "complete"
    );
    let manifest = crate::cache::read_manifest(&runtime_image).expect("committed manifest");
    assert_eq!(manifest.kind, crate::cache::CacheEntryKind::Prepared);
}

#[test]
fn concurrent_same_key_prepares_wait_for_one_committed_artifact() {
    use std::sync::Arc;
    use std::sync::mpsc::TryRecvError;
    use std::thread;
    use std::time::{Duration, Instant};

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let export_started = tmpdir.path().join("export-started");
    let export_calls = tmpdir.path().join("export-calls");
    let release_export = tmpdir.path().join("release-export");
    let export_body = format!(
        r#"printf 'start\n' >> {calls}
    printf 'partial' > "$output"
    touch {started}
    while [[ ! -e {release} ]]; do sleep 0.02; done
    printf 'complete' > "$output""#,
        calls = shell_quote_for_test(&export_calls.display().to_string()),
        started = shell_quote_for_test(&export_started.display().to_string()),
        release = shell_quote_for_test(&release_export.display().to_string()),
    );
    let fake = write_fake_enroot_with_export_body(tmpdir.path(), &log, &export_body);
    let service = fake_service(tmpdir.path());
    let runtime_image = service.runtime_image.clone();
    let plan = Arc::new(RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    });
    let options = Arc::new(PrepareOptions {
        enroot_bin: fake.display().to_string(),
        ..test_prepare_options()
    });
    let (finished_tx, finished_rx) = std::sync::mpsc::channel();

    let first_plan = Arc::clone(&plan);
    let first_options = Arc::clone(&options);
    let first = thread::spawn(move || prepare_runtime_plan(&first_plan, &first_options));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !export_started.exists() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(export_started.exists(), "first export did not start");

    let second_plan = Arc::clone(&plan);
    let second_options = Arc::clone(&options);
    let second = thread::spawn(move || {
        let result = prepare_runtime_plan(&second_plan, &second_options);
        let _ = finished_tx.send(());
        result
    });
    thread::sleep(Duration::from_millis(250));
    let second_waited = matches!(finished_rx.try_recv(), Err(TryRecvError::Empty));
    let export_count_before_release = fs::read_to_string(&export_calls)
        .expect("export calls")
        .lines()
        .count();

    fs::write(&release_export, "go").expect("release export");
    let first_result = first.join().expect("first thread").expect("first prepare");
    let second_result = second
        .join()
        .expect("second thread")
        .expect("second prepare");

    assert!(second_waited, "a same-key prepare observed in-flight state");
    assert_eq!(
        export_count_before_release, 1,
        "only the lock holder may build before the artifact is committed"
    );
    assert_eq!(
        first_result.services[0].runtime_image.action,
        ArtifactAction::Built
    );
    assert_eq!(
        second_result.services[0].runtime_image.action,
        ArtifactAction::Reused
    );
    assert_eq!(
        fs::read_to_string(runtime_image).expect("runtime image"),
        "complete"
    );
}

#[test]
fn replacing_local_image_bytes_invalidates_prepared_reuse() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);
    let local_base = tmpdir.path().join("local-base.sqsh");
    fs::write(&local_base, "first image bytes").expect("local base");
    let mut service = fake_service(tmpdir.path());
    service.source = ImageSource::LocalSqsh(local_base.clone());
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let options = PrepareOptions {
        enroot_bin: fake.display().to_string(),
        ..test_prepare_options()
    };

    prepare_runtime_plan(&plan, &options).expect("first prepare");
    let first_key = crate::cache::read_manifest(&plan.ordered_services[0].runtime_image)
        .expect("first manifest")
        .cache_key;
    fs::write(&log, "").expect("clear log");
    fs::write(&local_base, "replacement image bytes").expect("replace local base");

    let second = prepare_runtime_plan(&plan, &options).expect("second prepare");
    let second_key = crate::cache::read_manifest(&plan.ordered_services[0].runtime_image)
        .expect("second manifest")
        .cache_key;
    assert_eq!(
        second.services[0].runtime_image.action,
        ArtifactAction::Built
    );
    assert_ne!(
        first_key, second_key,
        "the source byte identity is part of the key"
    );
    assert!(
        fs::read_to_string(log)
            .expect("log")
            .contains("create --force --name")
    );
}

#[test]
fn failing_prepare_retains_only_a_bounded_stderr_tail() {
    const EXPECTED_STDERR_TAIL_BYTES: usize = 64 * 1024;
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let helper = tmpdir.path().join("chatty-failure.sh");
    fs::write(
        &helper,
        r#"#!/bin/bash
set -euo pipefail
for ((i=0; i<12000; i++)); do
  printf 'diagnostic-%05d-abcdefghijklmnopqrstuvwxyz0123456789\n' "$i" >&2
done
printf 'FINAL-DIAGNOSTIC-MARKER\n' >&2
exit 47
"#,
    )
    .expect("helper");
    let mut perms = fs::metadata(&helper).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&helper, perms).expect("chmod");

    let error = run_container_command(
        helper.to_str().expect("helper path"),
        &[],
        Vec::new(),
        "run chatty failing prepare",
        &StreamCtx::quiet(&NoopPrepareReporter, "test"),
        false,
    )
    .expect_err("helper fails");
    let message = error.to_string();
    assert!(message.contains("FINAL-DIAGNOSTIC-MARKER"));
    assert!(
        message.len() <= EXPECTED_STDERR_TAIL_BYTES + 1024,
        "retained diagnostic was {} bytes",
        message.len()
    );
}

#[test]
fn streamed_command_reports_start_before_spawn_and_uses_the_caller_thread() {
    let caller_thread = thread::current().id();
    let spawn_reporter = RecordingReporter::default();
    let missing_bin = "/definitely/missing/hpc-compose-stream-test";
    let spawn_error = run_streamed_command_with_verbose(
        Command::new(missing_bin),
        missing_bin,
        "spawn missing streamed tool",
        &StreamCtx {
            reporter: &spawn_reporter,
            service: "spawn-service",
            phase: "spawn-phase",
            target: None,
        },
        false,
    )
    .expect_err("missing command must fail to spawn");
    assert!(spawn_error.to_string().contains("failed to execute"));
    assert_eq!(
        spawn_reporter.events(),
        vec![RecordedPrepareEvent::Started {
            service: "spawn-service".to_string(),
            phase: "spawn-phase".to_string(),
            thread: caller_thread,
        }],
        "the non-Send reporter is called synchronously before spawn"
    );

    let reporter = RecordingReporter::default();
    run_streamed_command_with_verbose(
        stream_test_command(
            "printf 'stdout padded \\t  \\n'; printf '\\n'; printf 'stdout final'; \
             printf 'stderr padded \\t  \\n' >&2; printf '\\n' >&2; printf 'stderr final' >&2",
        ),
        "/bin/sh",
        "record output",
        &StreamCtx {
            reporter: &reporter,
            service: "svc",
            phase: "streaming",
            target: None,
        },
        false,
    )
    .expect("streaming command");

    let events = reporter.events();
    assert_eq!(
        events.first(),
        Some(&RecordedPrepareEvent::Started {
            service: "svc".to_string(),
            phase: "streaming".to_string(),
            thread: caller_thread,
        })
    );
    assert!(events.iter().all(|event| {
        let event_thread = match event {
            RecordedPrepareEvent::Started { thread, .. }
            | RecordedPrepareEvent::Output { thread, .. }
            | RecordedPrepareEvent::Bytes { thread, .. } => thread,
        };
        *event_thread == caller_thread
    }));
    let mut output = events
        .iter()
        .filter_map(|event| match event {
            RecordedPrepareEvent::Output { line, .. } => Some(line.clone()),
            RecordedPrepareEvent::Started { .. } | RecordedPrepareEvent::Bytes { .. } => None,
        })
        .collect::<Vec<_>>();
    output.sort();
    assert_eq!(
        output,
        vec![
            "stderr final".to_string(),
            "stderr padded".to_string(),
            "stdout final".to_string(),
            "stdout padded".to_string(),
        ],
        "stdout and stderr are forwarded, trailing whitespace is trimmed, and blank lines are skipped"
    );

    let event_count = events.len();
    run_streamed_command_with_verbose(
        stream_test_command("printf 'quiet stdout\\n'; printf 'quiet stderr\\n' >&2"),
        "/bin/sh",
        "quiet output",
        &StreamCtx::quiet(&reporter, "svc"),
        false,
    )
    .expect("quiet command");
    assert_eq!(reporter.events().len(), event_count);
}

#[test]
fn verbose_streamed_command_kills_a_sigint_ignoring_child_on_ctrl_c() {
    let stream = StreamCtx::quiet(&NoopPrepareReporter, "test");
    let pid_file = tempfile::NamedTempFile::new().expect("pid file");
    let pid_path = pid_file.path().to_path_buf();
    let started = std::time::Instant::now();
    let error = {
        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        // `trap '' INT` mimics a tool that never reacts to the terminal's
        // SIGINT; only an explicit kill stops it before the 30 s sleep ends.
        run_streamed_command_with_verbose(
            stream_test_command(&format!(
                "trap '' INT; echo $$ > '{}'; exec sleep 30",
                pid_path.display()
            )),
            "/bin/sh",
            "import a slow image",
            &stream,
            true,
        )
        .expect_err("Ctrl-C must stop verbose prepare")
    };
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "verbose prepare must not block until the child exits: {:?}",
        started.elapsed()
    );
    let interrupted = error
        .downcast_ref::<crate::interrupt::InterruptedError>()
        .unwrap_or_else(|| panic!("expected InterruptedError, got {error:#}"));
    assert_eq!(interrupted.phase, "prepare");
    assert!(interrupted.detail.contains("import a slow image"));
    if let Some(pid) = fs::read_to_string(&pid_path)
        .ok()
        .and_then(|pid| pid.trim().parse::<i32>().ok())
    {
        // SAFETY: signal 0 only probes whether the (reaped) pid still exists.
        let alive = unsafe { libc::kill(pid, 0) } == 0;
        assert!(!alive, "the verbose child must be killed and reaped");
    }

    // Without Ctrl-C the verbose path still reports exit status.
    run_streamed_command_with_verbose(
        stream_test_command("exit 0"),
        "/bin/sh",
        "ok",
        &stream,
        true,
    )
    .expect("verbose success");
    let failed = run_streamed_command_with_verbose(
        stream_test_command("exit 4"),
        "/bin/sh",
        "fail verbosely",
        &stream,
        true,
    )
    .expect_err("verbose failure");
    assert_eq!(
        failed.to_string(),
        "failed to fail verbosely (see the streamed output above)"
    );
}

#[test]
fn streamed_command_failure_boundary_is_stderr_only_and_fully_drained() {
    let stream = StreamCtx::quiet(&NoopPrepareReporter, "test");
    let error = run_streamed_command_with_verbose(
        stream_test_command(
            "printf 'STDOUT-MUST-NOT-APPEAR\\n'; printf 'first stderr\\n' >&2; \
             (sleep 0.05; printf 'final stderr\\n' >&2) & exit 23",
        ),
        "/bin/sh",
        "exercise streamed failure",
        &stream,
        false,
    )
    .expect_err("command must fail");
    assert_eq!(
        error.to_string(),
        "failed to exercise streamed failure: first stderr\nfinal stderr"
    );
    assert!(!error.to_string().contains("STDOUT-MUST-NOT-APPEAR"));

    run_streamed_command_with_verbose(
        stream_test_command("printf 'successful stderr is diagnostic-only\\n' >&2"),
        "/bin/sh",
        "successful stderr",
        &stream,
        false,
    )
    .expect("stderr does not make a successful command fail");

    let empty = run_streamed_command_with_verbose(
        stream_test_command("exit 17"),
        "/bin/sh",
        "empty stderr",
        &stream,
        false,
    )
    .expect_err("empty stderr failure");
    assert_eq!(empty.to_string(), "failed to empty stderr: ");

    let nonempty = run_streamed_command_with_verbose(
        stream_test_command("printf '  first bytes  \\nlast bytes\\t\\n' >&2; exit 18"),
        "/bin/sh",
        "nonempty stderr",
        &stream,
        false,
    )
    .expect_err("nonempty stderr failure");
    assert_eq!(
        nonempty.to_string(),
        "failed to nonempty stderr: first bytes  \nlast bytes"
    );
}

#[test]
fn newline_free_prepare_output_is_split_into_byte_bounded_chunks() {
    use std::io::Cursor;

    const EXPECTED_OUTPUT_CHUNK_BYTES: usize = 16 * 1024;
    let input = vec![b'x'; EXPECTED_OUTPUT_CHUNK_BYTES * 3 + 17];
    let mut chunks = Vec::new();
    for_each_line_lossy(BufReader::new(Cursor::new(&input)), |chunk| {
        chunks.push(chunk);
    });

    assert!(chunks.len() > 1, "an unterminated line must be chunked");
    assert!(
        chunks
            .iter()
            .all(|chunk| chunk.len() <= EXPECTED_OUTPUT_CHUNK_BYTES),
        "every queued ASCII chunk must obey the byte bound"
    );
    assert_eq!(chunks.concat().as_bytes(), input);
}

#[test]
fn byte_bounded_output_preserves_utf8_split_at_the_chunk_boundary() {
    use std::io::Cursor;

    const OUTPUT_CHUNK_BYTES: usize = 16 * 1024;
    let mut input = vec![b'x'; OUTPUT_CHUNK_BYTES - 1];
    input.extend_from_slice("€".as_bytes());
    input.push(b'\n');
    let mut chunks = Vec::new();
    for_each_line_lossy(BufReader::new(Cursor::new(&input)), |chunk| {
        chunks.push(chunk);
    });

    let decoded = chunks.concat();
    assert_eq!(decoded.as_bytes(), &input[..input.len() - 1]);
    assert!(!decoded.contains('\u{fffd}'), "valid UTF-8 was corrupted");
}

#[test]
fn byte_bounded_output_preserves_crlf_at_the_chunk_boundary() {
    const OUTPUT_CHUNK_BYTES: usize = 16 * 1024;
    let mut input = vec![b'x'; OUTPUT_CHUNK_BYTES - 1];
    input.extend_from_slice(b"\r\nnext\r\n");
    let mut chunks = Vec::new();
    for_each_line_lossy(BufReader::new(Cursor::new(input)), |chunk| {
        chunks.push(chunk);
    });

    assert_eq!(
        chunks,
        vec!["x".repeat(OUTPUT_CHUNK_BYTES - 1), "next".to_string()]
    );
}

#[test]
fn lossy_decoder_preserves_empty_invalid_and_exact_boundary_contracts() {
    fn decode(input: &[u8]) -> Vec<String> {
        let mut lines = Vec::new();
        for_each_line_lossy(Cursor::new(input), |line| lines.push(line));
        lines
    }

    assert!(decode(&[]).is_empty());
    assert_eq!(decode(b"\n"), vec![String::new()]);
    assert_eq!(decode(b"invalid-\xff-byte\n"), vec!["invalid-�-byte"]);
    assert_eq!(decode(b"final unterminated"), vec!["final unterminated"]);
    assert_eq!(
        decode(b"trailing carriage return\r"),
        vec!["trailing carriage return"]
    );

    const OUTPUT_CHUNK_BYTES: usize = 16 * 1024;
    let exact_cap = vec![b'x'; OUTPUT_CHUNK_BYTES];
    let chunks = decode(&exact_cap);
    assert_eq!(chunks, vec!["x".repeat(OUTPUT_CHUNK_BYTES)]);
}

#[test]
fn failure_markers_are_detected_when_phrases_cross_observe_boundaries() {
    let mut stale_phrase = StreamFailureSignals::default();
    stale_phrase.observe("prefix STALE FI");
    stale_phrase.observe("LE HANDLE suffix");
    assert!(stale_phrase.is_stale_handle());

    let mut read_because = StreamFailureSignals::default();
    read_because.observe("read fai");
    read_because.observe("led bec");
    read_because.observe("ause the filesystem changed");
    assert!(read_because.is_stale_handle());

    let mut squashfs_read = StreamFailureSignals::default();
    squashfs_read.observe("squash");
    squashfs_read.observe("fs writer: read fai");
    squashfs_read.observe("led");
    assert!(squashfs_read.is_stale_handle());

    let mut missing_manifest = StreamFailureSignals::default();
    missing_manifest.observe("mani");
    missing_manifest.observe("fest un");
    missing_manifest.observe("known");
    assert!(missing_manifest.is_missing_image());

    let mut missing_tag = StreamFailureSignals::default();
    missing_tag.observe("mani");
    missing_tag.observe("fest was not fo");
    missing_tag.observe("und");
    assert!(missing_tag.is_missing_image());

    let mut unauthorized = StreamFailureSignals::default();
    unauthorized.observe("status 401 unau");
    unauthorized.observe("thorized");
    assert!(unauthorized.is_missing_image());

    let mut denied = StreamFailureSignals::default();
    denied.observe("access to the res");
    denied.observe("ource is denied");
    assert!(denied.is_missing_image());
}

#[test]
fn streamed_command_reads_verbose_env_per_call_and_preserves_failure_mode() {
    let _guard = env_lock().lock().expect("env lock");
    let verbose_env = ScopedEnvVar::capture(PREPARE_VERBOSE_ENV);
    let reporter = RecordingReporter::default();
    let stream = |phase: &'static str| StreamCtx {
        reporter: &reporter,
        service: "svc",
        phase,
        target: None,
    };

    verbose_env.remove();
    let captured_first = run_streamed_command(
        stream_test_command("printf 'captured first\\n'"),
        "/bin/sh",
        "captured first",
        &stream("captured-first"),
    );
    verbose_env.set("1");
    let verbose_success = run_streamed_command(
        stream_test_command("printf 'verbose stdout\\n'; printf 'verbose stderr\\n' >&2"),
        "/bin/sh",
        "verbose success",
        &stream("verbose-success"),
    );
    verbose_env.remove();
    let captured_second = run_streamed_command(
        stream_test_command("printf 'captured second\\n'"),
        "/bin/sh",
        "captured second",
        &stream("captured-second"),
    );
    let captured_failure = run_streamed_command(
        stream_test_command("printf 'CAPTURED-TAIL\\n' >&2; exit 19"),
        "/bin/sh",
        "captured failure",
        &stream("captured-failure"),
    );
    verbose_env.set("true");
    let verbose_failure = run_streamed_command(
        stream_test_command("printf 'VERBOSE-TAIL\\n' >&2; exit 20"),
        "/bin/sh",
        "verbose failure",
        &stream("verbose-failure"),
    );

    drop(verbose_env);

    captured_first.expect("first captured call");
    verbose_success.expect("verbose success");
    captured_second.expect("second captured call");
    assert_eq!(
        captured_failure.expect_err("captured failure").to_string(),
        "failed to captured failure: CAPTURED-TAIL"
    );
    let verbose_error = verbose_failure.expect_err("verbose failure").to_string();
    assert_eq!(
        verbose_error,
        "failed to verbose failure (see the streamed output above)"
    );
    assert!(!verbose_error.contains("VERBOSE-TAIL"));

    let events = reporter.events();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, RecordedPrepareEvent::Started { .. }))
            .count(),
        5
    );
    let mut output = events
        .iter()
        .filter_map(|event| match event {
            RecordedPrepareEvent::Output { line, .. } => Some(line.as_str()),
            RecordedPrepareEvent::Started { .. } | RecordedPrepareEvent::Bytes { .. } => None,
        })
        .collect::<Vec<_>>();
    output.sort_unstable();
    assert_eq!(
        output,
        vec!["CAPTURED-TAIL", "captured first", "captured second"]
    );
}

#[test]
fn stale_handle_marker_survives_tail_eviction_and_triggers_retry() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let counter = tmpdir.path().join("attempts");
    let importer = write_fake_import_failure(
        tmpdir.path(),
        &counter,
        "Read failed because Stale file handle",
        true,
    );
    let target = tmpdir.path().join("base.sqsh");
    let temp_dir = tmpdir.path().join("scratch");

    import_base_image_with_verbose(&EnrootImportContext {
        enroot_bin: importer.to_str().expect("importer path"),
        envs: &[],
        remote: "docker://example.invalid/image:missing",
        base_path: &target,
        temp_dir: &temp_dir,
        service: "svc",
        reporter: &NoopPrepareReporter,
        verbose: false,
    })
    .expect("early stale marker must trigger one retry");

    assert_eq!(fs::read_to_string(counter).expect("attempt count"), "2\n");
    assert_eq!(
        fs::read_to_string(target).expect("imported image"),
        "complete"
    );
}

#[test]
fn missing_image_marker_survives_tail_eviction_and_adds_remediation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let counter = tmpdir.path().join("attempts");
    let importer = write_fake_import_failure(
        tmpdir.path(),
        &counter,
        "manifest unknown: manifest not found",
        false,
    );
    let target = tmpdir.path().join("base.sqsh");
    let temp_dir = tmpdir.path().join("scratch");

    let error = import_base_image_with_verbose(&EnrootImportContext {
        enroot_bin: importer.to_str().expect("importer path"),
        envs: &[],
        remote: "docker://example.invalid/image:missing",
        base_path: &target,
        temp_dir: &temp_dir,
        service: "svc",
        reporter: &NoopPrepareReporter,
        verbose: false,
    })
    .expect_err("import must fail");

    assert!(
        error
            .to_string()
            .contains("the container image could not be pulled"),
        "early registry marker was lost: {error:#}"
    );
    assert_eq!(fs::read_to_string(counter).expect("attempt count"), "1\n");
}

#[test]
fn prepare_mounts_force_rebuild_even_with_existing_image() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);

    let mut service = fake_service(tmpdir.path());
    service.prepare.as_mut().expect("prepare").mounts = vec!["/host:/mnt".into()];
    service.prepare.as_mut().expect("prepare").force_rebuild = true;
    fs::create_dir_all(service.runtime_image.parent().expect("parent")).expect("mkdir");
    fs::write(&service.runtime_image, "cached").expect("seed");

    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let options = PrepareOptions {
        enroot_bin: fake.display().to_string(),
        keep_failed_prep: false,
        force_rebuild: false,
        ..test_prepare_options()
    };

    prepare_runtime_plan(&plan, &options).expect("prepare");
    let log_content = fs::read_to_string(log).expect("log");
    assert!(log_content.contains("create --force --name"));
}

#[test]
fn identical_remote_images_share_base_cache_path() {
    let service_a = RuntimeService {
        read_only: false,
        name: "a".into(),
        runtime_image: PathBuf::from("/tmp/a.sqsh"),
        execution: ExecutionSpec::ImageDefault,
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: ImageSource::Remote("docker://redis:7".into()),
    };
    let service_b = RuntimeService {
        name: "b".into(),
        ..service_a.clone()
    };
    assert_eq!(
        base_image_path_for_backend(
            Path::new("/shared/cache"),
            &service_a,
            RuntimeBackend::Pyxis
        ),
        base_image_path_for_backend(
            Path::new("/shared/cache"),
            &service_b,
            RuntimeBackend::Pyxis
        )
    );
}

#[test]
fn force_rebuild_refreshes_one_shared_remote_base_per_backend() {
    for backend in [RuntimeBackend::Pyxis, RuntimeBackend::Apptainer] {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join(backend.as_str());
        fs::create_dir_all(&root).expect("backend root");
        let log = root.join("runtime.log");
        let runtime_bin = match backend {
            RuntimeBackend::Pyxis => write_fake_enroot(&root, &log),
            RuntimeBackend::Apptainer => write_fake_sif_runtime(&root, &log),
            RuntimeBackend::Singularity | RuntimeBackend::Host => unreachable!("test backend"),
        };
        let compose = root.join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let remote_service = |name: &str| PlannedService {
            read_only: false,
            name: name.to_string(),
            image: ImageSource::Remote("docker://example.com/shared:1".into()),
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
        };
        let runtime_plan = build_runtime_plan(&Plan {
            name: "demo".into(),
            project_dir: root.clone(),
            spec_path: compose,
            cache_dir: root.join("cache"),
            runtime: RuntimeConfig {
                backend,
                ..RuntimeConfig::default()
            },
            slurm: SlurmConfig::default(),
            ordered_services: vec![remote_service("svc-a"), remote_service("svc-b")],
        });
        assert_eq!(
            runtime_plan.ordered_services[0].runtime_image,
            runtime_plan.ordered_services[1].runtime_image,
            "the fixture must exercise one shared base artifact"
        );

        let mut options = PrepareOptions {
            force_rebuild: true,
            ..test_prepare_options()
        };
        match backend {
            RuntimeBackend::Pyxis => options.enroot_bin = runtime_bin.display().to_string(),
            RuntimeBackend::Apptainer => options.apptainer_bin = runtime_bin.display().to_string(),
            RuntimeBackend::Singularity | RuntimeBackend::Host => unreachable!("test backend"),
        }
        let summary = prepare_runtime_plan(&runtime_plan, &options).expect("shared base prepare");

        let runtime_log = fs::read_to_string(&log).expect("runtime log");
        let build_prefix = match backend {
            RuntimeBackend::Pyxis => "import ",
            RuntimeBackend::Apptainer => "build --force ",
            RuntimeBackend::Singularity | RuntimeBackend::Host => unreachable!("test backend"),
        };
        assert_eq!(
            runtime_log
                .lines()
                .filter(|line| line.starts_with(build_prefix))
                .count(),
            1,
            "CLI force must refresh a shared base only once for backend {backend:?}"
        );

        let expected_note = match backend {
            RuntimeBackend::Pyxis => "base cache artifact is used directly at runtime",
            RuntimeBackend::Apptainer => "base SIF cache artifact is used directly at runtime",
            RuntimeBackend::Singularity | RuntimeBackend::Host => unreachable!("test backend"),
        };
        for (service, expected_action) in summary
            .services
            .iter()
            .zip([ArtifactAction::Built, ArtifactAction::Reused])
        {
            let base = service.base_image.as_ref().expect("remote base status");
            assert_eq!(base.action, expected_action);
            assert_eq!(base.note, None);
            assert_eq!(service.runtime_image.action, expected_action);
            assert_eq!(service.runtime_image.note.as_deref(), Some(expected_note));
            assert_eq!(service.runtime_image.path, base.path);
        }

        let manifest = crate::cache::read_manifest(&runtime_plan.ordered_services[0].runtime_image)
            .expect("shared base manifest");
        assert_eq!(manifest.kind, crate::cache::CacheEntryKind::Base);
        assert_eq!(
            manifest.service_names,
            vec!["svc-a".to_string(), "svc-b".to_string()]
        );
    }
}

#[test]
fn sif_backends_use_sif_cache_paths_for_remote_images() {
    let service = RuntimeService {
        read_only: false,
        name: "app".into(),
        runtime_image: PathBuf::from("/tmp/app.sif"),
        execution: ExecutionSpec::ImageDefault,
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: ImageSource::Remote("docker://ubuntu:24.04".into()),
    };

    let cache_dir = Path::new("/shared/cache");
    assert!(
        base_image_path_for_backend(cache_dir, &service, RuntimeBackend::Apptainer)
            .display()
            .to_string()
            .ends_with(".sif")
    );
    assert!(
        base_image_path_for_backend(cache_dir, &service, RuntimeBackend::Pyxis)
            .display()
            .to_string()
            .ends_with(".sqsh")
    );
}

#[test]
fn failed_prepare_cleans_up_by_default() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);

    let mut service = fake_service(tmpdir.path());
    service.prepare.as_mut().expect("prepare").commands = vec!["fail-me".into()];
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let options = PrepareOptions {
        enroot_bin: fake.display().to_string(),
        keep_failed_prep: false,
        force_rebuild: false,
        ..test_prepare_options()
    };

    let err = prepare_runtime_plan(&plan, &options).expect_err("should fail");
    assert!(err.to_string().contains("prepare command"));
    let log_content = fs::read_to_string(log).expect("log");
    assert!(log_content.contains("remove --force"));
}

#[test]
fn force_rebuild_option_rebuilds_prepared_images() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);

    let service = fake_service(tmpdir.path());
    let runtime_image = service.runtime_image.clone();
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };

    prepare_runtime_plan(
        &plan,
        &PrepareOptions {
            enroot_bin: fake.display().to_string(),
            keep_failed_prep: false,
            force_rebuild: false,
            ..test_prepare_options()
        },
    )
    .expect("prepare once");
    fs::write(&log, "").expect("clear log");
    fs::write(&runtime_image, "cached").expect("seed");

    let summary = prepare_runtime_plan(
        &plan,
        &PrepareOptions {
            enroot_bin: fake.display().to_string(),
            keep_failed_prep: false,
            force_rebuild: true,
            ..test_prepare_options()
        },
    )
    .expect("prepare twice");
    let log_content = fs::read_to_string(log).expect("log");
    assert!(log_content.contains("create --force --name"));
    assert_eq!(
        summary.services[0].runtime_image.action,
        ArtifactAction::Built
    );
    assert_eq!(
        summary.services[0].runtime_image.note.as_deref(),
        Some("rebuilt because --force/--force-rebuild was requested")
    );
}

#[test]
fn pyxis_prepared_action_and_note_contract_covers_reuse_force_and_mounts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let normal_root = tmpdir.path().join("normal");
    fs::create_dir_all(&normal_root).expect("normal root");
    let normal_log = normal_root.join("enroot.log");
    let normal_fake = write_fake_enroot(&normal_root, &normal_log);
    let normal_plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: normal_root.join("cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![fake_service(&normal_root)],
    };
    let normal_options = PrepareOptions {
        enroot_bin: normal_fake.display().to_string(),
        ..test_prepare_options()
    };

    prepare_runtime_plan(&normal_plan, &normal_options).expect("initial Pyxis prepare");
    let reused = prepare_runtime_plan(&normal_plan, &normal_options).expect("cached Pyxis prepare");
    assert_runtime_artifact_status(&reused, ArtifactAction::Reused, None);

    let forced = prepare_runtime_plan(
        &normal_plan,
        &PrepareOptions {
            force_rebuild: true,
            ..normal_options.clone()
        },
    )
    .expect("forced Pyxis prepare");
    assert_runtime_artifact_status(
        &forced,
        ArtifactAction::Built,
        Some("rebuilt because --force/--force-rebuild was requested"),
    );

    let mount_root = tmpdir.path().join("mounts");
    fs::create_dir_all(&mount_root).expect("mount root");
    let mount_log = mount_root.join("enroot.log");
    let mount_fake = write_fake_enroot(&mount_root, &mount_log);
    let mut mount_service = fake_service(&mount_root);
    let prepare = mount_service.prepare.as_mut().expect("prepare");
    prepare.mounts = vec!["/host:/mnt".into()];
    prepare.force_rebuild = true;
    let mount_plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: mount_root.join("cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![mount_service],
    };
    let mount_options = PrepareOptions {
        enroot_bin: mount_fake.display().to_string(),
        ..test_prepare_options()
    };
    prepare_runtime_plan(&mount_plan, &mount_options).expect("initial mounted Pyxis prepare");
    let mount_forced =
        prepare_runtime_plan(&mount_plan, &mount_options).expect("cached mounted Pyxis prepare");
    assert_runtime_artifact_status(
        &mount_forced,
        ArtifactAction::Built,
        Some("rebuilt because prepare.mounts are present"),
    );
    let both_forced = prepare_runtime_plan(
        &mount_plan,
        &PrepareOptions {
            force_rebuild: true,
            ..mount_options
        },
    )
    .expect("CLI-forced mounted Pyxis prepare");
    assert_runtime_artifact_status(
        &both_forced,
        ArtifactAction::Built,
        Some("rebuilt because --force/--force-rebuild was requested"),
    );
}

#[test]
fn sif_prepared_action_and_note_contract_covers_reuse_force_and_mounts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("sif-runtime.log");
    let fake = write_fake_sif_runtime(tmpdir.path(), &log);
    let normal_plan = fake_sif_prepared_plan(&tmpdir.path().join("normal"), false);
    let normal_options = PrepareOptions {
        apptainer_bin: fake.display().to_string(),
        ..test_prepare_options()
    };

    prepare_runtime_plan(&normal_plan, &normal_options).expect("initial SIF prepare");
    let reused = prepare_runtime_plan(&normal_plan, &normal_options).expect("cached SIF prepare");
    assert_runtime_artifact_status(&reused, ArtifactAction::Reused, None);

    let forced = prepare_runtime_plan(
        &normal_plan,
        &PrepareOptions {
            force_rebuild: true,
            ..normal_options.clone()
        },
    )
    .expect("forced SIF prepare");
    assert_runtime_artifact_status(
        &forced,
        ArtifactAction::Built,
        Some("rebuilt because --force/--force-rebuild was requested"),
    );

    let mount_plan = fake_sif_prepared_plan(&tmpdir.path().join("mounts"), true);
    prepare_runtime_plan(&mount_plan, &normal_options).expect("initial mounted SIF prepare");
    let mount_forced =
        prepare_runtime_plan(&mount_plan, &normal_options).expect("cached mounted SIF prepare");
    assert_runtime_artifact_status(
        &mount_forced,
        ArtifactAction::Built,
        Some("rebuilt because prepare.mounts are present"),
    );
    let both_forced = prepare_runtime_plan(
        &mount_plan,
        &PrepareOptions {
            force_rebuild: true,
            ..normal_options
        },
    )
    .expect("CLI-forced mounted SIF prepare");
    assert_runtime_artifact_status(
        &both_forced,
        ArtifactAction::Built,
        Some("rebuilt because --force/--force-rebuild was requested"),
    );
}

#[test]
fn helper_defaults_and_paths_cover_remaining_prepare_helpers() {
    let defaults = PrepareOptions::default();
    assert_eq!(defaults.enroot_bin, "enroot");
    assert!(!defaults.keep_failed_prep);
    assert!(!defaults.force_rebuild);

    let cache_dir = Path::new("/shared/cache");
    let service = RuntimeService {
        read_only: false,
        name: "svc/name".into(),
        runtime_image: PathBuf::from("/tmp/runtime.sqsh"),
        execution: ExecutionSpec::ImageDefault,
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: ImageSource::LocalSqsh(PathBuf::from("/tmp/local-image.sqsh")),
    };
    assert_eq!(base_image_cache_key(&service).len(), 64);
    assert!(temporary_rootfs_name(&service).starts_with("hpc-compose-svc_name-"));
    assert_eq!(
        crate::domain::short_digest_prefix("1234567890abcdef1234"),
        "1234567890abcdef"
    );
    assert_eq!(
        crate::domain::artifact_filename_token("svc/name"),
        "svc_name"
    );
    assert_eq!(image_label(&service.source), "local-image");
    let temp = cache_dir.join("enroot/tmp");
    let data = cache_dir.join("enroot/data");
    let envs = enroot_env(cache_dir, &data, &temp, false);
    assert_eq!(envs.len(), 3);
    assert!(envs[0].1.contains("enroot/cache"));
    assert!(
        envs.iter()
            .any(|(key, value)| key == "ENROOT_DATA_PATH" && value.contains("enroot/data"))
    );
    assert!(
        envs.iter()
            .any(|(key, value)| key == "ENROOT_TEMP_PATH" && value.contains("enroot/tmp"))
    );
    assert!(!envs.iter().any(|(key, _)| key == "NVIDIA_VISIBLE_DEVICES"));
    let envs_no_gpu = enroot_env(cache_dir, &data, &temp, true);
    assert_eq!(envs_no_gpu.len(), 4);
    assert!(
        envs_no_gpu
            .iter()
            .any(|(key, value)| key == "NVIDIA_VISIBLE_DEVICES" && value == "void")
    );
}

#[test]
fn temporary_rootfs_names_preserve_exact_artifact_filename_token_prefixes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut service = fake_service(tmpdir.path());

    for &(service_name, expected_token) in crate::domain::ARTIFACT_FILENAME_TOKEN_CASES {
        service.name = service_name.to_string();
        let rootfs_name = temporary_rootfs_name(&service);
        let dynamic_name = rootfs_name
            .strip_prefix("hpc-compose-")
            .expect("rootfs prefix");
        let mut components = dynamic_name.rsplitn(4, '-');
        let sequence = components.next().expect("sequence");
        let nanos = components.next().expect("nanoseconds");
        let pid = components.next().expect("pid");
        let actual_token = components.next().expect("artifact filename token");

        assert_eq!(
            actual_token, expected_token,
            "service name {service_name:?}"
        );
        for (label, value) in [("pid", pid), ("nanoseconds", nanos), ("sequence", sequence)] {
            assert!(
                !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()),
                "{label} component should be numeric in {rootfs_name:?}"
            );
        }
    }
}

#[test]
fn consecutive_temporary_rootfs_names_are_unique_with_the_same_structure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let service = fake_service(tmpdir.path());
    let prefix = format!(
        "hpc-compose-{}-{}-",
        crate::domain::artifact_filename_token(&service.name),
        std::process::id()
    );

    let first = temporary_rootfs_name(&service);
    let second = temporary_rootfs_name(&service);

    assert_ne!(first, second, "consecutive rootfs names must not collide");
    for name in [&first, &second] {
        let dynamic = name.strip_prefix(&prefix).expect("stable rootfs prefix");
        let (nanos, sequence) = dynamic
            .split_once('-')
            .expect("nanoseconds and sequence components");
        for (label, value) in [("nanoseconds", nanos), ("sequence", sequence)] {
            assert!(
                !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()),
                "{label} component should be numeric in {name:?}"
            );
        }
    }
}

#[test]
fn consecutive_artifact_staging_paths_are_unique_and_retain_image_extensions() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    for extension in ["sqsh", "sif"] {
        let target = tmpdir.path().join(format!("runtime.{extension}"));
        let first = temporary_artifact_staging_path(&target);
        let second = temporary_artifact_staging_path(&target);
        let prefix = format!(".runtime.hpc-compose-stage-{}-", std::process::id());
        let suffix = format!(".{extension}");

        assert_ne!(first, second, "consecutive staging paths must not collide");
        for path in [&first, &second] {
            assert_eq!(path.parent(), target.parent());
            assert_eq!(
                path.extension().and_then(|value| value.to_str()),
                Some(extension)
            );
            let file_name = path
                .file_name()
                .and_then(|value| value.to_str())
                .expect("UTF-8 staging filename");
            let dynamic = file_name
                .strip_prefix(&prefix)
                .and_then(|value| value.strip_suffix(&suffix))
                .expect("stable staging filename structure");
            let (nanos, sequence) = dynamic
                .split_once('-')
                .expect("nanoseconds and sequence components");
            for (label, value) in [("nanoseconds", nanos), ("sequence", sequence)] {
                assert!(
                    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()),
                    "{label} component should be numeric in {file_name:?}"
                );
            }
        }
    }
}

#[test]
fn enroot_data_dir_follows_scratch_redirect() {
    let cache = Path::new("/shared/cache");
    // Default scratch keeps the prepare rootfs on the persistent shared cache.
    assert_eq!(
        enroot_data_dir(&cache.join("enroot/tmp"), cache),
        cache.join("enroot/data")
    );
    // A redirected (node-local) scratch moves the transient rootfs node-local too,
    // under a prefix reserved for hpc-compose.
    let local = Path::new("/tmp/me-hpc-compose-enroot");
    let data = enroot_data_dir(local, cache);
    assert!(
        data.starts_with(local),
        "data dir {data:?} should be node-local"
    );
    assert!(
        data.file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("hpc-compose-enroot-data-")),
        "data dir {data:?} should have the hpc-compose prefix"
    );
}

#[test]
fn prepare_runtime_plan_covers_local_missing_and_remote_without_prepare() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);

    let local_present_path = tmpdir.path().join("present.sqsh");
    fs::write(&local_present_path, "x").expect("present local");
    let local_present = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache-local"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "local-present".into(),
            runtime_image: local_present_path.clone(),
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::LocalSqsh(local_present_path.clone()),
        }],
    };
    let local_summary = prepare_runtime_plan(
        &local_present,
        &PrepareOptions {
            enroot_bin: fake.display().to_string(),
            keep_failed_prep: false,
            force_rebuild: false,
            ..test_prepare_options()
        },
    )
    .expect("local present");
    assert_eq!(
        local_summary.services[0].runtime_image.action,
        ArtifactAction::Present
    );
    assert_eq!(
        local_summary.services[0].runtime_image.note.as_deref(),
        Some("uses local .sqsh directly")
    );

    let local_missing = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "local".into(),
            runtime_image: tmpdir.path().join("local.sqsh"),
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::LocalSqsh(tmpdir.path().join("missing.sqsh")),
        }],
    };
    let err = prepare_runtime_plan(
        &local_missing,
        &PrepareOptions {
            enroot_bin: fake.display().to_string(),
            keep_failed_prep: false,
            force_rebuild: false,
            ..test_prepare_options()
        },
    )
    .expect_err("local missing");
    assert!(err.to_string().contains("does not exist"));
    fs::create_dir(tmpdir.path().join("missing.sqsh")).expect("directory with image extension");
    let err = prepare_runtime_plan(
        &local_missing,
        &PrepareOptions {
            enroot_bin: fake.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect_err("directory must not pass as a direct local image");
    assert!(err.to_string().contains("regular file"));

    let remote_no_prepare = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache2"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "redis".into(),
            runtime_image: tmpdir.path().join("cache2/base/redis.sqsh"),
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::Remote("docker://redis:7".into()),
        }],
    };
    let summary = prepare_runtime_plan(
        &remote_no_prepare,
        &PrepareOptions {
            enroot_bin: fake.display().to_string(),
            keep_failed_prep: false,
            force_rebuild: false,
            ..test_prepare_options()
        },
    )
    .expect("remote no prepare");
    assert_eq!(
        summary.services[0].runtime_image.action,
        ArtifactAction::Built
    );
    assert_eq!(
        summary.services[0].runtime_image.note.as_deref(),
        Some("base cache artifact is used directly at runtime")
    );
}

#[test]
fn local_sqsh_prepare_and_helper_failures_cover_remaining_branches() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);
    let local_base = tmpdir.path().join("local-base.sqsh");
    fs::write(&local_base, "x").expect("local base");

    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "local-prepared".into(),
            runtime_image: tmpdir.path().join("cache/prepared/local-prepared.sqsh"),
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: Some(PreparedImageSpec {
                commands: vec!["echo local".into()],
                mounts: vec!["/host:/mnt".into()],
                env: vec![("KEY".into(), "VALUE".into())],
                root: false,
                force_rebuild: false,
            }),
            source: ImageSource::LocalSqsh(local_base),
        }],
    };
    let summary = prepare_runtime_plan(
        &plan,
        &PrepareOptions {
            enroot_bin: fake.display().to_string(),
            keep_failed_prep: false,
            force_rebuild: false,
            ..test_prepare_options()
        },
    )
    .expect("local prepare");
    assert!(summary.services[0].base_image.is_none());
    assert_eq!(
        summary.services[0].runtime_image.action,
        ArtifactAction::Built
    );
    let log_content = fs::read_to_string(&log).expect("log");
    assert!(!log_content.contains("import"));
    assert!(log_content.contains("--mount /host:/mnt"));
    assert!(!log_content.contains("start --root --rw"));

    let err = ensure_parent_dir(Path::new("/")).expect_err("root has no parent");
    assert!(err.to_string().contains("does not have a parent directory"));

    let err = run_container_command(
        "/definitely/missing/enroot",
        &[],
        vec!["version".to_string()],
        "probe missing binary",
        &StreamCtx::quiet(&NoopPrepareReporter, "test"),
        false,
    )
    .expect_err("missing binary execution");
    assert!(err.to_string().contains("failed to execute"));
}

#[test]
fn keep_failed_prep_and_binary_errors_cover_failure_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);

    let mut service = fake_service(tmpdir.path());
    service.prepare.as_mut().expect("prepare").commands = vec!["fail-me".into()];
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let err = prepare_runtime_plan(
        &plan,
        &PrepareOptions {
            enroot_bin: fake.display().to_string(),
            keep_failed_prep: true,
            force_rebuild: false,
            ..test_prepare_options()
        },
    )
    .expect_err("should fail");
    assert!(err.to_string().contains("prepare command"));
    let log_content = fs::read_to_string(log).expect("log");
    let remove_count = log_content.matches("remove --force").count();
    assert_eq!(remove_count, 1);

    let err = ensure_binary_available("/definitely/missing/enroot", "missing")
        .expect_err("missing binary");
    assert!(err.to_string().contains("missing"));
    assert_eq!(
        crate::exit::classify(&err),
        crate::exit::ExitCode::Environment
    );
    assert_eq!(crate::exit::exit_code_for(&err), 3);
}

#[test]
fn helper_paths_binary_search_and_run_failures_are_reported() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: cache_dir.clone(),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: Vec::new(),
    };
    create_cache_dirs(&plan).expect("create cache dirs");
    for suffix in [
        "base",
        "prepared",
        "enroot/cache",
        "enroot/data",
        "enroot/tmp",
    ] {
        assert!(cache_dir.join(suffix).exists(), "{suffix} missing");
    }

    let _guard = env_lock().lock().expect("env lock");
    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let helper = bin_dir.join("enroot-ok");
    fs::write(
            &helper,
            "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == fail ]]; then echo boom >&2; exit 7; fi\nexit 0\n",
        )
        .expect("helper");
    let mut perms = fs::metadata(&helper).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&helper, perms).expect("chmod");
    let path_env = ScopedEnvVar::capture("PATH");
    let joined = env::join_paths(
        std::iter::once(bin_dir.clone()).chain(
            path_env
                .previous
                .as_ref()
                .into_iter()
                .flat_map(env::split_paths),
        ),
    )
    .expect("join path");
    path_env.set(joined);
    ensure_binary_available("enroot-ok", "missing in path").expect("binary on path");
    let err = run_container_command(
        helper.to_str().expect("helper"),
        &[],
        vec!["fail".to_string()],
        "run failing command",
        &StreamCtx::quiet(&NoopPrepareReporter, "test"),
        false,
    )
    .expect_err("failing helper");
    assert!(
        err.to_string()
            .contains("failed to run failing command: boom")
    );
}

#[test]
fn sif_remote_base_builds_reuses_and_writes_manifest() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("sif-runtime.log");
    let fake = write_fake_sif_runtime(tmpdir.path(), &log);
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let plan = Plan {
        name: "demo".into(),
        project_dir: tmpdir.path().to_path_buf(),
        spec_path: compose,
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Apptainer,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![PlannedService {
            read_only: false,
            name: "app".into(),
            image: ImageSource::Remote("docker://example.com/app:1".into()),
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
        }],
    };
    let runtime_plan = build_runtime_plan(&plan);
    let options = PrepareOptions {
        apptainer_bin: fake.display().to_string(),
        ..test_prepare_options()
    };

    let first = prepare_runtime_plan(&runtime_plan, &options).expect("first prepare");
    assert_eq!(
        first.services[0].base_image.as_ref().expect("base").action,
        ArtifactAction::Built
    );
    assert_eq!(
        first.services[0].runtime_image.note.as_deref(),
        Some("base SIF cache artifact is used directly at runtime")
    );
    assert!(runtime_plan.ordered_services[0].runtime_image.exists());
    let manifest = crate::cache::read_manifest(&runtime_plan.ordered_services[0].runtime_image)
        .expect("base manifest");
    assert_eq!(manifest.kind, crate::cache::CacheEntryKind::Base);
    assert!(
        fs::read_to_string(&log)
            .expect("log")
            .contains("docker://example.com/app:1")
    );

    fs::write(&log, "").expect("clear log");
    let second = prepare_runtime_plan(&runtime_plan, &options).expect("second prepare");
    assert_eq!(
        second.services[0].base_image.as_ref().expect("base").action,
        ArtifactAction::Reused
    );
    assert!(
        !fs::read_to_string(&log)
            .expect("log")
            .contains("build --force")
    );
}

#[test]
fn sif_local_images_are_validated_for_sif_backends() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("sif-runtime.log");
    let fake = write_fake_sif_runtime(tmpdir.path(), &log);
    let local_sif = tmpdir.path().join("local.sif");
    fs::write(&local_sif, "sif").expect("local sif");
    let local_sqsh = tmpdir.path().join("local.sqsh");
    fs::write(&local_sqsh, "sqsh").expect("local sqsh");

    let present = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache-present"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Singularity,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "local-sif".into(),
            runtime_image: local_sif.clone(),
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::LocalSif(local_sif.clone()),
        }],
    };
    let summary = prepare_runtime_plan(
        &present,
        &PrepareOptions {
            singularity_bin: fake.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect("local sif present");
    assert_eq!(
        summary.services[0].runtime_image.action,
        ArtifactAction::Present
    );
    assert_eq!(
        summary.services[0].runtime_image.note.as_deref(),
        Some("uses local .sif directly")
    );

    let missing = RuntimePlan {
        cache_dir: tmpdir.path().join("cache-missing"),
        ordered_services: vec![RuntimeService {
            name: "missing-sif".into(),
            runtime_image: tmpdir.path().join("missing.sif"),
            source: ImageSource::LocalSif(tmpdir.path().join("missing.sif")),
            ..present.ordered_services[0].clone()
        }],
        ..present.clone()
    };
    let err = prepare_runtime_plan(
        &missing,
        &PrepareOptions {
            singularity_bin: fake.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect_err("missing local sif");
    assert!(err.to_string().contains("does not exist"));

    let wrong_format = RuntimePlan {
        cache_dir: tmpdir.path().join("cache-sqsh"),
        ordered_services: vec![RuntimeService {
            name: "local-sqsh".into(),
            runtime_image: local_sqsh.clone(),
            source: ImageSource::LocalSqsh(local_sqsh),
            ..present.ordered_services[0].clone()
        }],
        ..present
    };
    let err = prepare_runtime_plan(
        &wrong_format,
        &PrepareOptions {
            singularity_bin: fake.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect_err("sqsh rejected by sif backend");
    assert!(err.to_string().contains("requires SIF images"));
}

#[test]
fn sif_prepare_sequence_uses_sandbox_flags_and_backend_cache_key() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("sif-runtime.log");
    let fake = write_fake_sif_runtime(tmpdir.path(), &log);
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let prepare = PreparedImageSpec {
        commands: vec!["echo setup".into()],
        mounts: vec!["/host:/mnt".into()],
        env: vec![("KEY".into(), "VALUE".into())],
        root: true,
        force_rebuild: false,
    };
    let plan = Plan {
        name: "demo".into(),
        project_dir: tmpdir.path().to_path_buf(),
        spec_path: compose,
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Apptainer,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![PlannedService {
            read_only: false,
            name: "prepared-sif".into(),
            image: ImageSource::Remote("docker://example.com/prepared:1".into()),
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: Some(prepare.clone()),
        }],
    };
    let runtime_plan = build_runtime_plan(&plan);
    let service = &runtime_plan.ordered_services[0];

    let summary = prepare_runtime_plan(
        &runtime_plan,
        &PrepareOptions {
            apptainer_bin: fake.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect("sif prepare");
    assert_eq!(
        summary.services[0].runtime_image.action,
        ArtifactAction::Built
    );
    assert!(service.runtime_image.exists());

    let log_content = fs::read_to_string(&log).expect("log");
    assert!(log_content.contains("build --force --sandbox --fakeroot"));
    assert!(log_content.contains("exec --writable --fakeroot"));
    assert!(log_content.contains("--bind /host:/mnt"));
    assert!(log_content.contains("--env KEY=VALUE"));
    assert!(
        log_content.contains(".hpc-compose-stage-"),
        "the image tool writes a sibling staging artifact before publication"
    );
    assert!(
        !fs::read_dir(runtime_plan.cache_dir.join("prepared"))
            .expect("prepared dir")
            .any(|entry| entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .ends_with(".sandbox"))
    );

    let manifest = crate::cache::read_manifest(&service.runtime_image).expect("manifest");
    let expected_from_plan = prepared_image_cache_key_from_plan(
        &plan.ordered_services[0],
        &prepare,
        RuntimeBackend::Apptainer,
    );
    assert_eq!(manifest.cache_key, expected_from_plan);
    assert_eq!(
        manifest.cache_key,
        prepared_image_cache_key(service, &prepare, RuntimeBackend::Apptainer)
    );
}

#[test]
fn failed_sif_prepare_cleanup_respects_keep_failed_prep() {
    for (keep_failed_prep, should_keep_sandbox) in [(false, false), (true, true)] {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let log = tmpdir.path().join("sif-runtime.log");
        let fake = write_fake_sif_runtime(tmpdir.path(), &log);
        let local_sif = tmpdir.path().join("base.sif");
        fs::write(&local_sif, "sif").expect("local sif");
        let plan = RuntimePlan {
            name: "demo".into(),
            cache_dir: tmpdir.path().join("cache"),
            runtime: RuntimeConfig {
                backend: RuntimeBackend::Apptainer,
                ..RuntimeConfig::default()
            },
            slurm: SlurmConfig::default(),
            ordered_services: vec![RuntimeService {
                read_only: false,
                name: "bad-prepare".into(),
                runtime_image: tmpdir.path().join("cache/prepared/bad-prepare.sif"),
                execution: ExecutionSpec::ImageDefault,
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: Some(PreparedImageSpec {
                    commands: vec!["fail-me".into()],
                    mounts: Vec::new(),
                    env: Vec::new(),
                    root: false,
                    force_rebuild: false,
                }),
                source: ImageSource::LocalSif(local_sif),
            }],
        };
        let err = prepare_runtime_plan(
            &plan,
            &PrepareOptions {
                apptainer_bin: fake.display().to_string(),
                keep_failed_prep,
                ..test_prepare_options()
            },
        )
        .expect_err("prepare failure");
        assert!(err.to_string().contains("run prepare command"));
        let sandbox_left = fs::read_dir(plan.cache_dir.join("prepared"))
            .expect("prepared dir")
            .any(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".sandbox")
            });
        assert_eq!(sandbox_left, should_keep_sandbox);
    }
}

#[test]
fn runtime_path_and_command_helpers_cover_remaining_branches() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let plan = Plan {
        name: "demo".into(),
        project_dir: tmpdir.path().to_path_buf(),
        spec_path: compose,
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            PlannedService {
                read_only: false,
                name: "local".into(),
                image: ImageSource::LocalSqsh(PathBuf::from("/tmp/local.sqsh")),
                execution: ExecutionSpec::ImageDefault,
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: None,
            },
            PlannedService {
                read_only: false,
                name: "prepared".into(),
                image: ImageSource::LocalSqsh(PathBuf::from("/tmp/base.sqsh")),
                execution: ExecutionSpec::ImageDefault,
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                wrap: None,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: Some(PreparedImageSpec {
                    commands: vec!["echo hi".into()],
                    mounts: Vec::new(),
                    env: Vec::new(),
                    root: true,
                    force_rebuild: false,
                }),
            },
        ],
    };
    let runtime = build_runtime_plan(&plan);
    assert_eq!(
        runtime.ordered_services[0].runtime_image,
        PathBuf::from("/tmp/local.sqsh")
    );
    assert!(
        runtime.ordered_services[1]
            .runtime_image
            .display()
            .to_string()
            .contains("/prepared/")
    );
    assert!(
        prepared_image_cache_key_from_plan(
            &plan.ordered_services[1],
            plan.ordered_services[1].prepare.as_ref().expect("prepare"),
            plan.runtime.backend
        )
        .len()
            > 10
    );
    assert!(
        prepared_image_cache_key(
            &runtime.ordered_services[1],
            runtime.ordered_services[1]
                .prepare
                .as_ref()
                .expect("prepare"),
            plan.runtime.backend
        )
        .len()
            > 10
    );
}

#[test]
fn resolve_enroot_temp_dir_applies_precedence_and_default() {
    let cache = Path::new("/shared/cache");
    assert_eq!(
        resolve_enroot_temp_dir(None, None, None, cache),
        cache.join("enroot/tmp")
    );
    assert_eq!(
        resolve_enroot_temp_dir(None, None, Some("/local/from-settings"), cache),
        PathBuf::from("/local/from-settings")
    );
    assert_eq!(
        resolve_enroot_temp_dir(
            None,
            Some("/local/from-spec"),
            Some("/local/from-settings"),
            cache
        ),
        PathBuf::from("/local/from-spec")
    );
    assert_eq!(
        resolve_enroot_temp_dir(
            Some("/local/from-env"),
            Some("/local/from-spec"),
            Some("/local/from-settings"),
            cache
        ),
        PathBuf::from("/local/from-env")
    );
    // Blank values fall through to the next layer.
    assert_eq!(
        resolve_enroot_temp_dir(Some("  "), None, None, cache),
        cache.join("enroot/tmp")
    );
}

#[test]
fn prepare_truthy_flags_preserve_case_whitespace_and_false_value_parity() {
    let _guard = env_lock().lock().expect("env lock");
    let gpu_env = ScopedEnvVar::capture(PREPARE_GPU_ENV);
    let verbose_env = ScopedEnvVar::capture(PREPARE_VERBOSE_ENV);

    gpu_env.remove();
    verbose_env.remove();
    let defaults = (
        gpu_flag_enabled(None),
        prepare_gpu_enabled(),
        prepare_verbose_enabled(),
    );

    let mut observations = Vec::new();
    for (value, expected) in [
        ("1", true),
        ("true", true),
        ("TRUE", true),
        ("yes", true),
        ("On", true),
        ("  true  ", true),
        ("0", false),
        ("false", false),
        (" FALSE ", false),
        ("no", false),
        ("", false),
        ("  ", false),
        ("maybe", false),
    ] {
        gpu_env.set(value);
        verbose_env.set(value);
        observations.push((
            value,
            expected,
            gpu_flag_enabled(Some(value)),
            prepare_gpu_enabled(),
            prepare_verbose_enabled(),
        ));
    }

    drop(gpu_env);
    drop(verbose_env);

    assert_eq!(defaults, (false, false, false));
    for (value, expected, pure, gpu_env, verbose_env) in observations {
        assert_eq!(pure, expected, "pure {value:?}");
        assert_eq!(gpu_env, expected, "gpu env {value:?}");
        assert_eq!(verbose_env, expected, "verbose env {value:?}");
    }
}

#[test]
fn is_stale_handle_error_detects_estale_signatures() {
    assert!(is_stale_handle_error(&anyhow::Error::msg(
        "failed to import base image: Read failed because Stale file handle"
    )));
    assert!(is_stale_handle_error(&anyhow::Error::msg(
        "Creating squashfs filesystem... read failed because stale file handle"
    )));
    assert!(!is_stale_handle_error(&anyhow::Error::msg(
        "failed to import base image: manifest unknown"
    )));
}

#[test]
fn is_missing_image_error_detects_registry_rejections() {
    assert!(is_missing_image_error(&anyhow::Error::msg(
        "failed to import base image: manifest unknown: manifest unknown"
    )));
    assert!(is_missing_image_error(&anyhow::Error::msg(
        "Error reading manifest 2.3.1-cuda12.1-cudnn9-runtime: manifest not found"
    )));
    assert!(is_missing_image_error(&anyhow::Error::msg(
        "unexpected http status 401 Unauthorized"
    )));
    // A stale-handle failure is a filesystem problem, not a missing image.
    assert!(!is_missing_image_error(&anyhow::Error::msg(
        "Read failed because Stale file handle"
    )));
}

#[test]
fn sif_prepare_points_apptainer_caches_at_the_cache_dir() {
    // Without these env vars, Apptainer caches layers in $HOME and builds in /tmp.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("sif-runtime.log");
    let fake = write_fake_sif_runtime(tmpdir.path(), &log);
    let env_log = tmpdir.path().join("env.log");
    let wrapper = tmpdir.path().join("apptainer-wrapper.sh");
    fs::write(
        &wrapper,
        format!(
            "#!/bin/bash\necho \"${{APPTAINER_CACHEDIR:-unset}} ${{SINGULARITY_TMPDIR:-unset}}\" >> '{}'\nexec '{}' \"$@\"\n",
            env_log.display(),
            fake.display()
        ),
    )
    .expect("wrapper");
    fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).expect("chmod wrapper");
    let plan = fake_sif_prepared_plan(&tmpdir.path().join("plan"), false);
    prepare_runtime_plan(
        &plan,
        &PrepareOptions {
            apptainer_bin: wrapper.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect("SIF prepare");
    let seen = fs::read_to_string(&env_log).expect("env log");
    let expected_cache = plan.cache_dir.join("apptainer-cache").display().to_string();
    for line in seen.lines() {
        let (cache, temp) = line.split_once(' ').expect("two fields");
        if std::env::var_os("APPTAINER_CACHEDIR").is_none() {
            assert_eq!(cache, expected_cache);
        }
        if std::env::var_os("SINGULARITY_TMPDIR").is_none() {
            assert_ne!(temp, "unset");
        }
    }
    assert!(Path::new(&expected_cache).is_dir());
}

#[test]
fn sif_cache_defaults_keep_either_spelling_the_user_set() {
    let names = |set: &[&str]| {
        sif_cache_defaults("/c", "/t", |name| set.contains(&name))
            .into_iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(&[]),
        [
            "APPTAINER_CACHEDIR",
            "SINGULARITY_CACHEDIR",
            "APPTAINER_TMPDIR",
            "SINGULARITY_TMPDIR"
        ]
    );
    assert_eq!(
        names(&["SINGULARITY_CACHEDIR"]),
        ["APPTAINER_TMPDIR", "SINGULARITY_TMPDIR"]
    );
    assert_eq!(
        names(&["APPTAINER_TMPDIR"]),
        ["APPTAINER_CACHEDIR", "SINGULARITY_CACHEDIR"]
    );
}

#[test]
fn prepare_options_explicit_verbose_and_gpu_hook_override_environment_without_reading_env() {
    let options = PrepareOptions {
        verbose: Some(false),
        gpu_hook: Some(true),
        ..PrepareOptions::default()
    };
    assert!(!options.effective_verbose());
    assert!(options.effective_gpu_hook());

    let strict = PrepareOptions {
        verbose: Some(true),
        gpu_hook: Some(false),
        ..PrepareOptions::default()
    };
    assert!(strict.effective_verbose());
    assert!(!strict.effective_gpu_hook());
}

#[cfg(unix)]
#[test]
fn sif_sandbox_root_dir_follows_scratch_redirect_and_cleans_up_on_drop() {
    let cache = Path::new("/shared/cache");
    assert_eq!(
        sif_sandbox_root_dir(&cache.join("enroot/tmp"), cache),
        cache.join("prepared")
    );
    let local = Path::new("/tmp/me-hpc-compose-scratch");
    let redirected = sif_sandbox_root_dir(local, cache);
    assert!(redirected.starts_with(local));
    assert!(
        redirected
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("hpc-compose-sif-sandbox-"))
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("apptainer.log");
    let fake_apptainer = write_fake_sif_runtime(tmpdir.path(), &log);
    let local_scratch = tmpdir.path().join("node-local-scratch");
    let cache_dir = tmpdir.path().join("shared-cache");
    let runtime_image = cache_dir.join("prepared/abc-app.sif");
    let plan = RuntimePlan {
        name: "sif-demo".into(),
        cache_dir: cache_dir.clone(),
        runtime: crate::spec::RuntimeConfig {
            backend: crate::spec::RuntimeBackend::Apptainer,
            ..crate::spec::RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            enroot_temp_dir: Some(local_scratch.display().to_string()),
            ..SlurmConfig::default()
        },
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "app".into(),
            runtime_image,
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: Some(PreparedImageSpec {
                commands: vec!["echo build".into()],
                mounts: Vec::new(),
                env: Vec::new(),
                root: true,
                force_rebuild: false,
            }),
            source: ImageSource::Remote("docker://alpine:3.20".into()),
        }],
    };
    let options = PrepareOptions {
        apptainer_bin: fake_apptainer.display().to_string(),
        ..test_prepare_options()
    };

    prepare_runtime_plan(&plan, &options).expect("sif prepare");
    let logged = fs::read_to_string(&log).expect("apptainer log");
    assert!(
        logged.contains(&local_scratch.display().to_string()),
        "sandbox unpack should target redirected node-local scratch, got:\n{logged}"
    );
    let remaining: Vec<_> = fs::read_dir(&local_scratch)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.file_name())
        .collect();
    assert!(
        remaining.is_empty(),
        "private SIF sandbox root should be removed on Drop, left: {remaining:?}"
    );
}

#[test]
fn overlapping_prepares_reserve_private_scratch_and_only_clean_their_own() {
    fn exercise<T>(root: &Path, expected: usize, initialize: impl Fn() -> T) {
        let paths = || {
            fs::read_dir(root)
                .expect("scratch directory")
                .map(|entry| entry.expect("scratch entry").path())
                .collect::<HashSet<_>>()
        };
        let initial = paths();
        let first = initialize();
        let one = paths();
        let second = initialize();
        let two = paths();
        assert_eq!(one.len(), initial.len() + expected);
        assert_eq!(two.len(), one.len() + expected);
        for dir in two.difference(&initial) {
            let mode = fs::metadata(dir)
                .expect("scratch mode")
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o700);
            fs::write(dir.join("work"), "in flight").expect("scratch file");
        }
        drop(first);
        assert_eq!(paths().len(), one.len());
        assert!(two.difference(&one).all(|dir| dir.join("work").is_file()));
        drop(second);
        assert_eq!(paths(), initial);
    }

    let _guard = env_lock().lock().expect("env lock");
    let temp_override = ScopedEnvVar::capture(ENROOT_TEMP_DIR_ENV);
    temp_override.remove();
    let tmp = tempfile::tempdir().expect("tmpdir");
    let scratch = tmp.path().join("scratch");
    let mut plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmp.path().join("cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            enroot_temp_dir: Some(scratch.display().to_string()),
            ..SlurmConfig::default()
        },
        ordered_services: vec![],
    };
    let options = PrepareOptions {
        enroot_bin: "/bin/sh".into(),
        apptainer_bin: "/bin/sh".into(),
        ..test_prepare_options()
    };
    // A previous process on another login node can have the same PID.
    let legacy = super::options::enroot_scratch_prefix(&scratch);
    fs::create_dir_all(&legacy).expect("legacy scratch");
    fs::write(legacy.join("keep"), "previous build").expect("legacy file");
    exercise(&scratch, 2, || {
        PyxisBackend::initialize(&plan, &options).expect("Pyxis")
    });
    plan.runtime.backend = RuntimeBackend::Apptainer;
    exercise(&scratch, 1, || {
        SifBackend::initialize(&plan, &options).expect("Apptainer")
    });
    assert!(legacy.join("keep").is_file());

    plan.slurm.enroot_temp_dir = None;
    plan.runtime.backend = RuntimeBackend::Pyxis;
    let shared_data = plan.cache_dir.join("enroot/data/keep");
    fs::write(&shared_data, "persistent data").expect("shared data");
    exercise(&plan.cache_dir.join("enroot/tmp"), 1, || {
        PyxisBackend::initialize(&plan, &options).expect("default Pyxis")
    });
    assert!(shared_data.is_file());
}

#[cfg(unix)]
#[test]
fn pyxis_backend_removes_transient_scratch_dirs_on_drop_unless_keep_failed_prep() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake = write_fake_enroot(tmpdir.path(), &log);
    let local_scratch = tmpdir.path().join("pyxis-local-scratch");

    let mut plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            enroot_temp_dir: Some(local_scratch.display().to_string()),
            ..SlurmConfig::default()
        },
        ordered_services: vec![fake_service(tmpdir.path())],
    };
    let options = PrepareOptions {
        enroot_bin: fake.display().to_string(),
        keep_failed_prep: false,
        ..test_prepare_options()
    };

    prepare_runtime_plan(&plan, &options).expect("pyxis prepare");
    let remaining: Vec<_> = fs::read_dir(&local_scratch)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.file_name())
        .collect();
    assert!(
        remaining.is_empty(),
        "successful Pyxis prepare should remove private scratch/data dirs on Drop, left: {remaining:?}"
    );

    let failing = tmpdir.path().join("enroot-fail.sh");
    {
        use std::os::unix::fs::PermissionsExt;
        fs::write(&failing, "#!/bin/sh\nexit 42\n").expect("write failing script");
        fs::set_permissions(&failing, fs::Permissions::from_mode(0o755)).expect("chmod");
    }
    plan.ordered_services[0].runtime_image = tmpdir.path().join("cache/prepared/fail-app.sqsh");
    let keep_options = PrepareOptions {
        enroot_bin: failing.display().to_string(),
        keep_failed_prep: true,
        force_rebuild: true,
        ..test_prepare_options()
    };
    assert!(prepare_runtime_plan(&plan, &keep_options).is_err());
    let kept: Vec<_> = fs::read_dir(&local_scratch)
        .expect("scratch dir exists")
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        kept.iter()
            .any(|name| name.starts_with("hpc-compose-enroot-")),
        "keep_failed_prep should preserve private scratch dirs after failure, got: {kept:?}"
    );
}

#[test]
fn failed_force_rebuild_invalidates_stale_manifest_digest() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("enroot.log");
    let fake_ok = write_fake_enroot(tmpdir.path(), &log);

    let service = fake_service(tmpdir.path());
    let runtime_image = service.runtime_image.clone();
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let base_image = base_image_path_for_backend(
        &plan.cache_dir,
        &plan.ordered_services[0],
        plan.runtime.backend,
    );

    prepare_runtime_plan(
        &plan,
        &PrepareOptions {
            enroot_bin: fake_ok.display().to_string(),
            force_rebuild: false,
            ..test_prepare_options()
        },
    )
    .expect("initial prepare");
    assert!(
        crate::cache::load_manifest_if_exists(&base_image)
            .expect("load base manifest")
            .is_some(),
        "initial prepare must commit base manifest"
    );
    assert!(
        crate::cache::load_manifest_if_exists(&runtime_image)
            .expect("load runtime manifest")
            .is_some(),
        "initial prepare must commit prepared manifest"
    );

    // 1. Failing base import during force-rebuild invalidates the previous base manifest.
    let failing = tmpdir.path().join("enroot-always-fail.sh");
    fs::write(&failing, "#!/bin/sh\nexit 1\n").expect("write failing");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&failing, fs::Permissions::from_mode(0o755)).expect("chmod");
    }
    assert!(
        prepare_runtime_plan(
            &plan,
            &PrepareOptions {
                enroot_bin: failing.display().to_string(),
                force_rebuild: true,
                ..test_prepare_options()
            },
        )
        .is_err()
    );
    assert!(
        crate::cache::load_manifest_if_exists(&base_image)
            .expect("load base after failed rebuild")
            .is_none(),
        "failed force_rebuild on base must invalidate the previous committed base manifest"
    );

    // 2. Failing prepared step during force-rebuild invalidates the previous prepared manifest.
    let mut failing_prep_plan = plan.clone();
    failing_prep_plan.ordered_services[0]
        .prepare
        .as_mut()
        .expect("prepare")
        .commands = vec!["fail-me".into()];
    assert!(
        prepare_runtime_plan(
            &failing_prep_plan,
            &PrepareOptions {
                enroot_bin: fake_ok.display().to_string(),
                force_rebuild: true,
                ..test_prepare_options()
            },
        )
        .is_err()
    );
    assert!(
        crate::cache::load_manifest_if_exists(&runtime_image)
            .expect("load runtime after failed rebuild")
            .is_none(),
        "failed force_rebuild on prepared image must invalidate the previous committed manifest"
    );
    use crate::cache::observation::{ReuseExpectation, reuse_expectation, runtime_image_ready};
    let service = &plan.ordered_services[0];
    assert!(
        runtime_image.is_file(),
        "the previous file is still on disk"
    );
    assert!(!runtime_image_ready(service, plan.runtime.backend));
    assert_eq!(
        reuse_expectation(service, plan.runtime.backend),
        ReuseExpectation::CacheMiss
    );
    let recovered = prepare_runtime_plan(
        &plan,
        &PrepareOptions {
            enroot_bin: fake_ok.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect("regular prepare rebuilds an uncommitted file");
    assert_eq!(
        recovered.services[0].runtime_image.action,
        ArtifactAction::Built
    );
    assert!(runtime_image_ready(service, plan.runtime.backend));
    assert_eq!(
        reuse_expectation(service, plan.runtime.backend),
        ReuseExpectation::CacheHit
    );
    let base_sha = recovered.services[0]
        .base_image
        .as_ref()
        .and_then(|b| b.artifact_sha256.clone())
        .expect("base artifact digest");
    assert_eq!(
        recovered.services[0]
            .runtime_image
            .base_artifact_sha256
            .as_deref(),
        Some(base_sha.as_str()),
        "prepared artifact status must record base_artifact_sha256"
    );
    let recipe_sha = recovered.services[0]
        .runtime_image
        .prepare_recipe_sha256
        .clone()
        .expect("prepared artifact status must record prepare_recipe_sha256");
    assert_eq!(recipe_sha.len(), 64);

    let reused = prepare_runtime_plan(
        &plan,
        &PrepareOptions {
            enroot_bin: fake_ok.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect("second prepare reuses cached artifact");
    assert_eq!(
        reused.services[0].runtime_image.action,
        ArtifactAction::Reused
    );
    assert_eq!(
        reused.services[0]
            .runtime_image
            .base_artifact_sha256
            .as_deref(),
        Some(base_sha.as_str()),
        "cached reuse must preserve base_artifact_sha256"
    );
    assert_eq!(
        reused.services[0]
            .runtime_image
            .prepare_recipe_sha256
            .as_deref(),
        Some(recipe_sha.as_str()),
        "cached reuse must preserve prepare_recipe_sha256"
    );
}

#[test]
fn canonicalize_sif_remote_ref_rewrites_enroot_hash_separator() {
    assert_eq!(
        canonicalize_sif_remote_ref("docker://registry.scc.kit.edu#proj/app:1.0"),
        "docker://registry.scc.kit.edu/proj/app:1.0"
    );
    assert_eq!(
        canonicalize_sif_remote_ref("docker://nvcr.io#nvidia/pytorch@sha256:0123"),
        "docker://nvcr.io/nvidia/pytorch@sha256:0123"
    );
    assert_eq!(
        canonicalize_sif_remote_ref("docker://ghcr.io/org/app:v2"),
        "docker://ghcr.io/org/app:v2"
    );
}

#[test]
fn runtime_verify_enforces_local_sshsig_cache_hit_integrity_and_blessed_only() {
    use ssh_key::{LineEnding, PrivateKey, private::Ed25519Keypair};
    use std::os::unix::fs::PermissionsExt;

    let write_exec = |path: &Path, body: &str| {
        fs::write(path, body).expect("write script");
        let mut perms = fs::metadata(path).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(path, perms).expect("chmod");
    };

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let kp = Ed25519Keypair::from_seed(&[77u8; 32]);
    let priv_key = PrivateKey::new(kp.into(), "release@hpc.example").expect("priv key");
    let priv_path = tmpdir.path().join("id_ed25519");
    let pub_path = tmpdir.path().join("id_ed25519.pub");
    fs::write(
        &priv_path,
        priv_key.to_openssh(LineEnding::LF).expect("pem"),
    )
    .expect("write priv");
    fs::write(
        &pub_path,
        format!("{}\n", priv_key.public_key().to_openssh().expect("pub")),
    )
    .expect("write pub");

    // 1. Local .sqsh missing signature fails closed under blessed_base.
    let local_sqsh = tmpdir.path().join("blessed.sqsh");
    fs::write(&local_sqsh, b"valid-blessed-sqsh-image").expect("write sqsh");
    let mut plan = RuntimePlan {
        name: "verify-local".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Pyxis,
            gpu: crate::spec::RuntimeGpuPolicy::Auto,
            verify: Some(crate::spec::RuntimeVerifyConfig {
                policy: crate::trust::ContainerTrustPolicy::BlessedBase,
                method: crate::spec::RuntimeVerifyMethod::SshSig,
                key: Some(pub_path.display().to_string()),
                cert_identity: None,
                cert_oidc_issuer: None,
                require_digest: None,
                at_launch: false,
            }),
            isolation: None,
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "app".into(),
            runtime_image: local_sqsh.clone(),
            execution: ExecutionSpec::Shell("echo ok".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::LocalSqsh(local_sqsh.clone()),
        }],
    };
    let fake_enroot = tmpdir.path().join("fake-enroot");
    write_exec(
        &fake_enroot,
        r#"#!/bin/sh
if [ "$1" = "import" ]; then
  out=""
  while [ $# -gt 0 ]; do
    if [ "$1" = "-o" ]; then out="$2"; shift 2; continue; fi
    shift
  done
  printf 'fake-imported-sqsh' > "$out"
  exit 0
fi
if [ "$1" = "export" ]; then
  out=""
  while [ $# -gt 0 ]; do
    case "$1" in
      -o|--output) out="$2"; shift 2 ;;
      --output=*) out="${1#--output=}"; shift ;;
      *) shift ;;
    esac
  done
  printf 'fake-prepared-sqsh' > "$out"
  exit 0
fi
exit 0
"#,
    );
    let opts = PrepareOptions {
        enroot_bin: fake_enroot.display().to_string(),
        ..PrepareOptions::default()
    };

    let err = prepare_runtime_plan(&plan, &opts).expect_err("unsigned local sqsh must fail");
    assert!(
        err.to_string()
            .contains("missing detached container signature"),
        "{err:#}"
    );

    // 2. Sign local .sqsh -> verification passes and records receipt.
    let signed = crate::signing::sign_file(
        crate::trust::SignatureNamespace::ContainerV1,
        &local_sqsh,
        &crate::signing::SigningKeySource::KeyPath(priv_path.clone()),
        "ssh-keygen",
    )
    .expect("sign local sqsh");
    crate::signing::write_signature_file(
        &crate::signing::container_signature_path(&local_sqsh),
        &signed.pem,
    )
    .expect("write sidecar");
    let summary = prepare_runtime_plan(&plan, &opts).expect("signed local sqsh must pass");
    let receipt = summary.services[0]
        .runtime_image
        .verification
        .as_ref()
        .expect("verification receipt recorded");
    assert_eq!(
        receipt.backend,
        crate::trust::VerificationBackendKind::SshSig
    );
    assert_eq!(receipt.principal, "release@hpc.example");

    // 3. Warn policy continues even if local image is tampered.
    fs::write(&local_sqsh, b"tampered-sqsh").expect("tamper sqsh");
    let err = prepare_runtime_plan(&plan, &opts).expect_err("tampered local sqsh must fail");
    assert!(err.to_string().contains("verification failed"), "{err:#}");
    plan.runtime.verify.as_mut().unwrap().policy = crate::trust::ContainerTrustPolicy::Warn;
    let warned = prepare_runtime_plan(&plan, &opts).expect("warn policy should continue");
    assert!(warned.services[0].runtime_image.verification.is_none());

    // 4. Remote OCI with Enroot `#` separator + `@sha256:` + fake cosign + cache-hit tamper detection.
    let fake_cosign = tmpdir.path().join("fake-cosign");
    let cosign_log = tmpdir.path().join("cosign.log");
    write_exec(
        &fake_cosign,
        &format!(
            "#!/bin/sh\necho \"$@\" >> '{}'\nexit 0\n",
            cosign_log.display()
        ),
    );
    let digest = "a".repeat(64);
    let pinned_ref = format!("docker://nvcr.io#nvidia/pytorch:24.09@sha256:{digest}");
    let unpinned_ref = "docker://nvcr.io#nvidia/pytorch:24.09".to_string();
    let cosign_opts = PrepareOptions {
        enroot_bin: fake_enroot.display().to_string(),
        cosign_bin: fake_cosign.display().to_string(),
        ..PrepareOptions::default()
    };
    let mut remote_plan = RuntimePlan {
        name: "verify-oci".into(),
        cache_dir: tmpdir.path().join("cache-oci"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Pyxis,
            gpu: crate::spec::RuntimeGpuPolicy::Auto,
            verify: Some(crate::spec::RuntimeVerifyConfig {
                policy: crate::trust::ContainerTrustPolicy::BlessedBase,
                method: crate::spec::RuntimeVerifyMethod::Cosign,
                key: Some(pub_path.display().to_string()),
                cert_identity: None,
                cert_oidc_issuer: None,
                require_digest: Some(true),
                at_launch: false,
            }),
            isolation: None,
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "trainer".into(),
            runtime_image: tmpdir.path().join("cache-oci/base/placeholder.sqsh"),
            execution: ExecutionSpec::Shell("echo ok".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::Remote(unpinned_ref),
        }],
    };
    let unpinned_err =
        prepare_runtime_plan(&remote_plan, &cosign_opts).expect_err("unpinned ref must fail");
    assert!(
        unpinned_err.to_string().contains("@sha256:"),
        "{unpinned_err:#}"
    );

    remote_plan.ordered_services[0].source = ImageSource::Remote(pinned_ref);
    let base_path = base_image_path_for_backend(
        &remote_plan.cache_dir,
        &remote_plan.ordered_services[0],
        RuntimeBackend::Pyxis,
    );
    remote_plan.ordered_services[0].runtime_image = base_path.clone();
    let first = prepare_runtime_plan(&remote_plan, &cosign_opts).expect("cosign verify + import");
    assert_eq!(
        first.services[0].runtime_image.action,
        ArtifactAction::Built
    );
    let cosign_invoked = fs::read_to_string(&cosign_log).expect("cosign log");
    assert!(
        cosign_invoked.contains(&format!("nvcr.io/nvidia/pytorch:24.09@sha256:{digest}")),
        "Enroot `#` must be canonicalized to `/` for cosign: {cosign_invoked}"
    );
    assert!(first.services[0].runtime_image.verification.is_some());

    // Tamper the cached .sqsh on shared storage -> cache-hit integrity re-hash under lock fails closed!
    fs::write(&base_path, b"corrupted-cached-sqsh").expect("tamper cached sqsh");
    let tamper_err =
        prepare_runtime_plan(&remote_plan, &cosign_opts).expect_err("tampered cache hit must fail");
    assert!(
        tamper_err
            .to_string()
            .contains("failed integrity check under lock"),
        "{tamper_err:#}"
    );

    // 5. BlessedOnly rejects unsigned prepared image, then accepts once signed.
    fs::write(&base_path, b"fake-imported-sqsh").expect("restore base sqsh");
    let prep = PreparedImageSpec {
        commands: vec!["echo prep".into()],
        mounts: Vec::new(),
        env: Vec::new(),
        root: false,
        force_rebuild: false,
    };
    remote_plan.ordered_services[0].prepare = Some(prep.clone());
    let prepared_path = remote_plan.cache_dir.join("prepared/trainer-prepared.sqsh");
    remote_plan.ordered_services[0].runtime_image = prepared_path.clone();
    remote_plan.runtime.verify.as_mut().unwrap().policy =
        crate::trust::ContainerTrustPolicy::BlessedOnly;
    let err = prepare_runtime_plan(&remote_plan, &cosign_opts)
        .expect_err("blessed_only must reject unsigned prepared image");
    assert!(
        err.to_string().contains("blessed_only") && err.to_string().contains("cache sign"),
        "{err:#}"
    );

    // Sign the prepared image and re-run -> succeeds!
    let prep_signed = crate::signing::sign_file(
        crate::trust::SignatureNamespace::ContainerV1,
        &prepared_path,
        &crate::signing::SigningKeySource::KeyPath(priv_path),
        "ssh-keygen",
    )
    .expect("sign prepared sqsh");
    crate::signing::write_signature_file(
        &crate::signing::container_signature_path(&prepared_path),
        &prep_signed.pem,
    )
    .expect("write prepared sidecar");
    let ok = prepare_runtime_plan(&remote_plan, &cosign_opts)
        .expect("signed prepared image passes blessed_only");
    assert!(ok.services[0].runtime_image.verification.is_some());
}

#[test]
fn runtime_verify_apptainer_sif_invokes_offline_verify() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let sif = tmpdir.path().join("app.sif");
    fs::write(&sif, b"fake-sif-image").expect("write sif");
    let fake_apptainer = tmpdir.path().join("fake-apptainer");
    let log = tmpdir.path().join("apptainer.log");
    fs::write(
        &fake_apptainer,
        format!("#!/bin/sh\necho \"$@\" >> '{}'\nexit 0\n", log.display()),
    )
    .expect("write fake apptainer");
    let mut perms = fs::metadata(&fake_apptainer).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&fake_apptainer, perms).expect("chmod");
    let plan = RuntimePlan {
        name: "verify-sif".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Apptainer,
            gpu: crate::spec::RuntimeGpuPolicy::Auto,
            verify: Some(crate::spec::RuntimeVerifyConfig {
                policy: crate::trust::ContainerTrustPolicy::BlessedBase,
                method: crate::spec::RuntimeVerifyMethod::Apptainer,
                key: None,
                cert_identity: None,
                cert_oidc_issuer: None,
                require_digest: None,
                at_launch: false,
            }),
            isolation: None,
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "app".into(),
            runtime_image: sif.clone(),
            execution: ExecutionSpec::Shell("echo ok".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::LocalSif(sif.clone()),
        }],
    };
    let opts = PrepareOptions {
        apptainer_bin: fake_apptainer.display().to_string(),
        ..PrepareOptions::default()
    };
    let summary = prepare_runtime_plan(&plan, &opts).expect("apptainer verify should succeed");
    assert_eq!(
        summary.services[0]
            .runtime_image
            .verification
            .as_ref()
            .expect("receipt")
            .backend,
        crate::trust::VerificationBackendKind::ApptainerSif
    );
    let logged = fs::read_to_string(&log).expect("log");
    assert!(logged.contains("verify --local"), "{logged}");
}

#[test]
fn prepare_backend_covers_pyxis_sif_errors_fakeroot_mounts_and_temp_cleanup() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // 1. Pyxis backend rejects LocalSif image source
    let sif_path = tmpdir.path().join("legacy.sif");
    fs::write(&sif_path, b"sif").expect("sif");
    let mut pyxis_sif_svc = fake_service(tmpdir.path());
    pyxis_sif_svc.prepare = None;
    pyxis_sif_svc.runtime_image = sif_path.clone();
    pyxis_sif_svc.source = ImageSource::LocalSif(sif_path.clone());
    let fake_enroot = write_fake_enroot(tmpdir.path(), &tmpdir.path().join("noop.log"));
    let pyxis_sif_plan = RuntimePlan {
        name: "pyxis-sif".into(),
        cache_dir: tmpdir.path().join("cache-pyxis-sif"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![pyxis_sif_svc],
    };
    let err = prepare_runtime_plan(
        &pyxis_sif_plan,
        &PrepareOptions {
            enroot_bin: fake_enroot.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect_err("pyxis must reject LocalSif");
    assert!(
        err.to_string()
            .contains("requires Enroot-compatible images"),
        "{err:#}"
    );

    // 2. SifBackend::initialize rejects non-SIF backend and unwritable cache dir
    let err = super::backend::SifBackend::initialize(&pyxis_sif_plan, &test_prepare_options())
        .err()
        .expect("SifBackend must reject Pyxis plan");
    assert!(err.to_string().contains("is not a SIF runtime"), "{err:#}");

    let blocked_sif_cache = tmpdir.path().join("blocked-sif-cache");
    fs::create_dir_all(&blocked_sif_cache).expect("blocked sif cache dir");
    fs::write(blocked_sif_cache.join("apptainer-cache"), b"not-a-dir")
        .expect("block apptainer dir");
    let bad_sif_cache_plan = RuntimePlan {
        name: "bad-sif-cache".into(),
        cache_dir: blocked_sif_cache,
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Apptainer,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: Vec::new(),
    };
    let err = super::backend::SifBackend::initialize(
        &bad_sif_cache_plan,
        &PrepareOptions {
            apptainer_bin: fake_enroot.display().to_string(),
            ..test_prepare_options()
        },
    )
    .err()
    .expect("file cache_dir must fail Apptainer dir creation");
    assert!(
        err.to_string()
            .contains("failed to create Apptainer cache directory"),
        "{err:#}"
    );

    // 3. SifBackend with prepare.root = true passes --fakeroot
    let fakeroot_dir = tmpdir.path().join("sif-fakeroot");
    fs::create_dir_all(&fakeroot_dir).expect("fakeroot dir");
    let fakeroot_log = fakeroot_dir.join("apptainer.log");
    let fakeroot_fake = write_fake_sif_runtime(&fakeroot_dir, &fakeroot_log);
    let mut fakeroot_plan = fake_sif_prepared_plan(&fakeroot_dir, false);
    fakeroot_plan.ordered_services[0]
        .prepare
        .as_mut()
        .expect("prepare")
        .root = true;
    prepare_runtime_plan(
        &fakeroot_plan,
        &PrepareOptions {
            apptainer_bin: fakeroot_fake.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect("sif prepare with root=true should succeed");
    let log_text = fs::read_to_string(&fakeroot_log).expect("read apptainer log");
    assert!(log_text.contains("--fakeroot"), "{log_text}");

    // 4. SifBackend build failure marks backend failed
    let fail_sif_dir = tmpdir.path().join("sif-fail");
    fs::create_dir_all(&fail_sif_dir).expect("fail sif dir");
    let fail_apptainer = fail_sif_dir.join("apptainer-fail");
    crate::platform::write_test_script(
        &fail_apptainer,
        "#!/bin/sh\necho 'build exploded' >&2\nexit 1\n",
    );
    let fail_sif_plan = fake_sif_prepared_plan(&fail_sif_dir, false);
    let err = prepare_runtime_plan(
        &fail_sif_plan,
        &PrepareOptions {
            apptainer_bin: fail_apptainer.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect_err("failing apptainer should fail prepare");
    assert!(format!("{err:#}").contains("build exploded"), "{err:#}");

    // 5. Pyxis stale file handle import error + Drop cleanup of leftover dir and file
    let stale_dir = tmpdir.path().join("pyxis-stale");
    fs::create_dir_all(&stale_dir).expect("stale dir");
    let stale_enroot = stale_dir.join("enroot-stale");
    crate::platform::write_test_script(
        &stale_enroot,
        "#!/bin/sh\nmkdir -p \"$ENROOT_TEMP_PATH/leftover-dir\"\ntouch \"$ENROOT_TEMP_PATH/leftover-file\"\necho 'Read failed because Stale file handle' >&2\nexit 1\n",
    );
    let stale_plan = RuntimePlan {
        name: "stale".into(),
        cache_dir: stale_dir.join("cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![fake_service(&stale_dir)],
    };
    let err = prepare_runtime_plan(
        &stale_plan,
        &PrepareOptions {
            enroot_bin: stale_enroot.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect_err("stale file handle import must fail");
    let err_chain = format!("{err:#}");
    assert!(
        err_chain.contains("stale file handle") || err_chain.contains("enroot_temp_dir"),
        "{err_chain}"
    );

    // 6. Pyxis prepare failure with mounts enriches error with bind-mount guidance
    let mount_fail_dir = tmpdir.path().join("pyxis-mount-fail");
    fs::create_dir_all(&mount_fail_dir).expect("mount fail dir");
    let mount_fail_enroot = mount_fail_dir.join("enroot-mount-fail");
    crate::platform::write_test_script(
        &mount_fail_enroot,
        r#"#!/bin/sh
sub="$1"; shift
case "$sub" in
  import)
    out=""
    while [ $# -gt 0 ]; do
      if [ "$1" = "-o" ]; then out="$2"; shift 2; else shift; fi
    done
    mkdir -p "$(dirname "$out")"
    echo "base" > "$out"
    ;;
  create) exit 0 ;;
  start) echo "mount broke" >&2; exit 1 ;;
  remove) exit 0 ;;
esac
"#,
    );
    let mut mount_svc = fake_service(&mount_fail_dir);
    mount_svc.prepare.as_mut().expect("prepare").mounts = vec!["/host/src:/mnt/src".into()];
    let mount_fail_plan = RuntimePlan {
        name: "mount-fail".into(),
        cache_dir: mount_fail_dir.join("cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![mount_svc],
    };
    let err = prepare_runtime_plan(
        &mount_fail_plan,
        &PrepareOptions {
            enroot_bin: mount_fail_enroot.display().to_string(),
            ..test_prepare_options()
        },
    )
    .expect_err("start failure with mounts must fail");
    assert!(
        format!("{err:#}").contains("failed with bind mounts active"),
        "{err:#}"
    );

    // 7. canonicalize_sif_remote_ref without scheme separator
    assert_eq!(
        super::backend::canonicalize_sif_remote_ref("ubuntu:24.04"),
        "ubuntu:24.04"
    );

    // 8. options.rs fallback when enroot_temp_dir has an undefined env var
    let mut opts = test_prepare_options();
    opts.enroot_temp_dir = Some("${HPC_COMPOSE_DEFINITELY_UNSET_PREPARE_VAR_999}/tmp".into());
    let resolved = super::options::resolved_enroot_temp_dir(&stale_plan, &opts);
    assert!(
        resolved
            .display()
            .to_string()
            .contains("HPC_COMPOSE_DEFINITELY_UNSET_PREPARE_VAR_999"),
        "{}",
        resolved.display()
    );
}

#[test]
fn prepare_stream_covers_utf8_chunk_boundaries_read_error_tail_truncation_and_timeout() {
    use super::stream::{StreamCtx, for_each_line_lossy, run_streamed_command_with_verbose};

    // 1. Chunk-boundary UTF-8 handling: 2-byte, 4-byte, invalid lead (0xFF), 4 continuation bytes
    let chunk_size = 16 * 1024;
    for suffix in [
        &[0xC3, 0xA9][..],             // 2-byte 'é' split across 16 KiB boundary
        &[0xF0, 0x9F, 0x9A, 0x80][..], // 4-byte '🚀' split after 2 bytes
        &[0xFF, b'x'][..],             // invalid lead byte 0xFF at boundary
        &[0x80, 0x80, 0x80, 0x80][..], // 4 continuation bytes at boundary
    ] {
        let pad_len = chunk_size - 1;
        let mut payload = vec![b'a'; pad_len];
        if suffix.len() == 4 && suffix[0] == 0xF0 {
            // Split 4-byte sequence after 2 bytes so continuation_count >= 1
            payload.truncate(chunk_size - 2);
        } else if suffix[0] == 0x80 {
            payload.truncate(chunk_size - 4);
        }
        payload.extend_from_slice(suffix);
        payload.push(b'\n');

        let mut lines = Vec::new();
        for_each_line_lossy(Cursor::new(payload), |line| lines.push(line));
        assert!(!lines.is_empty());
        let joined = lines.concat();
        if suffix == [0xC3, 0xA9] {
            assert!(joined.ends_with('é'), "2-byte utf8 must not corrupt");
        } else if suffix == [0xF0, 0x9F, 0x9A, 0x80] {
            assert!(joined.ends_with('🚀'), "4-byte utf8 must not corrupt");
        }
    }

    // 2. Reader error stops cleanly
    struct FailingReader;
    impl std::io::Read for FailingReader {
        fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("simulated pipe break"))
        }
    }
    let mut lines = Vec::new();
    for_each_line_lossy(FailingReader, |line| lines.push(line));
    assert!(lines.is_empty());

    // 3. Nonexistent binary fails to spawn in verbose mode
    let reporter = super::options::NoopPrepareReporter;
    let stream = StreamCtx::quiet(&reporter, "svc");
    let err = run_streamed_command_with_verbose(
        Command::new("/nonexistent/hpc-compose-missing-prepare-bin"),
        "/nonexistent/hpc-compose-missing-prepare-bin",
        "spawn test",
        &stream,
        true,
    )
    .expect_err("nonexistent binary must fail to spawn");
    assert!(err.to_string().contains("failed to execute"), "{err:#}");

    // 4. Single stderr line exceeding 64 KiB hits StderrTailBuffer oversized-line branch
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let big_stderr = tmpdir.path().join("big-stderr.sh");
    crate::platform::write_test_script(
        &big_stderr,
        "#!/bin/sh\npython3 -c 'import sys; sys.stderr.write(\"X\" * 70000 + \"\\n\")'\nexit 1\n",
    );
    let err = run_streamed_command_with_verbose(
        Command::new(&big_stderr),
        big_stderr.to_str().expect("utf8 path"),
        "oversized stderr test",
        &stream,
        false,
    )
    .expect_err("big stderr script should exit 1");
    assert!(format!("{err:#}").contains("XXXX"), "{err:#}");

    // 5. Slow stdout child hits recv_timeout(50ms) timeout branch and joins stdout handle
    let slow_stdout = tmpdir.path().join("slow-stdout.sh");
    crate::platform::write_test_script(
        &slow_stdout,
        "#!/bin/sh\nsleep 0.12\necho 'delayed stdout line'\n",
    );
    run_streamed_command_with_verbose(
        Command::new(&slow_stdout),
        slow_stdout.to_str().expect("utf8 path"),
        "slow stdout test",
        &stream,
        false,
    )
    .expect("slow stdout script should succeed");
}

#[test]
fn prepare_transaction_covers_digest_cache_guards_staging_failures_and_trust_mismatch() {
    use super::transaction::{
        BaseArtifactTransaction, create_private_scratch_dir, run_base_artifact_transaction,
    };
    use crate::cache::write_artifact_digest_cache;

    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // 1. write_artifact_digest_cache early returns: invalid sha, missing file, directory target
    let target_file = tmpdir.path().join("valid.sqsh");
    fs::write(&target_file, b"bytes").expect("target");
    write_artifact_digest_cache(&target_file, "short");
    write_artifact_digest_cache(&tmpdir.path().join("missing.sqsh"), &"a".repeat(64));
    write_artifact_digest_cache(tmpdir.path(), &"a".repeat(64));

    // 2. create_private_scratch_dir fails when parent directory is read-only
    let ro_dir = tmpdir.path().join("ro-parent");
    fs::create_dir_all(&ro_dir).expect("ro_dir");
    fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o555)).expect("chmod 555");
    let ro_res = create_private_scratch_dir(&ro_dir.join("scratch"));
    fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o755)).expect("restore 755");
    if unsafe { libc::geteuid() } != 0 {
        let err = ro_res.expect_err("read-only parent must fail create_private_scratch_dir");
        assert!(
            err.to_string()
                .contains("failed to create private preparation directory"),
            "{err:#}"
        );
    }

    let reporter = super::options::NoopPrepareReporter;
    let svc = fake_service(tmpdir.path());

    // 3. Build closure succeeds without writing staging file
    let missing_stage_target = tmpdir.path().join("cache1/img.sqsh");
    let mut refreshed = std::collections::HashSet::new();
    let err = run_base_artifact_transaction(
        &BaseArtifactTransaction {
            target: &missing_stage_target,
            service: &svc,
            cache_key: "k1",
            force_rebuild: false,
            verify_cache_integrity: false,
            expected_trust_root_sha256: None,
            reporter: &reporter,
        },
        &mut refreshed,
        |_staging| Ok(()),
    )
    .err()
    .expect("build without output must fail");
    assert!(
        err.to_string().contains("did not produce staging artifact"),
        "{err:#}"
    );

    // 4. Build closure creates a directory at staging path -> rejected as not a regular file
    let dir_stage_target = tmpdir.path().join("cache2/img.sqsh");
    let err = run_base_artifact_transaction(
        &BaseArtifactTransaction {
            target: &dir_stage_target,
            service: &svc,
            cache_key: "k2",
            force_rebuild: false,
            verify_cache_integrity: false,
            expected_trust_root_sha256: None,
            reporter: &reporter,
        },
        &mut refreshed,
        |staging| {
            fs::create_dir_all(staging)?;
            Ok(())
        },
    )
    .err()
    .expect("directory at staging path must fail");
    assert!(err.to_string().contains("is not a regular file"), "{err:#}");

    // 5. Atomic rename failure when target is a non-empty directory
    let rename_fail_target = tmpdir.path().join("cache3/img.sqsh");
    fs::create_dir_all(rename_fail_target.join("nested")).expect("non-empty dir");
    let err = run_base_artifact_transaction(
        &BaseArtifactTransaction {
            target: &rename_fail_target,
            service: &svc,
            cache_key: "k3",
            force_rebuild: true,
            verify_cache_integrity: false,
            expected_trust_root_sha256: None,
            reporter: &reporter,
        },
        &mut refreshed,
        |staging| {
            fs::write(staging, b"payload")?;
            Ok(())
        },
    )
    .err()
    .expect("rename over non-empty dir must fail");
    assert!(
        err.to_string()
            .contains("failed to atomically publish image artifact"),
        "{err:#}"
    );

    // 6. Verification receipt mismatch and trust root mismatch under verify_cache_integrity
    let verified_target = tmpdir.path().join("cache4/img.sqsh");
    run_base_artifact_transaction(
        &BaseArtifactTransaction {
            target: &verified_target,
            service: &svc,
            cache_key: "k4",
            force_rebuild: false,
            verify_cache_integrity: false,
            expected_trust_root_sha256: None,
            reporter: &reporter,
        },
        &mut refreshed,
        |staging| {
            fs::write(staging, b"good-image-bytes")?;
            Ok(())
        },
    )
    .expect("seed base artifact");
    let actual_sha = crate::cache::sha256_artifact_file(&verified_target).expect("sha");

    // Record a receipt whose verified_artifact_sha256 disagrees with disk
    let mut bad_receipt = crate::trust::ContainerVerificationReceipt {
        backend: crate::trust::VerificationBackendKind::CosignOffline,
        verified_artifact_sha256: "0".repeat(64),
        verified_artifact_size_bytes: 16,
        verified_at_unix: 1,
        principal: "ci@example.org".into(),
        key_fingerprint: "SHA256:test".into(),
        namespace: "hpc-compose:container:v1".into(),
        trust_root_sha256: Some("1".repeat(64)),
        offline: true,
    };
    crate::cache::record_manifest_verification(&verified_target, bad_receipt.clone())
        .expect("record bad receipt");
    let err = run_base_artifact_transaction(
        &BaseArtifactTransaction {
            target: &verified_target,
            service: &svc,
            cache_key: "k4",
            force_rebuild: false,
            verify_cache_integrity: true,
            expected_trust_root_sha256: Some(&"1".repeat(64)),
            reporter: &reporter,
        },
        &mut refreshed,
        |_| panic!("must not rebuild on reuse"),
    )
    .err()
    .expect("mismatched receipt sha256 must fail");
    assert!(
        err.to_string()
            .contains("does not match its recorded verification receipt"),
        "{err:#}"
    );

    // Fix receipt sha256, then mismatch expected_trust_root_sha256
    bad_receipt.verified_artifact_sha256 = actual_sha;
    crate::cache::record_manifest_verification(&verified_target, bad_receipt)
        .expect("record matching sha receipt");
    let err = run_base_artifact_transaction(
        &BaseArtifactTransaction {
            target: &verified_target,
            service: &svc,
            cache_key: "k4",
            force_rebuild: false,
            verify_cache_integrity: true,
            expected_trust_root_sha256: Some(&"2".repeat(64)),
            reporter: &reporter,
        },
        &mut refreshed,
        |_| panic!("must not rebuild on reuse"),
    )
    .err()
    .expect("mismatched trust root must fail");
    assert!(
        err.to_string()
            .contains("verified against a different trust root"),
        "{err:#}"
    );
}
