use std::collections::BTreeMap;
use std::fs;

use super::write_spec;
use crate::spec::*;

#[test]
fn software_env_accepts_shorthand_object_and_effective_config_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let env_file = tmpdir.path().join(".env");
    fs::write(
        &env_file,
        "CUDA_MODULE=cuda/12.4\nSPACK_VIEW=/shared/spack/views/ml\n",
    )
    .expect("env");
    let path = write_spec(
        tmpdir.path(),
        r#"
modules:
  - ${CUDA_MODULE}
  - openmpi/5
spack: ${SPACK_VIEW}
slurm:
  env:
    HDF5_USE_FILE_LOCKING: "FALSE"
services:
  app:
    image: python:3.11-slim
    modules:
      purge: false
      load:
        - netcdf/4.9
    slurm:
      env:
        HDF5_USE_FILE_LOCKING: "TRUE"
        OMP_NUM_THREADS: "8"
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load spec");
    assert_eq!(
        spec.software_env().modules.load,
        vec!["cuda/12.4", "openmpi/5"]
    );
    assert_eq!(
        spec.software_env()
            .spack
            .as_ref()
            .map(|spack| spack.view.as_str()),
        Some("/shared/spack/views/ml")
    );
    assert_eq!(spec.slurm.software_env, spec.software_env());
    let service = spec.services.get("app").expect("app service");
    assert_eq!(service.software_env().modules.load, vec!["netcdf/4.9"]);
    assert_eq!(service.slurm.software_env, service.software_env());

    let effective = spec
        .effective_config(&tmpdir.path().join("cache"), &BTreeMap::new())
        .expect("effective config");
    assert_eq!(
        effective
            .slurm
            .env
            .get("HDF5_USE_FILE_LOCKING")
            .map(String::as_str),
        Some("FALSE")
    );
    assert_eq!(
        effective
            .services
            .get("app")
            .and_then(|service| service.slurm.env.get("OMP_NUM_THREADS"))
            .map(String::as_str),
        Some("8")
    );
}

#[test]
fn script_modules_and_command_normalization_work() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
modules:
  - cuda/${CUDA_VERSION}
services:
  single:
    image: redis:7
    command: echo ${TOKEN}
  list:
    image: redis:7
    command:
      - echo
      - ${TOKEN}
  scripted:
    image: redis:7
    script: |
      echo ${TOKEN}
      python train.py
    modules:
      - netcdf/${NETCDF_VERSION}
"#,
    );
    let vars = BTreeMap::from([
        ("CUDA_VERSION".to_string(), "12.4".to_string()),
        ("NETCDF_VERSION".to_string(), "4.9".to_string()),
        ("TOKEN".to_string(), "expanded".to_string()),
    ]);
    let spec = ComposeSpec::load_with_interpolation_vars(&path, &vars).expect("load spec");
    assert!(spec.services.contains_key("single"));
    assert_eq!(spec.software_env().modules.load, vec!["cuda/12.4"]);
    assert_eq!(
        spec.services
            .get("single")
            .and_then(|service| service.command.as_ref())
            .and_then(CommandSpec::as_string),
        Some("echo ${TOKEN}")
    );
    assert_eq!(
        spec.services
            .get("list")
            .and_then(|service| service.command.as_ref())
            .and_then(CommandSpec::as_vec),
        Some(&["echo".to_string(), "expanded".to_string()][..])
    );
    let scripted = spec.services.get("scripted").expect("scripted");
    assert_eq!(
        scripted.command.as_ref().and_then(CommandSpec::as_vec),
        Some(
            &[
                "/bin/sh".to_string(),
                "-lc".to_string(),
                "echo ${TOKEN}\npython train.py\n".to_string()
            ][..]
        )
    );
    assert_eq!(scripted.software_env().modules.load, vec!["netcdf/4.9"]);
}

#[test]
fn root_extends_merges_before_validation_and_normalization() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
name: base
slurm:
  mem: 8G
services:
  app:
    image: redis:7
    environment:
      BASE: yes
    volumes:
      - /shared/base:/data
      - /shared/keep:/keep:ro
"#,
    )
    .expect("base");
    let child = write_spec(
        tmpdir.path(),
        r#"
extends: base.yaml
name: child
slurm:
  cpus_per_task: 4
services:
  app:
    command: echo child
    environment:
      CHILD: yes
    volumes:
      - /shared/child:/data
      - /tmp/logs:/logs
"#,
    );

    let spec = ComposeSpec::load(&child).expect("load extended spec");
    assert_eq!(spec.name.as_deref(), Some("child"));
    assert_eq!(spec.slurm.mem.as_deref(), Some("8G"));
    assert_eq!(spec.slurm.cpus_per_task, Some(4));
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("redis:7"));
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo child")
    );
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![
            ("BASE".to_string(), "yes".to_string()),
            ("CHILD".to_string(), "yes".to_string())
        ]
    );
    assert_eq!(
        app.volumes,
        vec![
            "/shared/child:/data".to_string(),
            "/shared/keep:/keep:ro".to_string(),
            "/tmp/logs:/logs".to_string()
        ]
    );

    let child_override = write_spec(
        tmpdir.path(),
        r#"
extends: base.yaml
services:
  app:
    command: echo override-child
"#,
    );
    let spec = ComposeSpec::load(&child_override).expect("load child override");
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("redis:7"));
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo override-child")
    );
}

#[test]
fn service_extends_supports_same_file_and_external_file_shorthand() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("service-base.yaml"),
        r#"
services:
  worker:
    image: redis:7
    command: echo external
    slurm:
      cpus_per_task: 2
"#,
    )
    .expect("external base");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  base:
    image: alpine:3
    environment:
      SHARED: "1"
  app:
    extends: base
    command: echo app
  worker:
    extends: service-base.yaml
    command: echo child
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load extended services");
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("alpine:3"));
    assert_eq!(
        app.environment.to_pairs().expect("env"),
        vec![("SHARED".to_string(), "1".to_string())]
    );
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo app")
    );
    let worker = spec.services.get("worker").expect("worker");
    assert_eq!(worker.image.as_deref(), Some("redis:7"));
    assert_eq!(
        worker.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo child")
    );
    assert_eq!(worker.slurm.cpus_per_task, Some(2));
}

#[test]
fn service_extends_mapping_can_select_external_service() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
services:
  template:
    image: redis:7
    command: echo template
"#,
    )
    .expect("base");
    let path = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    extends:
      file: base.yaml
      service: template
    command: echo app
"#,
    );

    let spec = ComposeSpec::load(&path).expect("load mapping extends");
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("redis:7"));
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo app")
    );
}

#[test]
fn recursive_extends_and_cycle_errors_are_reported() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
services:
  app:
    image: redis:7
"#,
    )
    .expect("base");
    fs::write(
        tmpdir.path().join("mid.yaml"),
        r#"
extends: base.yaml
services:
  app:
    command: echo mid
"#,
    )
    .expect("mid");
    let child = write_spec(
        tmpdir.path(),
        r#"
extends: mid.yaml
services:
  app:
    environment:
      CHILD: yes
"#,
    );
    let spec = ComposeSpec::load(&child).expect("recursive extends");
    let app = spec.services.get("app").expect("app");
    assert_eq!(app.image.as_deref(), Some("redis:7"));
    assert_eq!(
        app.command.as_ref().and_then(CommandSpec::as_string),
        Some("echo mid")
    );

    fs::write(
        tmpdir.path().join("cycle-a.yaml"),
        "extends: cycle-b.yaml\nservices:\n  app:\n    image: redis:7\n",
    )
    .expect("cycle a");
    fs::write(
        tmpdir.path().join("cycle-b.yaml"),
        "extends: cycle-a.yaml\nservices:\n  app:\n    image: redis:7\n",
    )
    .expect("cycle b");
    let err = ComposeSpec::load(&tmpdir.path().join("cycle-a.yaml")).expect_err("cycle");
    assert!(format!("{err:#}").contains("extends cycle"));

    let service_cycle = write_spec(
        tmpdir.path(),
        r#"
services:
  a:
    extends: b
  b:
    extends: a
"#,
    );
    let err = ComposeSpec::load(&service_cycle).expect_err("service cycle");
    assert!(err.to_string().contains("service extends cycle"));
}

#[test]
fn extends_reports_missing_files_and_services() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing_file = write_spec(
        tmpdir.path(),
        r#"
extends: missing.yaml
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&missing_file).expect_err("missing file");
    assert!(format!("{err:#}").contains("failed to load"));

    fs::write(
        tmpdir.path().join("base.yaml"),
        r#"
services:
  other:
    image: redis:7
"#,
    )
    .expect("base");
    let missing_service = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    extends:
      file: base.yaml
      service: template
"#,
    );
    let err = ComposeSpec::load(&missing_service).expect_err("missing service");
    assert!(err.to_string().contains("was not found"));
}

#[test]
fn new_foundation_alias_conflicts_are_rejected() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let both_services = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
steps:
  other:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&both_services).expect_err("steps rejected in v2");
    assert!(err.to_string().contains("unsupported key 'steps'"));

    let script_command = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    command: echo hi
    script: echo hi
"#,
    );
    let err = ComposeSpec::load(&script_command).expect_err("script command conflict");
    assert!(err.to_string().contains("both script and command"));

    let script_entrypoint = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    entrypoint: /bin/sh
    script: echo hi
"#,
    );
    let err = ComposeSpec::load(&script_entrypoint).expect_err("script entrypoint conflict");
    assert!(err.to_string().contains("both script and entrypoint"));

    let empty_script = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    script: "   "
"#,
    );
    let err = ComposeSpec::load(&empty_script).expect_err("empty script");
    assert!(err.to_string().contains("script must not be empty"));
    let err = validate_service_script("bad\0script", "service 'app' script").expect_err("nul");
    assert!(err.to_string().contains("null bytes"));

    let root_modules_conflict = write_spec(
        tmpdir.path(),
        r#"
modules:
  - cuda/12
x-env:
  modules:
    - openmpi/5
services:
  app:
    image: redis:7
"#,
    );
    let err = ComposeSpec::load(&root_modules_conflict).expect_err("root x-env rejected");
    assert!(err.to_string().contains("unsupported key 'x-env'"));

    let service_modules_conflict = write_spec(
        tmpdir.path(),
        r#"
services:
  app:
    image: redis:7
    modules:
      - cuda/12
    x-env:
      modules:
        - openmpi/5
"#,
    );
    let err = ComposeSpec::load(&service_modules_conflict).expect_err("service x-env rejected");
    assert!(err.to_string().contains("unsupported key 'x-env'"));
}

#[test]
fn depends_on_map_rejects_unsupported_condition() {
    let deps = DependsOnSpec::Map(BTreeMap::from([(
        "redis".into(),
        DependsOnConditionSpec {
            condition: Some("service_ready".into()),
        },
    )]));
    let err = deps.entries().expect_err("should fail");
    assert!(err.to_string().contains("service_completed_successfully"));
}

#[test]
fn depends_on_map_accepts_started_healthy_and_completed_successfully() {
    let deps = DependsOnSpec::Map(BTreeMap::from([
        (
            "redis".into(),
            DependsOnConditionSpec {
                condition: Some("service_started".into()),
            },
        ),
        (
            "db".into(),
            DependsOnConditionSpec {
                condition: Some("service_healthy".into()),
            },
        ),
        (
            "preprocess".into(),
            DependsOnConditionSpec {
                condition: Some("service_completed_successfully".into()),
            },
        ),
    ]));
    assert_eq!(
        deps.entries().expect("entries"),
        vec![
            ServiceDependency {
                name: "db".into(),
                condition: DependencyCondition::ServiceHealthy,
                implicit: false,
            },
            ServiceDependency {
                name: "preprocess".into(),
                condition: DependencyCondition::ServiceCompletedSuccessfully,
                implicit: false,
            },
            ServiceDependency {
                name: "redis".into(),
                condition: DependencyCondition::ServiceStarted,
                implicit: false,
            },
        ]
    );
}

#[test]
fn command_accessors_match_variants() {
    let string_cmd = CommandSpec::String("echo hi".into());
    assert!(string_cmd.is_string());
    assert_eq!(string_cmd.as_string(), Some("echo hi"));
    assert!(string_cmd.as_vec().is_none());

    let vec_cmd = CommandSpec::Vec(vec!["python".into(), "-m".into(), "main".into()]);
    assert!(!vec_cmd.is_string());
    assert!(vec_cmd.as_string().is_none());
    assert_eq!(
        vec_cmd.as_vec(),
        Some(&["python".to_string(), "-m".to_string(), "main".to_string()][..])
    );
}

#[test]
fn slurm_resource_count_validation_rejects_zero_for_all_first_class_counts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "top-level nodes",
            r#"
slurm:
  nodes: 0
services:
  app:
    image: redis:7
"#,
            "slurm.nodes",
        ),
        (
            "top-level ntasks",
            r#"
slurm:
  ntasks: 0
services:
  app:
    image: redis:7
"#,
            "slurm.ntasks",
        ),
        (
            "top-level ntasks_per_node",
            r#"
slurm:
  ntasks_per_node: 0
services:
  app:
    image: redis:7
"#,
            "slurm.ntasks_per_node",
        ),
        (
            "top-level cpus_per_task",
            r#"
slurm:
  cpus_per_task: 0
services:
  app:
    image: redis:7
"#,
            "slurm.cpus_per_task",
        ),
        (
            "top-level gpus",
            r#"
slurm:
  gpus: 0
services:
  app:
    image: redis:7
"#,
            "slurm.gpus",
        ),
        (
            "top-level gpus_per_node",
            r#"
slurm:
  gpus_per_node: 0
services:
  app:
    image: redis:7
"#,
            "slurm.gpus_per_node",
        ),
        (
            "top-level gpus_per_task",
            r#"
slurm:
  gpus_per_task: 0
services:
  app:
    image: redis:7
"#,
            "slurm.gpus_per_task",
        ),
        (
            "top-level cpus_per_gpu",
            r#"
slurm:
  cpus_per_gpu: 0
services:
  app:
    image: redis:7
"#,
            "slurm.cpus_per_gpu",
        ),
        (
            "service nodes",
            r#"
services:
  app:
    image: redis:7
    slurm:
      nodes: 0
"#,
            "service 'app' slurm.nodes",
        ),
        (
            "service ntasks",
            r#"
services:
  app:
    image: redis:7
    slurm:
      ntasks: 0
"#,
            "service 'app' slurm.ntasks",
        ),
        (
            "service ntasks_per_node",
            r#"
services:
  app:
    image: redis:7
    slurm:
      ntasks_per_node: 0
"#,
            "service 'app' slurm.ntasks_per_node",
        ),
        (
            "service cpus_per_task",
            r#"
services:
  app:
    image: redis:7
    slurm:
      cpus_per_task: 0
"#,
            "service 'app' slurm.cpus_per_task",
        ),
        (
            "service gpus",
            r#"
services:
  app:
    image: redis:7
    slurm:
      gpus: 0
"#,
            "service 'app' slurm.gpus",
        ),
        (
            "service gpus_per_node",
            r#"
services:
  app:
    image: redis:7
    slurm:
      gpus_per_node: 0
"#,
            "service 'app' slurm.gpus_per_node",
        ),
        (
            "service gpus_per_task",
            r#"
services:
  app:
    image: redis:7
    slurm:
      gpus_per_task: 0
"#,
            "service 'app' slurm.gpus_per_task",
        ),
        (
            "service cpus_per_gpu",
            r#"
services:
  app:
    image: redis:7
    slurm:
      cpus_per_gpu: 0
"#,
            "service 'app' slurm.cpus_per_gpu",
        ),
        (
            "service mpi expected ranks",
            r#"
services:
  app:
    image: redis:7
    slurm:
      mpi:
        type: pmix
        expected_ranks: 0
"#,
            "service 'app' slurm.mpi.expected_ranks",
        ),
    ];

    for (label, body, expected_field) in cases {
        let path = write_spec(tmpdir.path(), body);
        let err = match ComposeSpec::load(&path) {
            Ok(_) => panic!("{label} should reject zero resource count"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(
            text.contains(expected_field),
            "{label} should mention {expected_field}; got {text}"
        );
        assert!(
            text.contains("must be at least 1"),
            "{label} should preserve positive-count message; got {text}"
        );
    }
}

#[test]
fn slurm_raw_flag_conflicts_cover_notify_dependency_and_resource_aliases() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            "dependency id",
            r#"
slurm:
  dependency:
    id: "67890"
  submit_args:
    - "--dependency=afterok:67890"
services:
  app:
    image: redis:7
"#,
            "slurm.dependency cannot be combined with raw --dependency",
        ),
        (
            "dependency alias",
            r#"
slurm:
  dependency: singleton
  submit_args:
    - "--dependency singleton"
services:
  app:
    image: redis:7
"#,
            "slurm.dependency cannot be combined with raw --dependency",
        ),
        (
            "notify mail",
            r#"
slurm:
  notify:
    to: ops@example.com
  submit_args:
    - "--mail-type=END"
services:
  app:
    image: redis:7
"#,
            "slurm.notify cannot be combined with raw --mail-type/--mail-user",
        ),
        (
            "gpu bind",
            r#"
slurm:
  gpu_bind: closest
  submit_args:
    - "--gpu-bind=none"
services:
  app:
    image: redis:7
"#,
            "slurm.gpu_bind cannot be combined with raw --gpu-bind",
        ),
        (
            "service mem_per_gpu",
            r#"
services:
  app:
    image: redis:7
    slurm:
      mem_per_gpu: 10G
      extra_srun_args:
        - "--mem-per-gpu=20G"
"#,
            "service 'app' slurm.mem_per_gpu cannot be combined with raw --mem-per-gpu",
        ),
        (
            "service distribution",
            r#"
services:
  app:
    image: redis:7
    slurm:
      distribution: block
      extra_srun_args:
        - "--distribution"
        - "cyclic"
"#,
            "service 'app' slurm.distribution cannot be combined with raw --distribution",
        ),
    ];

    for (label, body, expected) in cases {
        let path = write_spec(tmpdir.path(), body);
        let err = match ComposeSpec::load(&path) {
            Ok(_) => panic!("{label} should reject duplicate raw Slurm flag"),
            Err(err) => err,
        };
        let text = format!("{err:#}");
        assert!(
            text.contains(expected),
            "{label} should mention {expected}; got {text}"
        );
    }
}

#[test]
fn slurm_raw_flag_conflicts_reject_short_array_alias() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  array: "0-3"
  submit_args:
    - "-a 0-7"
services:
  app:
    image: redis:7
"#,
    );

    let err = ComposeSpec::load(&path).expect_err("raw -a conflict");
    assert!(
        err.to_string()
            .contains("slurm.array cannot be combined with raw -a"),
        "{err:#}"
    );
}

#[test]
fn service_level_gres_and_extra_srun_args_reject_line_breaks() {
    // Regression: service-level gres / extra_srun_args were not sbatch-safe
    // validated (unlike the top-level gres / submit_args), so an interpolated
    // newline could split the rendered `#SBATCH --gres=` directive or srun line.
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let gres = write_spec(
        tmpdir.path(),
        "services:\n  app:\n    image: redis:7\n    slurm:\n      gres: \"gpu:1\\nbad\"\n",
    );
    let err = ComposeSpec::load(&gres).expect_err("newline in service gres");
    assert!(
        format!("{err:#}").contains("slurm.gres must not contain line breaks"),
        "{err:#}"
    );

    let srun = write_spec(
        tmpdir.path(),
        "services:\n  app:\n    image: redis:7\n    slurm:\n      extra_srun_args:\n        - \"--foo\\nbar\"\n",
    );
    let err = ComposeSpec::load(&srun).expect_err("newline in service extra_srun_args");
    assert!(
        format!("{err:#}").contains("slurm.extra_srun_args[0] must not contain line breaks"),
        "{err:#}"
    );
}

#[test]
fn header_strings_from_name_and_runtime_root_reject_line_breaks() {
    // Regression: top-level `name` (the job-name fallback) and
    // `slurm.runtime_root` (the default --output directory) reach the
    // #SBATCH header but were not checked, so a newline injected directives
    // such as '#SBATCH hetjob'.
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let name = write_spec(
        tmpdir.path(),
        "name: \"demo\\n#SBATCH hetjob\"\nservices:\n  app:\n    image: redis:7\n",
    );
    let err = ComposeSpec::load(&name).expect_err("newline in name");
    assert!(
        format!("{err:#}").contains("name must not contain line breaks"),
        "{err:#}"
    );

    let runtime_root = write_spec(
        tmpdir.path(),
        "slurm:\n  runtime_root: \"/shared/run\\r#SBATCH --nodes=1-4\"\nservices:\n  app:\n    image: redis:7\n",
    );
    let err = ComposeSpec::load(&runtime_root).expect_err("carriage return in runtime_root");
    assert!(
        format!("{err:#}").contains("slurm.runtime_root must not contain line breaks"),
        "{err:#}"
    );
}

#[test]
fn raw_flag_conflicts_ignore_longer_prefixes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = write_spec(
        tmpdir.path(),
        r#"
slurm:
  array: "0-3"
  gpu_bind: closest
  submit_args:
    - "--array-task-throttle=2"
    - "--gpu-bind-extra=debug"
services:
  app:
    image: redis:7
"#,
    );

    let spec = ComposeSpec::load(&path).expect("longer flag prefixes are not conflicts");
    assert_eq!(spec.slurm.array.as_deref(), Some("0-3"));
    assert_eq!(spec.slurm.submit_args.len(), 2);
}
