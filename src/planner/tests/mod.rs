use crate::spec::{DependsOnSpec, EnvironmentSpec, ServiceSlurmConfig, ServiceSpec};

mod backends_and_execution;
mod placement_and_resources;
mod readiness_deps_and_failures;

fn service(image: &str) -> ServiceSpec {
    ServiceSpec {
        read_only: false,
        image: Some(image.to_string()),
        command: None,
        entrypoint: None,
        wrap: None,
        script: None,
        env_file: None,
        environment: EnvironmentSpec::None,
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        volumes: Vec::new(),
        working_dir: None,
        depends_on: DependsOnSpec::None,
        readiness: None,
        assertions: None,
        prepare: None,
        slurm: ServiceSlurmConfig::default(),
    }
}
