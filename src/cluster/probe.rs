//! Cluster-internal layer 1: best-effort login-node probing of Slurm
//! partitions, MPI installations, GPUs, and container runtimes.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::path::{Path, PathBuf};

use super::model::{
    CLUSTER_PROFILE_SCHEMA_VERSION, ClusterProfile, ClusterReportGeneration,
    ContainerPolicyProfile, DistributedProfile, GpuProfile, IncompleteClusterProbes,
    MpiInstallationProfile, NetworkProfile, PartitionProfile, RuntimeAvailability, SiteProfile,
    SlurmPolicyProfile, SoftwareProfile, mpi_type_compatible_with_profile,
};
use crate::context::ResolvedBinaries;
use crate::diagnostics::{Item, Report};
use crate::mpi_util::advertised_mpi_types;
use crate::process_probe;
use crate::spec::{MpiImplementation, MpiProfile, gres_requests_gpu};
use crate::time_util::unix_timestamp_now;

/// Generates a best-effort cluster profile from local Slurm/runtime tools.
#[must_use]
pub(crate) fn generate_cluster_profile(binaries: &ResolvedBinaries) -> ClusterReportGeneration {
    let mut diagnostics = Report::default();
    let mut incomplete_probes = IncompleteClusterProbes::default();
    let sbatch_version =
        run_capture_status(&binaries.sbatch.value, &["--version"], &mut diagnostics);
    let slurm_version = match sbatch_version {
        CaptureOutcome::Ok(raw) => raw.map(normalize_slurm_version),
        CaptureOutcome::Failed => {
            match run_capture_status(&binaries.srun.value, &["--version"], &mut diagnostics) {
                CaptureOutcome::Ok(raw) => raw.map(normalize_slurm_version),
                CaptureOutcome::Failed => {
                    incomplete_probes.slurm_version = true;
                    None
                }
            }
        }
    };
    let (partitions, partitions_failed) = collect_partitions(binaries, &mut diagnostics);
    incomplete_probes.partitions = partitions_failed;
    let mpi_types =
        match run_capture_status(&binaries.srun.value, &["--mpi=list"], &mut diagnostics) {
            CaptureOutcome::Ok(Some(raw)) => advertised_mpi_types(&raw),
            CaptureOutcome::Ok(None) => Vec::new(),
            CaptureOutcome::Failed => {
                incomplete_probes.mpi_types = true;
                Vec::new()
            }
        };
    let mpi_installations = collect_mpi_installations(&mpi_types, binaries);
    let runtimes = RuntimeAvailability {
        pyxis: srun_has_pyxis(&binaries.srun.value),
        enroot: binary_available(&binaries.enroot.value),
        apptainer: binary_available(&binaries.apptainer.value),
        singularity: binary_available(&binaries.singularity.value),
        host: true,
    };
    let gpu_models = collect_gpu_models(&partitions);
    let qos = collect_qos(&partitions);
    let shared_cache_paths = collect_shared_path_candidates();
    ClusterReportGeneration {
        profile: ClusterProfile {
            schema_version: CLUSTER_PROFILE_SCHEMA_VERSION,
            generated_at_unix: Some(unix_timestamp_now()),
            slurm_version,
            mpi_types,
            mpi_installations,
            partitions,
            qos,
            gpu_models,
            runtimes,
            shared_cache_paths,
            distributed: DistributedProfile::default(),
            site: SiteProfile::default(),
            software: SoftwareProfile::default(),
            filesystems: Vec::new(),
            gpu: GpuProfile::default(),
            network: NetworkProfile::default(),
            containers: ContainerPolicyProfile::default(),
            slurm: SlurmPolicyProfile::default(),
        },
        diagnostics,
        incomplete_probes,
    }
}

fn collect_partitions(
    binaries: &ResolvedBinaries,
    diagnostics: &mut Report,
) -> (Vec<PartitionProfile>, bool) {
    let mut failed = false;
    let mut partitions = match run_capture_status(
        &binaries.sinfo.value,
        &["-h", "-o", "%P|%a|%l|%D|%c|%G|%f"],
        diagnostics,
    ) {
        CaptureOutcome::Ok(Some(raw)) => parse_sinfo_partitions(&raw),
        CaptureOutcome::Ok(None) => Vec::new(),
        CaptureOutcome::Failed => {
            failed = true;
            Vec::new()
        }
    };
    match run_capture_status(
        &binaries.scontrol.value,
        &["show", "partition", "-o"],
        diagnostics,
    ) {
        CaptureOutcome::Ok(Some(raw)) => merge_scontrol_partitions(&mut partitions, &raw),
        CaptureOutcome::Ok(None) => {}
        CaptureOutcome::Failed => failed = true,
    }
    partitions.sort_by(|left, right| left.name.cmp(&right.name));
    (partitions, failed)
}

/// Parses `sinfo -h -o "%P|%a|%l|%D|%c|%G|%f"` into one profile per partition.
///
/// sinfo prints one line per group of identical nodes, so a partition whose
/// nodes differ in CPU count, GRES, or features spans several lines. Those
/// lines are folded together instead of keeping only the first group.
pub(super) fn parse_sinfo_partitions(raw: &str) -> Vec<PartitionProfile> {
    let mut partitions: Vec<PartitionProfile> = Vec::new();
    for line in raw.lines() {
        let fields = line.split('|').collect::<Vec<_>>();
        if fields.len() != 7 {
            continue;
        }
        let name = fields[0].trim_end_matches('*').trim().to_string();
        if name.is_empty() {
            continue;
        }
        let node_group = PartitionProfile {
            name,
            state: non_empty(fields[1]),
            max_time: non_empty(fields[2]).filter(|value| value != "infinite"),
            nodes: fields[3].trim().parse::<u32>().ok(),
            cpus_per_node: fields[4].trim().trim_end_matches('+').parse::<u32>().ok(),
            gres: non_empty(fields[5]).filter(|value| value != "(null)" && value != "N/A"),
            features: split_features(fields[6]),
            ..PartitionProfile::default()
        };
        match partitions
            .iter_mut()
            .find(|partition| partition.name == node_group.name)
        {
            Some(partition) => merge_node_group(partition, node_group),
            None => partitions.push(node_group),
        }
    }
    partitions
}

/// Folds a further node group of the same partition into its profile: node
/// counts add up, GRES entries and features are united, and `cpus_per_node`
/// becomes that of the smallest node, which every node of the partition offers.
fn merge_node_group(partition: &mut PartitionProfile, node_group: PartitionProfile) {
    partition.state = partition.state.take().or(node_group.state);
    partition.max_time = partition.max_time.take().or(node_group.max_time);
    partition.nodes = match (partition.nodes, node_group.nodes) {
        (Some(known), Some(more)) => Some(known + more),
        (known, more) => known.or(more),
    };
    partition.cpus_per_node = match (partition.cpus_per_node, node_group.cpus_per_node) {
        (Some(known), Some(other)) => Some(known.min(other)),
        (known, other) => known.or(other),
    };
    if let Some(gres) = node_group.gres {
        let mut entries = partition
            .gres
            .as_deref()
            .map(split_gres_csv)
            .unwrap_or_default();
        for entry in split_gres_csv(&gres) {
            if !entries.contains(&entry) {
                entries.push(entry);
            }
        }
        partition.gres = Some(entries.join(","));
    }
    for feature in node_group.features {
        if !partition.features.contains(&feature) {
            partition.features.push(feature);
        }
    }
}

pub(super) fn merge_scontrol_partitions(partitions: &mut Vec<PartitionProfile>, raw: &str) {
    for line in raw.lines() {
        let attrs = line
            .split_whitespace()
            .filter_map(|part| part.split_once('='))
            .collect::<BTreeMap<_, _>>();
        let Some(name) = attrs.get("PartitionName").copied() else {
            continue;
        };
        let index = partitions
            .iter()
            .position(|partition| partition.name == name)
            .unwrap_or_else(|| {
                partitions.push(PartitionProfile {
                    name: name.to_string(),
                    ..PartitionProfile::default()
                });
                partitions.len() - 1
            });
        let partition = &mut partitions[index];
        if partition.state.is_none() {
            partition.state = attrs.get("State").map(|value| (*value).to_string());
        }
        if partition.max_time.is_none() {
            partition.max_time = attrs
                .get("MaxTime")
                .copied()
                .and_then(non_empty)
                .filter(|value| value != "UNLIMITED");
        }
        if partition.default_time.is_none() {
            partition.default_time = attrs
                .get("DefaultTime")
                .copied()
                .and_then(non_empty)
                .filter(|value| value != "NONE");
        }
        if partition.gres.is_none() {
            partition.gres = extract_scontrol_gres(&attrs);
        }
        if partition.qos.is_empty()
            && let Some(qos) = attrs.get("AllowQos").or_else(|| attrs.get("QoS"))
        {
            partition.qos = split_csv(qos);
        }
        if partition.default_qos.is_none() {
            partition.default_qos = attrs.get("DefaultQOS").map(|value| (*value).to_string());
        }
    }
}

/// Splits a comma-separated Slurm GRES list without breaking socket lists
/// like `gpu:a100:2(S:0,2)`.
fn split_gres_csv(raw: &str) -> Vec<String> {
    let mut entries = Vec::new();
    let mut current = String::new();
    let mut paren_depth: usize = 0;
    for ch in raw.chars() {
        match ch {
            '(' => {
                paren_depth += 1;
                current.push(ch);
            }
            ')' => {
                paren_depth = paren_depth.saturating_sub(1);
                current.push(ch);
            }
            ',' if paren_depth == 0 => {
                let trimmed = current.trim();
                if !trimmed.is_empty() {
                    entries.push(trimmed.to_string());
                }
                current.clear();
            }
            _ => current.push(ch),
        }
    }
    let trimmed = current.trim();
    if !trimmed.is_empty() {
        entries.push(trimmed.to_string());
    }
    entries
}

fn extract_scontrol_gres(attrs: &BTreeMap<&str, &str>) -> Option<String> {
    if let Some(gres) = attrs
        .get("Gres")
        .copied()
        .and_then(non_empty)
        .filter(|value| !matches!(value.as_str(), "(null)" | "N/A" | "NONE"))
    {
        return Some(gres);
    }
    let tres = attrs.get("TRES").copied().and_then(non_empty)?;
    let mut entries = Vec::new();
    for entry in split_gres_csv(&tres) {
        if let Some(normalized) = normalize_tres_gres_entry(&entry)
            && !entries.contains(&normalized)
        {
            entries.push(normalized);
        }
    }
    (!entries.is_empty()).then(|| entries.join(","))
}

/// Converts a Slurm `TRES` GRES entry (e.g. `gres/gpu=2`, `gres/gpu:a100=4`, or
/// already-normalized `gpu:a100:4`) into standard GRES notation (`gpu:2`,
/// `gpu:a100:4`) so `partition_supports_gpu` and `collect_gpu_models` parse it.
fn normalize_tres_gres_entry(entry: &str) -> Option<String> {
    let trimmed = entry.trim();
    if trimmed.is_empty() {
        return None;
    }
    let stripped = trimmed
        .strip_prefix("gres/")
        .or_else(|| trimmed.strip_prefix("GRES/"));
    if let Some(rest) = stripped {
        let normalized = match rest.rsplit_once('=') {
            Some((name, count)) if !name.is_empty() && !count.is_empty() => {
                format!("{name}:{count}")
            }
            _ => rest.to_string(),
        };
        return (!normalized.is_empty()).then_some(normalized);
    }
    if gres_requests_gpu(trimmed) {
        let normalized = match trimmed.rsplit_once('=') {
            Some((name, count)) if !name.is_empty() && !count.is_empty() => {
                format!("{name}:{count}")
            }
            _ => trimmed.to_string(),
        };
        return Some(normalized);
    }
    None
}

enum CaptureOutcome {
    Ok(Option<String>),
    Failed,
}

fn run_capture_status(bin: &str, args: &[&str], diagnostics: &mut Report) -> CaptureOutcome {
    match process_probe::capture(bin, args, bin) {
        Ok(output) if output.status.success() => {
            diagnostics
                .items
                .push(Item::ok(format!("captured {} {}", bin, args.join(" "))));
            let text = String::from_utf8_lossy(&output.stdout).to_string()
                + &String::from_utf8_lossy(&output.stderr);
            CaptureOutcome::Ok(Some(text.trim().to_string()).filter(|value| !value.is_empty()))
        }
        Ok(output) => {
            diagnostics.items.push(Item::warn(
                format!(
                    "{} {} exited with status {}",
                    bin,
                    args.join(" "),
                    output.status
                ),
                "Cluster report generation is best-effort; missing fields can be edited manually in .hpc-compose/cluster.toml.",
            ));
            CaptureOutcome::Failed
        }
        Err(err) => {
            diagnostics.items.push(Item::warn(
                format!("failed to run {} {}: {err}", bin, args.join(" ")),
                "Install the Slurm client tool or edit the generated cluster profile manually.",
            ));
            CaptureOutcome::Failed
        }
    }
}

#[cfg(test)]
pub(super) fn run_capture(bin: &str, args: &[&str], diagnostics: &mut Report) -> Option<String> {
    match run_capture_status(bin, args, diagnostics) {
        CaptureOutcome::Ok(value) => value,
        CaptureOutcome::Failed => None,
    }
}

pub(super) fn normalize_slurm_version(raw: String) -> String {
    let trimmed = raw.trim();
    let mut parts = trimmed.split_whitespace();
    match (parts.next(), parts.next(), parts.next()) {
        (Some(program), Some(version), None)
            if is_slurm_command_version(program)
                && version.chars().next().is_some_and(|ch| ch.is_ascii_digit()) =>
        {
            format!("slurm {version}")
        }
        _ => trimmed.to_string(),
    }
}

pub(super) fn is_slurm_command_version(program: &str) -> bool {
    matches!(
        program,
        "slurm"
            | "sbatch"
            | "srun"
            | "salloc"
            | "sacct"
            | "scontrol"
            | "scancel"
            | "sinfo"
            | "squeue"
    )
}

fn srun_has_pyxis(srun_bin: &str) -> bool {
    let output = process_probe::capture(srun_bin, &["--help"], "srun");
    let Ok(output) = output else {
        return false;
    };
    let text = String::from_utf8_lossy(&output.stdout).to_string()
        + &String::from_utf8_lossy(&output.stderr);
    text.contains("--container-image")
}

pub(super) fn binary_available(binary: &str) -> bool {
    process_probe::resolve_executable(binary).is_ok()
}

fn collect_mpi_installations(
    advertised_mpi_types: &[String],
    binaries: &ResolvedBinaries,
) -> Vec<MpiInstallationProfile> {
    let mut installs = Vec::new();

    for (env_key, implementation) in [
        ("I_MPI_ROOT", MpiImplementation::IntelMpi),
        ("EBROOTOPENMPI", MpiImplementation::Openmpi),
        ("EBROOTMPICH", MpiImplementation::Mpich),
    ] {
        if let Some(root) = non_empty_env(env_key) {
            push_mpi_installation(
                &mut installs,
                mpi_installation_from_root(
                    env_key,
                    &root,
                    implementation,
                    advertised_mpi_types,
                    binaries,
                ),
            );
        }
    }

    for env_key in ["MPI_HOME", "MPI_DIR"] {
        if let Some(root) = non_empty_env(env_key) {
            let implementation = infer_mpi_implementation_from_path(&root);
            push_mpi_installation(
                &mut installs,
                mpi_installation_from_root(
                    env_key,
                    &root,
                    implementation,
                    advertised_mpi_types,
                    binaries,
                ),
            );
        }
    }

    for (binary, implementation) in [
        ("ompi_info", MpiImplementation::Openmpi),
        ("mpichversion", MpiImplementation::Mpich),
        ("impi_info", MpiImplementation::IntelMpi),
    ] {
        if let Some(path) = binary_path_in_path(binary) {
            push_mpi_installation(
                &mut installs,
                mpi_installation_from_binary(
                    binary,
                    &path,
                    implementation,
                    advertised_mpi_types,
                    binaries,
                ),
            );
        }
    }

    installs
}

fn push_mpi_installation(
    installs: &mut Vec<MpiInstallationProfile>,
    install: MpiInstallationProfile,
) {
    if installs.iter().any(|existing| {
        existing.implementation == install.implementation
            && existing.bin_dir == install.bin_dir
            && existing.lib_dir == install.lib_dir
            && existing.bind_paths == install.bind_paths
    }) {
        return;
    }
    installs.push(install);
}

fn mpi_installation_from_root(
    source: &str,
    root: &str,
    implementation: MpiImplementation,
    advertised_mpi_types: &[String],
    binaries: &ResolvedBinaries,
) -> MpiInstallationProfile {
    let root_path = Path::new(root);
    let bin_dir = root_path.join("bin");
    let lib_dir = best_lib_dir(root_path);
    let pmi_library = if implementation == MpiImplementation::IntelMpi {
        find_pmi2_library(binaries)
    } else {
        None
    };
    let mut env = BTreeMap::new();
    match implementation {
        MpiImplementation::IntelMpi => {
            env.insert("I_MPI_ROOT".to_string(), root.to_string());
            if let Some(path) = &pmi_library {
                env.insert("I_MPI_PMI_LIBRARY".to_string(), path.clone());
            }
        }
        MpiImplementation::Openmpi | MpiImplementation::Mpich => {
            env.insert("MPI_HOME".to_string(), root.to_string());
            env.insert("MPI_DIR".to_string(), root.to_string());
        }
        _ => {}
    }
    MpiInstallationProfile {
        name: mpi_installation_name(source, implementation, Some(root_path)),
        implementation,
        version: mpi_version_for_installation(implementation, Some(&bin_dir)),
        mpi_types: compatible_mpi_types_for_implementation(implementation, advertised_mpi_types),
        bin_dir: bin_dir.exists().then(|| bin_dir.display().to_string()),
        lib_dir: lib_dir.as_ref().map(|path| path.display().to_string()),
        bind_paths: vec![format!("{root}:{root}:ro")],
        env,
        pmi_library,
        manual: false,
    }
}

fn mpi_installation_from_binary(
    source: &str,
    binary_path: &Path,
    implementation: MpiImplementation,
    advertised_mpi_types: &[String],
    binaries: &ResolvedBinaries,
) -> MpiInstallationProfile {
    let bin_dir = binary_path.parent().map(Path::to_path_buf);
    let root = bin_dir
        .as_ref()
        .and_then(|path| path.parent().map(Path::to_path_buf));
    let lib_dir = root.as_deref().and_then(best_lib_dir);
    let pmi_library = if implementation == MpiImplementation::IntelMpi {
        find_pmi2_library(binaries)
    } else {
        None
    };
    let mut env = BTreeMap::new();
    if let Some(root) = root.as_ref() {
        match implementation {
            MpiImplementation::IntelMpi => {
                env.insert("I_MPI_ROOT".to_string(), root.display().to_string());
                if let Some(path) = &pmi_library {
                    env.insert("I_MPI_PMI_LIBRARY".to_string(), path.clone());
                }
            }
            MpiImplementation::Openmpi | MpiImplementation::Mpich => {
                env.insert("MPI_HOME".to_string(), root.display().to_string());
                env.insert("MPI_DIR".to_string(), root.display().to_string());
            }
            _ => {}
        }
    }
    let bind_paths = root
        .as_ref()
        .map(|path| {
            let root = path.display().to_string();
            vec![format!("{root}:{root}:ro")]
        })
        .unwrap_or_default();
    MpiInstallationProfile {
        name: mpi_installation_name(source, implementation, root.as_deref()),
        implementation,
        version: mpi_version_for_installation(implementation, bin_dir.as_deref()),
        mpi_types: compatible_mpi_types_for_implementation(implementation, advertised_mpi_types),
        bin_dir: bin_dir.map(|path| path.display().to_string()),
        lib_dir: lib_dir.map(|path| path.display().to_string()),
        bind_paths,
        env,
        pmi_library,
        manual: false,
    }
}

pub(super) fn mpi_installation_name(
    source: &str,
    implementation: MpiImplementation,
    root: Option<&Path>,
) -> String {
    let suffix = root
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or(source);
    format!("{}:{suffix}", implementation.as_str())
}

pub(super) fn compatible_mpi_types_for_implementation(
    implementation: MpiImplementation,
    advertised: &[String],
) -> Vec<String> {
    let profile = match implementation {
        MpiImplementation::Openmpi => Some(MpiProfile::Openmpi),
        MpiImplementation::Mpich => Some(MpiProfile::Mpich),
        MpiImplementation::IntelMpi => Some(MpiProfile::IntelMpi),
        _ => None,
    };
    advertised
        .iter()
        .filter(|mpi_type| {
            profile.is_some_and(|profile| mpi_type_compatible_with_profile(profile, mpi_type))
        })
        .cloned()
        .collect()
}

fn non_empty_env(key: &str) -> Option<String> {
    env::var(key).ok().filter(|value| !value.trim().is_empty())
}

pub(super) fn infer_mpi_implementation_from_path(path: &str) -> MpiImplementation {
    let lower = path.to_ascii_lowercase();
    if lower.contains("intel") || lower.contains("impi") {
        MpiImplementation::IntelMpi
    } else if lower.contains("openmpi") || lower.contains("ompi") {
        MpiImplementation::Openmpi
    } else if lower.contains("mpich") {
        MpiImplementation::Mpich
    } else {
        MpiImplementation::Unknown
    }
}

fn best_lib_dir(root: &Path) -> Option<PathBuf> {
    [root.join("lib"), root.join("lib64")]
        .into_iter()
        .find(|path| path.is_dir())
}

fn binary_path_in_path(binary: &str) -> Option<PathBuf> {
    process_probe::resolve_executable(binary).ok()
}

fn mpi_version_for_installation(
    implementation: MpiImplementation,
    bin_dir: Option<&Path>,
) -> Option<String> {
    let bin_dir = bin_dir?;
    let command = match implementation {
        MpiImplementation::Openmpi => bin_dir.join("ompi_info"),
        MpiImplementation::Mpich => bin_dir.join("mpichversion"),
        MpiImplementation::IntelMpi => bin_dir.join("impi_info"),
        _ => return None,
    };
    if !command.is_file() {
        return None;
    }
    let args = match implementation {
        MpiImplementation::IntelMpi => vec!["-v"],
        MpiImplementation::Mpich => Vec::new(),
        _ => vec!["--version"],
    };
    run_capture_quiet(&command, &args).and_then(|raw| {
        raw.lines()
            .find(|line| !line.trim().is_empty())
            .map(str::trim)
            .map(str::to_string)
    })
}

fn run_capture_quiet(command: &Path, args: &[&str]) -> Option<String> {
    let output =
        process_probe::capture(command.as_os_str(), args, &command.display().to_string()).ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).to_string()
        + &String::from_utf8_lossy(&output.stderr);
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_string())
}

fn find_pmi2_library(binaries: &ResolvedBinaries) -> Option<String> {
    if let Some(path) = non_empty_env("I_MPI_PMI_LIBRARY")
        && Path::new(&path).exists()
    {
        return Some(path);
    }
    for dir in pmi_library_search_dirs(binaries) {
        let candidate = dir.join("libpmi2.so");
        if candidate.is_file() {
            return Some(candidate.display().to_string());
        }
    }
    None
}

pub(super) fn pmi_library_search_dirs(binaries: &ResolvedBinaries) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(path) = env::var_os("LD_LIBRARY_PATH") {
        dirs.extend(env::split_paths(&path));
    }
    if binaries.srun.value.contains(std::path::MAIN_SEPARATOR)
        && let Some(bin_dir) = Path::new(&binaries.srun.value).parent()
        && let Some(root) = bin_dir.parent()
    {
        dirs.push(root.join("lib"));
        dirs.push(root.join("lib/slurm"));
        dirs.push(root.join("lib64"));
        dirs.push(root.join("lib64/slurm"));
    }
    dirs.extend([
        PathBuf::from("/usr/lib64"),
        PathBuf::from("/usr/lib64/slurm"),
        PathBuf::from("/usr/lib"),
        PathBuf::from("/usr/lib/slurm"),
        PathBuf::from("/usr/lib/x86_64-linux-gnu"),
        PathBuf::from("/usr/lib/x86_64-linux-gnu/slurm"),
        PathBuf::from("/usr/local/lib"),
        PathBuf::from("/usr/local/lib64"),
    ]);
    let mut seen = BTreeSet::new();
    dirs.retain(|dir| seen.insert(dir.clone()));
    dirs
}

pub(super) fn collect_gpu_models(partitions: &[PartitionProfile]) -> Vec<String> {
    let mut models = BTreeSet::new();
    for partition in partitions {
        let Some(gres) = partition.gres.as_deref() else {
            continue;
        };
        for part in gres.split(',') {
            let fields = part.split(':').collect::<Vec<_>>();
            if gres_requests_gpu(part)
                && let Some(model) = fields.get(1)
                && !model.chars().all(|ch| ch.is_ascii_digit())
            {
                models.insert((*model).to_string());
            }
        }
    }
    models.into_iter().collect()
}

pub(super) fn collect_qos(partitions: &[PartitionProfile]) -> Vec<String> {
    let mut qos = BTreeSet::new();
    for partition in partitions {
        for item in &partition.qos {
            if item != "ALL" {
                qos.insert(item.clone());
            }
        }
        if let Some(default_qos) = &partition.default_qos {
            qos.insert(default_qos.clone());
        }
    }
    qos.into_iter().collect()
}

fn collect_shared_path_candidates() -> Vec<String> {
    let mut paths = BTreeSet::new();
    for key in [
        "WORK",
        "WORKSPACE",
        "PROJECT",
        "PROJECT_HOME",
        "SCRATCH",
        "SCRATCHDIR",
    ] {
        if let Ok(value) = env::var(key)
            && Path::new(&value).is_absolute()
        {
            paths.insert(value);
        }
    }
    if let Ok(home) = env::var("HOME")
        && Path::new(&home).is_absolute()
    {
        paths.insert(home);
    }
    paths.into_iter().collect()
}

pub(super) fn split_features(value: &str) -> Vec<String> {
    split_csv(value)
        .into_iter()
        .filter(|feature| feature != "(null)" && feature != "N/A")
        .collect()
}

pub(super) fn split_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty() && *item != "NONE")
        .map(str::to_string)
        .collect()
}

pub(super) fn non_empty(value: &str) -> Option<String> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}
