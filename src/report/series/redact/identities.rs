//! Pass-1 identity collection and reservation for live single-run report redaction.
//!
//! Reserves every raw hostname, GPU/MIG UUID, and site identifier before
//! pseudonymizing so no generated alias collides with a raw cluster identifier.

use std::collections::BTreeSet;
use std::path::Path;

use crate::job::SubmissionRecord;
use crate::redaction::{PublishRedactor, RedactKind, name_matched_secret_values};

use super::super::model::{IntegratorDeviceKind, SingleRunReportModel};

pub(super) fn collect_and_reserve_identities(
    model: &SingleRunReportModel,
    record: &SubmissionRecord,
    extra_hosts: &BTreeSet<String>,
    extra_gpu_uuids: &BTreeSet<String>,
    redactor: &mut PublishRedactor,
    secrets: &mut BTreeSet<String>,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut raw_hosts: BTreeSet<String> = extra_hosts.clone();
    let mut raw_nodelists: Vec<String> = Vec::new();
    let mut raw_gpu_uuids: BTreeSet<String> = extra_gpu_uuids.clone();
    let mut raw_identifiers: Vec<(RedactKind, String)> = Vec::new();

    if let Some(profile) = record.cluster_profile.as_deref() {
        raw_identifiers.push((RedactKind::ClusterProfile, profile.to_string()));
    }
    if let Some(provenance) = record.provenance.as_ref() {
        for uri in provenance.staged_inputs.keys() {
            redactor.reserve_raw_name(uri);
        }
    }
    if let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref()
        && let Ok(yaml) = serde_norway::from_str::<serde_norway::Value>(snapshot_yaml)
    {
        for section in ["slurm", "x-slurm"] {
            let Some(slurm) = yaml.get(section).and_then(serde_norway::Value::as_mapping) else {
                continue;
            };
            for (field, kind) in [
                ("account", RedactKind::Account),
                ("partition", RedactKind::Partition),
                ("qos", RedactKind::Qos),
                ("reservation", RedactKind::Reservation),
            ] {
                if let Some(value) = slurm.get(field).and_then(serde_norway::Value::as_str) {
                    raw_identifiers.push((kind, value.to_string()));
                }
            }
            for path_key in ["cache_dir", "runtime_root", "chdir"] {
                if let Some(p) = slurm.get(path_key).and_then(serde_norway::Value::as_str) {
                    redactor.register_sensitive_path_root(Path::new(p));
                }
            }
        }
        if let Some(services) = yaml
            .get("services")
            .and_then(serde_norway::Value::as_mapping)
        {
            for (_, svc) in services {
                if let Some(env_map) = svc
                    .get("environment")
                    .and_then(serde_norway::Value::as_mapping)
                {
                    let pairs: Vec<(String, String)> = env_map
                        .iter()
                        .filter_map(|(k, v)| {
                            Some((k.as_str()?.to_string(), v.as_str()?.to_string()))
                        })
                        .collect();
                    secrets.extend(name_matched_secret_values(
                        pairs.iter().map(|(k, v)| (k, v)),
                    ));
                }
            }
        }
    }

    let snapshot = &model.stats_output.inner;
    if let Some(ff) = snapshot.first_failure.as_ref()
        && let Some(node) = ff.node.as_deref().map(str::trim).filter(|s| !s.is_empty())
    {
        raw_hosts.insert(node.to_string());
    }
    if let Some(accounting) = snapshot.accounting.as_ref() {
        for row in &accounting.rows {
            if let Some(acct) = row.account.as_deref() {
                raw_identifiers.push((RedactKind::Account, acct.to_string()));
            }
            if let Some(qos) = row.qos.as_deref() {
                raw_identifiers.push((RedactKind::Qos, qos.to_string()));
            }
            if let Some(part) = row.partition.as_deref() {
                raw_identifiers.push((RedactKind::Partition, part.to_string()));
            }
        }
    }
    for row in &model.device_heatmap {
        if let Some((node, _)) = row.label.split_once(" · ") {
            let trimmed = node.trim();
            if !trimmed.is_empty() {
                raw_hosts.insert(trimmed.to_string());
            }
        }
    }
    if let Some(facts) = snapshot.host_facts.as_ref() {
        if let Some(nodelist) = facts.nodelist.as_deref() {
            raw_nodelists.push(nodelist.to_string());
        }
        if let Some(primary) = facts.primary_node.as_deref() {
            raw_hosts.insert(primary.to_string());
        }
    }
    if let Some(sampler) = snapshot.sampler.as_ref() {
        if let Some(gpu) = sampler.gpu.as_ref() {
            for node in &gpu.nodes {
                if let Some(n) = node.node.as_deref() {
                    raw_hosts.insert(n.to_string());
                }
            }
            for dev in &gpu.gpus {
                if let Some(n) = dev.node.as_deref() {
                    raw_hosts.insert(n.to_string());
                }
                if let Some(u) = dev.parent_uuid.as_deref() {
                    raw_gpu_uuids.insert(u.to_string());
                }
                if let Some(u) = dev.uuid.as_deref() {
                    raw_gpu_uuids.insert(u.to_string());
                }
            }
            for proc in &gpu.processes {
                if let Some(n) = proc.node.as_deref() {
                    raw_hosts.insert(n.to_string());
                }
                if let Some(u) = proc.gpu_uuid.as_deref() {
                    raw_gpu_uuids.insert(u.to_string());
                }
            }
        }
        if let Some(cpu) = sampler.cpu.as_ref() {
            for node in &cpu.nodes {
                if let Some(n) = node.node.as_deref() {
                    raw_hosts.insert(n.to_string());
                }
            }
        }
    }
    for ev in &model.events {
        if let Some(n) = ev.node.as_deref() {
            raw_hosts.insert(n.to_string());
        }
    }
    for row in &model.integrator.gpu_samples {
        if let Some(node_name) = model.integrator.names.get(row.node)
            && !node_name.is_empty()
        {
            raw_hosts.insert(node_name.clone());
        }
        if row.kind != IntegratorDeviceKind::PhysicalWithoutUuid
            && let Some(dev_name) = model.integrator.names.get(row.device)
            && !dev_name.is_empty()
        {
            raw_gpu_uuids.insert(dev_name.clone());
        }
        if let Some(parent_idx) = row.parent
            && let Some(parent_name) = model.integrator.names.get(parent_idx)
            && !parent_name.is_empty()
        {
            raw_gpu_uuids.insert(parent_name.clone());
        }
    }

    for nodelist in &raw_nodelists {
        redactor.reserve_raw_nodelist(nodelist);
    }
    for host in &raw_hosts {
        redactor.reserve_raw_name(host);
    }
    for uuid in &raw_gpu_uuids {
        redactor.reserve_raw_name(uuid);
    }
    for (_, ident) in &raw_identifiers {
        redactor.reserve_raw_name(ident);
    }

    // Assign deterministic aliases in sorted order.
    for nodelist in &raw_nodelists {
        let _ = redactor.pseudonymize_nodelist(nodelist);
    }
    for host in &raw_hosts {
        let _ = redactor.pseudonymize_hostname(host);
    }
    for uuid in &raw_gpu_uuids {
        let _ = redactor.pseudonymize_gpu_uuid(uuid);
    }
    for (kind, ident) in &raw_identifiers {
        let _ = redactor.pseudonymize_identifier(*kind, ident);
    }

    (raw_hosts, raw_gpu_uuids)
}
