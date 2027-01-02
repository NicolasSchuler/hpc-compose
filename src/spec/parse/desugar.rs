//! Per-file v2 shorthand YAML desugaring applied before `extends` and overlay merging.

use anyhow::{Context, Result, bail};
use serde_norway::{Mapping, Value};

fn string_key(value: &str) -> Value {
    Value::String(value.to_string())
}

fn desugar_with_tag<F>(value: &mut Value, transform: F) -> Result<()>
where
    F: FnOnce(&mut Value) -> Result<()>,
{
    match value {
        Value::Tagged(tagged) => {
            if tagged.tag == "!override" {
                transform(&mut tagged.value)?;
            }
            Ok(())
        }
        other => transform(other),
    }
}

pub(super) fn desugar_document(value: &mut Value) -> Result<()> {
    desugar_with_tag(value, |inner| {
        let Some(root) = inner.as_mapping_mut() else {
            return Ok(());
        };
        if let Some(version) = root.get_mut(string_key("version"))
            && let Some(int_v) = version.as_u64()
        {
            *version = Value::String(int_v.to_string());
        }
        if let Some(runtime) = root.get_mut(string_key("runtime")) {
            desugar_with_tag(runtime, desugar_runtime_value)?;
        }
        if let Some(modules) = root.get_mut(string_key("modules")) {
            desugar_with_tag(modules, |v| desugar_modules_value(v, "modules"))?;
        }
        if let Some(slurm) = root.get_mut(string_key("slurm")) {
            desugar_with_tag(slurm, desugar_top_slurm)?;
        }
        if let Some(services) = root.get_mut(string_key("services")) {
            desugar_with_tag(services, |svcs| {
                if let Some(svc_map) = svcs.as_mapping_mut() {
                    for (name, svc) in svc_map.iter_mut() {
                        let svc_name = name.as_str().unwrap_or("<service>").to_string();
                        desugar_with_tag(svc, |v| desugar_service_value(v, &svc_name))?;
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    })
}

fn desugar_runtime_value(value: &mut Value) -> Result<()> {
    let Some(runtime) = value.as_mapping_mut() else {
        return Ok(());
    };
    if let Some(verify) = runtime.get_mut(string_key("verify")) {
        desugar_with_tag(verify, |v| {
            if let Value::String(raw) = v {
                let policy = raw.trim().to_string();
                let mut map = Mapping::new();
                map.insert(string_key("policy"), Value::String(policy));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn desugar_modules_value(value: &mut Value, field: &str) -> Result<()> {
    if let Value::Sequence(items) = value {
        for (index, item) in items.iter().enumerate() {
            if !matches!(item, Value::String(_)) {
                bail!("{field}[{index}] must be a string");
            }
        }
        let load = std::mem::take(items);
        let mut map = Mapping::new();
        map.insert(string_key("load"), Value::Sequence(load));
        *value = Value::Mapping(map);
    }
    Ok(())
}

fn desugar_top_slurm(value: &mut Value) -> Result<()> {
    let Some(slurm) = value.as_mapping_mut() else {
        return Ok(());
    };
    if let Some(metrics) = slurm.get_mut(string_key("metrics")) {
        desugar_with_tag(metrics, desugar_metrics_value)?;
    }
    if let Some(watchdog) = slurm.get_mut(string_key("watchdog")) {
        desugar_with_tag(watchdog, desugar_watchdog_value)?;
    }
    if let Some(complete_on) = slurm.get_mut(string_key("complete_on")) {
        desugar_with_tag(complete_on, |v| {
            if let Value::String(svc) = v {
                let single = std::mem::take(svc);
                *v = Value::Sequence(vec![Value::String(single)]);
            }
            Ok(())
        })?;
    }
    if let Some(resume) = slurm.get_mut(string_key("resume")) {
        desugar_with_tag(resume, |v| {
            if let Value::String(path) = v {
                let mut map = Mapping::new();
                map.insert(string_key("path"), Value::String(std::mem::take(path)));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    if let Some(notify) = slurm.get_mut(string_key("notify")) {
        desugar_with_tag(notify, |v| {
            if let Value::String(addr) = v {
                let mut map = Mapping::new();
                map.insert(string_key("to"), Value::String(std::mem::take(addr)));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    if let Some(signal) = slurm.get_mut(string_key("signal")) {
        desugar_with_tag(signal, desugar_signal_value)?;
    }
    if let Some(bb) = slurm.get_mut(string_key("burst_buffer")) {
        desugar_with_tag(bb, |v| {
            match v {
                Value::String(line) => {
                    let mut map = Mapping::new();
                    map.insert(
                        string_key("directives"),
                        Value::Sequence(vec![Value::String(std::mem::take(line))]),
                    );
                    *v = Value::Mapping(map);
                }
                Value::Sequence(lines) => {
                    let mut map = Mapping::new();
                    map.insert(
                        string_key("directives"),
                        Value::Sequence(std::mem::take(lines)),
                    );
                    *v = Value::Mapping(map);
                }
                _ => {}
            }
            Ok(())
        })?;
    }
    if let Some(dep) = slurm.get_mut(string_key("dependency")) {
        desugar_with_tag(dep, desugar_dependency_value)?;
    }
    if let Some(artifacts) = slurm.get_mut(string_key("artifacts")) {
        desugar_with_tag(artifacts, |v| {
            if let Some(art_map) = v.as_mapping_mut()
                && let Some(bundles) = art_map.get_mut(string_key("bundles"))
            {
                desugar_with_tag(bundles, |b| {
                    if let Some(b_map) = b.as_mapping_mut() {
                        for (_, bundle_val) in b_map.iter_mut() {
                            desugar_with_tag(bundle_val, |bv| {
                                if let Value::Sequence(paths) = bv {
                                    let mut map = Mapping::new();
                                    map.insert(
                                        string_key("paths"),
                                        Value::Sequence(std::mem::take(paths)),
                                    );
                                    *bv = Value::Mapping(map);
                                }
                                Ok(())
                            })?;
                        }
                    }
                    Ok(())
                })?;
            }
            Ok(())
        })?;
    }
    if let Some(phases) = slurm.get_mut(string_key("phases")) {
        desugar_with_tag(phases, |v| {
            if let Some(seq) = v.as_sequence_mut() {
                for (index, phase_val) in seq.iter_mut().enumerate() {
                    if let Some(phase) = phase_val.as_mapping_mut() {
                        for slot in ["enter", "exit"] {
                            if let Some(trigger) = phase.get_mut(string_key(slot)) {
                                let label = format!("slurm.phases[{index}].{slot}");
                                desugar_with_tag(trigger, |tv| {
                                    desugar_phase_trigger_value(tv, &label)
                                })?;
                            }
                        }
                    }
                }
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn desugar_metrics_value(value: &mut Value) -> Result<()> {
    match value {
        Value::Bool(enabled) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(*enabled));
            *value = Value::Mapping(map);
        }
        Value::String(interval) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(true));
            map.insert(
                string_key("interval"),
                Value::String(std::mem::take(interval)),
            );
            *value = Value::Mapping(map);
        }
        Value::Number(n) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(true));
            map.insert(string_key("interval"), Value::Number(n.clone()));
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_watchdog_value(value: &mut Value) -> Result<()> {
    match value {
        Value::Bool(enabled) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(*enabled));
            *value = Value::Mapping(map);
        }
        Value::String(action) => {
            let mut map = Mapping::new();
            map.insert(string_key("enabled"), Value::Bool(true));
            map.insert(string_key("action"), Value::String(std::mem::take(action)));
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_signal_value(value: &mut Value) -> Result<()> {
    let Value::String(raw) = value else {
        return Ok(());
    };
    let trimmed = raw.trim();
    let (batch_shell, rest) = if let Some(after) = trimmed.strip_prefix("B:") {
        (true, after)
    } else {
        (false, trimmed)
    };
    let Some((name, at_raw)) = rest.split_once('@') else {
        bail!(
            "slurm.signal shorthand '{trimmed}' must use '[B:]<SIGNAL>@<DURATION>' (for example 'USR1@90s' or 'B:USR1@2m')"
        );
    };
    if name.trim().is_empty() || at_raw.trim().is_empty() {
        bail!(
            "slurm.signal shorthand '{trimmed}' must specify both signal name and lead time (for example 'USR1@90s')"
        );
    }
    let mut map = Mapping::new();
    map.insert(string_key("name"), Value::String(name.trim().to_string()));
    let at_trimmed = at_raw.trim();
    if at_trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let secs = at_trimmed
            .parse::<u64>()
            .with_context(|| format!("invalid slurm.signal lead time '{at_trimmed}'"))?;
        map.insert(string_key("at"), Value::Number(secs.into()));
    } else {
        map.insert(string_key("at"), Value::String(at_trimmed.to_string()));
    }
    if batch_shell {
        map.insert(string_key("shell"), Value::String("batch".into()));
    }
    *value = Value::Mapping(map);
    Ok(())
}

fn desugar_dependency_value(value: &mut Value) -> Result<()> {
    match value {
        Value::Number(n) => {
            let mut map = Mapping::new();
            map.insert(string_key("id"), Value::String(n.to_string()));
            map.insert(string_key("condition"), Value::String("afterok".into()));
            *value = Value::Mapping(map);
        }
        Value::String(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                bail!("slurm.dependency shorthand must not be empty");
            }
            let mut map = Mapping::new();
            let mut saw_id = false;
            for part in trimmed.split('+') {
                let token = part.trim();
                if token.is_empty() {
                    bail!("slurm.dependency shorthand '{trimmed}' contains an empty '+' clause");
                }
                if token == "singleton" {
                    map.insert(string_key("singleton"), Value::Bool(true));
                    continue;
                }
                if saw_id {
                    bail!(
                        "slurm.dependency shorthand '{trimmed}' specifies multiple job ids; only one job id (optionally combined with '+singleton') is supported"
                    );
                }
                saw_id = true;
                if let Some((cond, id)) = token.split_once(':') {
                    map.insert(string_key("condition"), Value::String(cond.to_string()));
                    map.insert(string_key("id"), Value::String(id.to_string()));
                } else {
                    map.insert(string_key("id"), Value::String(token.to_string()));
                    map.insert(string_key("condition"), Value::String("afterok".into()));
                }
            }
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_phase_trigger_value(value: &mut Value, field: &str) -> Result<()> {
    let Value::String(raw) = value else {
        return Ok(());
    };
    let trimmed = raw.trim();
    if trimmed == "marker" {
        let mut map = Mapping::new();
        map.insert(string_key("type"), Value::String("marker".into()));
        *value = Value::Mapping(map);
        return Ok(());
    }
    let Some((service, rest)) = trimmed.split_once(':') else {
        bail!(
            "{field} shorthand '{trimmed}' must be 'marker', '<service>:marker', '<service>:started|healthy|exited', or '<service>:log:<pattern>'"
        );
    };
    let mut map = Mapping::new();
    if rest == "marker" {
        map.insert(string_key("type"), Value::String("marker".into()));
        map.insert(string_key("service"), Value::String(service.to_string()));
    } else if matches!(rest, "started" | "healthy" | "ready" | "exited") {
        let on = if rest == "ready" { "healthy" } else { rest };
        map.insert(string_key("type"), Value::String("service".into()));
        map.insert(string_key("service"), Value::String(service.to_string()));
        map.insert(string_key("on"), Value::String(on.to_string()));
    } else if let Some(pattern) = rest.strip_prefix("log:") {
        map.insert(string_key("type"), Value::String("log".into()));
        map.insert(string_key("service"), Value::String(service.to_string()));
        map.insert(string_key("pattern"), Value::String(pattern.to_string()));
    } else {
        bail!(
            "{field} shorthand '{trimmed}' has unrecognized trigger '{rest}'; expected 'marker', 'started', 'healthy', 'exited', or 'log:<pattern>'"
        );
    }
    *value = Value::Mapping(map);
    Ok(())
}

fn desugar_service_value(value: &mut Value, service_name: &str) -> Result<()> {
    let Some(service) = value.as_mapping_mut() else {
        return Ok(());
    };
    if let Some(modules) = service.get_mut(string_key("modules")) {
        let field = format!("service '{service_name}' modules");
        desugar_with_tag(modules, |v| desugar_modules_value(v, &field))?;
    }
    if let Some(prepare) = service.get_mut(string_key("prepare")) {
        desugar_with_tag(prepare, desugar_prepare_value)?;
    }
    if let Some(depends_on) = service.get_mut(string_key("depends_on")) {
        desugar_with_tag(depends_on, desugar_depends_on_value)?;
    }
    if let Some(readiness) = service.get_mut(string_key("readiness")) {
        let field = format!("service '{service_name}' readiness");
        desugar_with_tag(readiness, |v| desugar_readiness_value(v, &field))?;
    }
    if let Some(slurm) = service.get_mut(string_key("slurm")) {
        desugar_with_tag(slurm, |v| desugar_service_slurm(v, service_name))?;
    }
    Ok(())
}

fn desugar_prepare_value(value: &mut Value) -> Result<()> {
    match value {
        Value::String(cmd) => {
            let mut map = Mapping::new();
            map.insert(
                string_key("commands"),
                Value::Sequence(vec![Value::String(std::mem::take(cmd))]),
            );
            *value = Value::Mapping(map);
        }
        Value::Sequence(cmds) => {
            let mut map = Mapping::new();
            map.insert(
                string_key("commands"),
                Value::Sequence(std::mem::take(cmds)),
            );
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_depends_on_value(value: &mut Value) -> Result<()> {
    let Some(map) = value.as_mapping_mut() else {
        return Ok(());
    };
    for (_, cond_val) in map.iter_mut() {
        desugar_with_tag(cond_val, |v| {
            if let Value::String(cond) = v {
                let normalized = match cond.as_str() {
                    "started" => "service_started",
                    "healthy" => "service_healthy",
                    "completed_successfully" => "service_completed_successfully",
                    other => other,
                };
                let mut inner = Mapping::new();
                inner.insert(
                    string_key("condition"),
                    Value::String(normalized.to_string()),
                );
                *v = Value::Mapping(inner);
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn desugar_readiness_value(value: &mut Value, field: &str) -> Result<()> {
    if let Value::Number(num) = value {
        let Some(port) = num.as_u64().and_then(|v| u16::try_from(v).ok()) else {
            bail!("{field} integer port shorthand must be between 1 and 65535");
        };
        let mut map = Mapping::new();
        map.insert(string_key("type"), Value::String("tcp".into()));
        map.insert(string_key("port"), Value::Number(port.into()));
        *value = Value::Mapping(map);
        return Ok(());
    }
    let Value::String(raw) = value else {
        return Ok(());
    };
    let trimmed = raw.trim();
    let mut map = Mapping::new();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        map.insert(string_key("type"), Value::String("http".into()));
        map.insert(string_key("url"), Value::String(trimmed.to_string()));
    } else if let Some(rest) = trimmed.strip_prefix("tcp://") {
        let Some((host, port_str)) = rest.rsplit_once(':') else {
            bail!(
                "{field} shorthand '{trimmed}' must include a port (for example 'tcp://localhost:8080')"
            );
        };
        let port = port_str.parse::<u16>().with_context(|| {
            format!("{field} shorthand '{trimmed}' has invalid TCP port '{port_str}'")
        })?;
        map.insert(string_key("type"), Value::String("tcp".into()));
        if !host.is_empty() {
            map.insert(string_key("host"), Value::String(host.to_string()));
        }
        map.insert(string_key("port"), Value::Number(port.into()));
    } else if let Some(port_str) = trimmed.strip_prefix("tcp:") {
        let port = port_str.parse::<u16>().with_context(|| {
            format!("{field} shorthand '{trimmed}' has invalid TCP port '{port_str}'")
        })?;
        map.insert(string_key("type"), Value::String("tcp".into()));
        map.insert(string_key("port"), Value::Number(port.into()));
    } else if let Some(dur) = trimmed.strip_prefix("sleep:") {
        map.insert(string_key("type"), Value::String("sleep".into()));
        let dur_trimmed = dur.trim();
        if dur_trimmed.bytes().all(|b| b.is_ascii_digit()) && !dur_trimmed.is_empty() {
            let secs = dur_trimmed.parse::<u64>().with_context(|| {
                format!("{field} shorthand '{trimmed}' has invalid sleep duration")
            })?;
            map.insert(string_key("duration"), Value::Number(secs.into()));
        } else {
            map.insert(
                string_key("duration"),
                Value::String(dur_trimmed.to_string()),
            );
        }
    } else if let Some(pattern) = trimmed.strip_prefix("log:") {
        map.insert(string_key("type"), Value::String("log".into()));
        map.insert(string_key("pattern"), Value::String(pattern.to_string()));
    } else if let Some((host, port_str)) = trimmed.rsplit_once(':')
        && !host.is_empty()
        && !host.contains("://")
        && let Ok(port) = port_str.parse::<u16>()
    {
        map.insert(string_key("type"), Value::String("tcp".into()));
        map.insert(string_key("host"), Value::String(host.to_string()));
        map.insert(string_key("port"), Value::Number(port.into()));
    } else {
        bail!(
            "{field} shorthand '{trimmed}' is not recognized; use 'http(s)://...', 'tcp://host:port', 'tcp:<port>', 'sleep:<duration>', 'log:<pattern>', or a mapping"
        );
    }
    *value = Value::Mapping(map);
    Ok(())
}

fn desugar_service_slurm(value: &mut Value, service_name: &str) -> Result<()> {
    let Some(slurm) = value.as_mapping_mut() else {
        return Ok(());
    };
    if let Some(placement) = slurm.get_mut(string_key("placement")) {
        let field = format!("service '{service_name}' slurm.placement");
        desugar_with_tag(placement, |v| desugar_placement_value(v, &field))?;
    }
    if let Some(mpi) = slurm.get_mut(string_key("mpi")) {
        desugar_with_tag(mpi, |v| {
            if let Value::String(mpi_type) = v {
                let mut map = Mapping::new();
                map.insert(string_key("type"), Value::String(std::mem::take(mpi_type)));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    if let Some(fp) = slurm.get_mut(string_key("failure_policy")) {
        let field = format!("service '{service_name}' slurm.failure_policy");
        desugar_with_tag(fp, |v| desugar_failure_policy_value(v, &field))?;
    }
    if let Some(scratch) = slurm.get_mut(string_key("scratch")) {
        desugar_with_tag(scratch, |v| {
            if let Value::Bool(enabled) = v {
                let mut map = Mapping::new();
                map.insert(string_key("enabled"), Value::Bool(*enabled));
                *v = Value::Mapping(map);
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn desugar_placement_value(value: &mut Value, field: &str) -> Result<()> {
    match value {
        Value::Number(n) => {
            let Some(index) = n.as_u64() else {
                bail!("{field} integer shorthand must be a non-negative node index");
            };
            let mut map = Mapping::new();
            map.insert(string_key("node_range"), Value::String(index.to_string()));
            *value = Value::Mapping(map);
        }
        Value::String(raw) => {
            let trimmed = raw.trim();
            let mut map = Mapping::new();
            if let Some(target) = trimmed.strip_prefix("share:") {
                map.insert(string_key("share_with"), Value::String(target.to_string()));
            } else if let Some(cnt_str) = trimmed.strip_prefix("count:") {
                let cnt = cnt_str.parse::<u32>().with_context(|| {
                    format!("{field} count shorthand '{trimmed}' must be a positive integer")
                })?;
                map.insert(string_key("node_count"), Value::Number(cnt.into()));
            } else if let Some(pct_str) = trimmed.strip_suffix('%') {
                let pct = pct_str.parse::<u32>().with_context(|| {
                    format!(
                        "{field} percentage shorthand '{trimmed}' must be an integer percentage"
                    )
                })?;
                map.insert(string_key("node_percent"), Value::Number(pct.into()));
            } else if let Some(range) = trimmed
                .strip_prefix("nodes:")
                .or_else(|| trimmed.strip_prefix("node:"))
            {
                map.insert(string_key("node_range"), Value::String(range.to_string()));
            } else {
                map.insert(string_key("node_range"), Value::String(trimmed.to_string()));
            }
            *value = Value::Mapping(map);
        }
        _ => {}
    }
    Ok(())
}

fn desugar_failure_policy_value(value: &mut Value, field: &str) -> Result<()> {
    let Value::String(raw) = value else {
        return Ok(());
    };
    let trimmed = raw.trim();
    let mut map = Mapping::new();
    match trimmed {
        "fail_job" | "abort" => {
            map.insert(string_key("mode"), Value::String("fail_job".into()));
        }
        "ignore" => {
            map.insert(string_key("mode"), Value::String("ignore".into()));
        }
        "restart" | "restart_on_failure" => {
            map.insert(
                string_key("mode"),
                Value::String("restart_on_failure".into()),
            );
        }
        other => {
            if let Some(count_str) = other.strip_prefix("restart:") {
                let count = count_str.parse::<u32>().with_context(|| {
                    format!(
                        "{field} shorthand '{trimmed}' must use a positive integer after 'restart:'"
                    )
                })?;
                map.insert(
                    string_key("mode"),
                    Value::String("restart_on_failure".into()),
                );
                map.insert(string_key("max_restarts"), Value::Number(count.into()));
            } else {
                bail!(
                    "{field} shorthand '{trimmed}' is not recognized; use 'fail_job', 'ignore', 'restart', 'restart:<count>', or a mapping"
                );
            }
        }
    }
    *value = Value::Mapping(map);
    Ok(())
}
