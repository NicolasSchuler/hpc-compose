use std::fmt::Display;
use std::fmt::Write as _;
use std::path::Path;

use super::annotate::Annotations;
use super::text::shell_quote;
use crate::runtime_plan::RuntimePlan;
use crate::spec::gres_requests_gpu;
use crate::tracked_paths;

fn push_directive(
    out: &mut String,
    ann: &mut Annotations,
    source: &str,
    name: &str,
    value: impl Display,
) {
    ann.field(out, source, |out| {
        writeln!(out, "#SBATCH --{name}={value}").expect("writing to String cannot fail");
    });
}

fn push_raw_directive(out: &mut String, ann: &mut Annotations, source: &str, arg: &str) {
    ann.field(out, source, |out| {
        writeln!(out, "#SBATCH {arg}").expect("writing to String cannot fail");
    });
}

fn push_bare_directive(out: &mut String, ann: &mut Annotations, source: &str, name: &str) {
    ann.field(out, source, |out| {
        writeln!(out, "#SBATCH --{name}").expect("writing to String cannot fail");
    });
}

pub(super) fn render_sbatch_directives(
    out: &mut String,
    ann: &mut Annotations,
    plan: &RuntimePlan,
    runtime_root: Option<&Path>,
) {
    let job_name_source = if plan.slurm.job_name.is_some() {
        "x-slurm.job_name"
    } else {
        "name"
    };
    push_directive(out, ann, job_name_source, "job-name", &plan.name);
    push_directive(
        out,
        ann,
        "x-slurm.nodes",
        "nodes",
        plan.slurm.allocation_nodes(),
    );
    if let Some(ntasks) = plan.slurm.ntasks {
        push_directive(out, ann, "x-slurm.ntasks", "ntasks", ntasks);
    }
    if let Some(ntasks_per_node) = plan.slurm.ntasks_per_node {
        push_directive(
            out,
            ann,
            "x-slurm.ntasks_per_node",
            "ntasks-per-node",
            ntasks_per_node,
        );
    }
    if let Some(partition) = &plan.slurm.partition {
        push_directive(out, ann, "x-slurm.partition", "partition", partition);
    }
    if let Some(account) = &plan.slurm.account {
        push_directive(out, ann, "x-slurm.account", "account", account);
    }
    if let Some(qos) = &plan.slurm.qos {
        push_directive(out, ann, "x-slurm.qos", "qos", qos);
    }
    if let Some(reservation) = &plan.slurm.reservation {
        push_directive(out, ann, "x-slurm.reservation", "reservation", reservation);
    }
    if let Some(licenses) = &plan.slurm.licenses {
        push_directive(out, ann, "x-slurm.licenses", "licenses", licenses);
    }
    if let Some(mail_user) = plan.slurm.notify_email_recipient() {
        push_directive(out, ann, "x-slurm.notify", "mail-user", mail_user);
    }
    if let Some(mail_type) = plan.slurm.notify_mail_type_value() {
        push_directive(out, ann, "x-slurm.notify", "mail-type", mail_type);
    }
    if let Some(time) = &plan.slurm.time {
        push_directive(out, ann, "x-slurm.time", "time", time);
    }
    if let Some(cpus) = plan.slurm.cpus_per_task {
        push_directive(out, ann, "x-slurm.cpus_per_task", "cpus-per-task", cpus);
    }
    if let Some(mem) = &plan.slurm.mem {
        push_directive(out, ann, "x-slurm.mem", "mem", mem);
    }
    if let Some(gres) = &plan.slurm.gres {
        push_directive(out, ann, "x-slurm.gres", "gres", gres);
    }
    if let Some(gpus) = plan.slurm.gpus
        && !plan.slurm.gres.as_deref().is_some_and(gres_requests_gpu)
    {
        push_directive(out, ann, "x-slurm.gpus", "gpus", gpus);
    }
    if let Some(gpus_per_node) = plan.slurm.gpus_per_node {
        push_directive(
            out,
            ann,
            "x-slurm.gpus_per_node",
            "gpus-per-node",
            gpus_per_node,
        );
    }
    if let Some(gpus_per_task) = plan.slurm.gpus_per_task {
        push_directive(
            out,
            ann,
            "x-slurm.gpus_per_task",
            "gpus-per-task",
            gpus_per_task,
        );
    }
    if let Some(cpus_per_gpu) = plan.slurm.cpus_per_gpu {
        push_directive(
            out,
            ann,
            "x-slurm.cpus_per_gpu",
            "cpus-per-gpu",
            cpus_per_gpu,
        );
    }
    if let Some(mem_per_gpu) = &plan.slurm.mem_per_gpu {
        push_directive(out, ann, "x-slurm.mem_per_gpu", "mem-per-gpu", mem_per_gpu);
    }
    if let Some(gpu_bind) = &plan.slurm.gpu_bind {
        push_directive(out, ann, "x-slurm.gpu_bind", "gpu-bind", gpu_bind);
    }
    if let Some(mem_bind) = &plan.slurm.mem_bind {
        push_directive(out, ann, "x-slurm.mem_bind", "mem-bind", mem_bind);
    }
    if let Some(distribution) = &plan.slurm.distribution {
        push_directive(
            out,
            ann,
            "x-slurm.distribution",
            "distribution",
            distribution,
        );
    }
    if let Some(hint) = &plan.slurm.hint {
        push_directive(out, ann, "x-slurm.hint", "hint", hint);
    }
    if let Some(constraint) = &plan.slurm.constraint {
        push_directive(out, ann, "x-slurm.constraint", "constraint", constraint);
    }
    if let Some(output) = &plan.slurm.output {
        push_directive(out, ann, "x-slurm.output", "output", output);
    } else if let Some(runtime_root) = runtime_root {
        // Real submissions only: bake a literal absolute --output under a hidden,
        // job-id-free parent the CLI pre-creates host-side before sbatch (Slurm
        // opens --output before the script body runs). Keep the basename
        // independent of raw job names because %x may contain path separators.
        // Previews (runtime_root == None) keep the Slurm default so committed
        // example renders stay machine-independent.
        let default_output = format!(
            "{}/{}/{}",
            runtime_root.display(),
            tracked_paths::LOGS_DIR_NAME,
            tracked_paths::DEFAULT_BATCH_LOG_FILE_PATTERN
        );
        push_directive(out, ann, "x-slurm.output", "output", &default_output);
    }
    if let Some(error) = &plan.slurm.error {
        push_directive(out, ann, "x-slurm.error", "error", error);
    }
    if let Some(chdir) = &plan.slurm.chdir {
        push_directive(out, ann, "x-slurm.chdir", "chdir", chdir);
    }
    if let Some(array) = &plan.slurm.array {
        push_directive(out, ann, "x-slurm.array", "array", array);
    }
    if let Some(requeue) = plan.slurm.requeue {
        push_bare_directive(
            out,
            ann,
            "x-slurm.requeue",
            if requeue { "requeue" } else { "no-requeue" },
        );
    }
    if let Some(signal_value) = plan.slurm.signal_directive_value() {
        push_directive(out, ann, "x-slurm.signal", "signal", signal_value);
    }
    for arg in &plan.slurm.submit_args {
        push_raw_directive(out, ann, "x-slurm.submit_args", arg);
    }
}

pub(super) fn render_burst_buffer_directives(
    out: &mut String,
    ann: &mut Annotations,
    plan: &RuntimePlan,
) {
    if let Some(burst_buffer) = &plan.slurm.burst_buffer {
        ann.field(out, "x-slurm.burst_buffer", |out| {
            for directive in &burst_buffer.directives {
                out.push_str(directive);
                out.push('\n');
            }
        });
    }
}

pub(super) fn render_slurm_inheritance_preamble(
    out: &mut String,
    ann: &mut Annotations,
    plan: &RuntimePlan,
) {
    if plan.slurm.cpus_per_task.is_some() {
        // Slurm 22.05-23.02 stopped passing the allocation's --cpus-per-task to
        // srun steps (earlier and later releases do); restore the inheritance so
        // services without their own cpus_per_task get the same CPUs everywhere.
        ann.field(out, "x-slurm.cpus_per_task", |out| {
            out.push_str("if [[ -n \"${SLURM_CPUS_PER_TASK:-}\" ]]; then\n");
            out.push_str("  export SRUN_CPUS_PER_TASK=\"$SLURM_CPUS_PER_TASK\"\n");
            out.push_str("fi\n");
        });
    }
    if submit_args_restrict_export(&plan.slurm.submit_args) {
        // sbatch passes a raw --export to every srun step via SLURM_EXPORT_ENV,
        // which would strip the environment this script builds for its steps
        // (AP-A33); the job's own environment still follows --export.
        ann.field(out, "x-slurm.submit_args", |out| {
            out.push_str("export SLURM_EXPORT_ENV=ALL\n");
        });
    }
    if let Some(cpu_bind) = &plan.slurm.cpu_bind {
        // sbatch has no --cpu-bind; srun reads SLURM_CPU_BIND, so every service
        // step inherits the allocation default and a step's own flag wins.
        ann.field(out, "x-slurm.cpu_bind", |out| {
            out.push_str(&format!(
                "export SLURM_CPU_BIND={}\n",
                shell_quote(cpu_bind)
            ));
        });
    }
}

/// Whether a raw `--export` in `submit_args` exports less than the full
/// environment (`NONE`, `NIL`, or a variable list without `ALL`).
fn submit_args_restrict_export(submit_args: &[String]) -> bool {
    crate::spec::raw_options(submit_args, false)
        .iter()
        .any(|option| {
            option.flag == "--export"
                && !option
                    .value
                    .as_deref()
                    .and_then(|value| value.split(',').next())
                    .is_some_and(|first| first.trim().eq_ignore_ascii_case("ALL"))
        })
}
