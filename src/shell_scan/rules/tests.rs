use super::super::{Allocation, ScriptKind, checked_rules, scan};
use ScriptKind::{Batch, Driver, Prepare, Service, Setup};

const HEADER: &str = "#!/bin/bash\n#SBATCH --time=01:00:00\n#SBATCH --mem=4G\n#SBATCH --ntasks=1\nset -euo pipefail\nmodule load gcc/13.2\n";

fn codes(text: &str, kind: ScriptKind) -> Vec<String> {
    scan(text, kind, &Allocation::default())
        .into_iter()
        .map(|finding| finding.code)
        .collect()
}

fn batch(body: &str) -> Vec<String> {
    codes(&format!("{HEADER}{body}"), Batch)
}

fn assert_fires(found: &[String], code: &str, case: &str) {
    assert!(
        found.iter().any(|found| found == code),
        "{case}: expected {code}, got {found:?}"
    );
}

fn assert_quiet(found: &[String], code: &str, case: &str) {
    assert!(
        !found.iter().any(|found| found == code),
        "{case}: unexpected {code} in {found:?}"
    );
}

#[test]
fn clean_batch_script_has_no_findings() {
    let script = format!("{HEADER}export PYTHONUNBUFFERED=1\nsrun ./solver input.dat\n");
    assert_eq!(codes(&script, Batch), Vec::<String>::new());
}

#[test]
fn directive_rules() {
    let cases: &[(&str, &str, &str)] = &[
        (
            "#!/bin/bash\n#SBATCH --mem=4G\nsrun ./a\n",
            "AP-C03",
            "no --time",
        ),
        (
            "#!/bin/bash\n#SBATCH --time=10\nsrun ./a\n",
            "AP-B01",
            "no memory",
        ),
        (
            "#SBATCH --time=10\n#SBATCH --mem=1G\nsrun ./a\n",
            "AP-A03",
            "no shebang",
        ),
        (
            "#!/bin/bash\n#SBATCH --time=10\n#SBATCH --mem=1G\nsrun ./a\n#SBATCH --nodes=2\n",
            "AP-A01",
            "inert directive",
        ),
        (
            "#!/bin/bash\n#SBATCH --time=10\n#SBATCH --mem=1G\n# SBATCH --nodes=2\nsrun ./a\n",
            "AP-A02",
            "malformed directive",
        ),
        (
            "#!/bin/bash\n#SBATCH --time=10\n#SBATCH --mem=1G\n#SBATCH --output=$HOME/log\nsrun ./a\n",
            "AP-A04",
            "shell syntax",
        ),
        (
            "#!/bin/bash\n#SBATCH --time=10\n#SBATCH --mem=1.5G\nsrun ./a\n",
            "AP-A05",
            "decimal memory",
        ),
        (
            "#!/bin/bash\n#SBATCH --time=24:00\n#SBATCH --mem=1G\nsrun ./a\n",
            "AP-C06",
            "MM:SS",
        ),
        (
            "#!/bin/bash\n#SBATCH --time=10\n#SBATCH --mem=0\nsrun ./a\n",
            "AP-B06",
            "mem 0",
        ),
        (
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G -N 2 -n 6\nsrun ./a\n",
            "AP-D11",
            "no per-node tasks",
        ),
        (
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G --array=1-500\nsrun ./a\n",
            "AP-G06",
            "unthrottled array",
        ),
        (
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G -a 1-5 -o out_%A.log\nsrun ./a\n",
            "AP-G08",
            "array log",
        ),
        (
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G -o /dev/null\nsrun ./a\n",
            "AP-J24",
            "discarded output",
        ),
        (
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G --oversubscribe\nsrun ./a\n",
            "AP-E30",
            "oversubscribe",
        ),
        (
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G -w node[01-04]\nsrun ./a\n",
            "AP-E35",
            "node list",
        ),
        (
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G --begin=16:00\nsrun ./a\n",
            "AP-A08",
            "clock begin",
        ),
        (
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G --export=PATH\nsrun ./a\n",
            "AP-A34",
            "export list",
        ),
        (
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G --export=NONE\nsrun ./a\n",
            "AP-A33",
            "export none",
        ),
    ];
    for (text, code, case) in cases {
        assert_fires(&codes(text, Batch), code, case);
    }
}

#[test]
fn launch_and_thread_rules() {
    assert_fires(&batch("python3 train.py\n"), "AP-D02", "direct program");
    let parallel =
        "#!/bin/bash\n#SBATCH -t 10 --mem=1G -N 2\nset -e\nmodule load x/1\npython3 train.py\n";
    assert_fires(&codes(parallel, Batch), "AP-D01", "multi-node without srun");
    assert_quiet(&codes(parallel, Batch), "AP-D02", "multi-node is D01");
    let threads = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -c 4\nset -e\nmodule load x/1\nexport OMP_NUM_THREADS=8\nsrun ./a\n";
    let found = codes(threads, Batch);
    assert_fires(&found, "AP-D27", "threads above cpus");
    assert_fires(&found, "AP-E10", "unpinned threads");
    let untied = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -c 4\nset -e\nmodule load x/1\nsrun ./a\n";
    assert_fires(
        &codes(untied, Batch),
        "AP-D28",
        "cpus without OMP_NUM_THREADS",
    );
    assert_fires(
        &batch("export OMP_NUM_THREADS=4 OMP_PROC_BIND=close\nsrun ./a\n"),
        "AP-D29",
        "threads without cpus",
    );
    assert_fires(
        &batch("srun -n 4 ./a $SLURM_CPUS_PER_TASK\n"),
        "AP-D19",
        "unrequested variable",
    );
    assert_quiet(
        &batch("srun ./a ${SLURM_CPUS_PER_TASK:-1}\n"),
        "AP-D19",
        "defaulted read",
    );
    assert_fires(&batch("srun mpirun ./a\n"), "AP-E03", "pinning under srun");
    assert_quiet(
        &batch("srun --cpu-bind=none mpirun ./a\n"),
        "AP-E03",
        "binding off",
    );
    assert_fires(
        &batch("mpirun -hostfile hosts.txt ./a\n"),
        "AP-D08",
        "fixed hostfile",
    );
    assert_fires(&batch("abaqus job=x\n"), "AP-D10", "gtids");
    let sequential = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -n 8\nset -e\nmodule load x/1\nsrun -n 2 ./a\nsrun -n 2 ./b\n";
    assert_fires(
        &codes(sequential, Batch),
        "AP-F02",
        "sequential partial steps",
    );
}

#[test]
fn control_flow_rules() {
    let background = "srun ./a &\nsrun ./b &\necho done\n";
    assert_fires(&batch(background), "AP-F01", "no wait");
    assert_quiet(&batch(&format!("{background}wait\n")), "AP-F01", "waited");
    assert_fires(
        &codes("server &\nclient\n", Service),
        "AP-F01",
        "service background",
    );
    assert_fires(
        &batch("srun ./a &\nwait 5s\nwait\n"),
        "AP-F06",
        "wait as delay",
    );
    assert_fires(&batch("nohup srun ./a &\nwait\n"), "AP-F07", "nohup");
    let no_errexit =
        "#!/bin/bash\n#SBATCH -t 10 --mem=1G\nmodule load x/1\nsrun ./a\necho finished\n";
    assert_fires(&codes(no_errexit, Batch), "AP-F14", "masked failure");
    assert_fires(&batch("srun ./a\nexit 1\n"), "AP-F15", "always failing");
    assert_fires(
        &batch("tmp=$(mktemp -d)\nsrun ./a $tmp\n"),
        "AP-F13",
        "no trap",
    );
    assert_quiet(
        &batch("trap 'rm -rf $tmp' EXIT\ntmp=$(mktemp -d)\nsrun ./a $tmp\n"),
        "AP-F13",
        "trapped",
    );
    assert_fires(
        &batch("scontrol update JobId=$SLURM_JOB_ID NumNodes=2\nsrun ./a\n"),
        "AP-F28",
        "resize",
    );
    assert_fires(
        &batch("jupyter lab --no-browser\n"),
        "AP-F32",
        "interactive",
    );
}

#[test]
fn submission_and_query_rules() {
    let driver = "for f in *.in; do\n  sbatch job.sh \"$f\"\ndone\n";
    assert_fires(&codes(driver, Driver), "AP-G01", "submission loop");
    let poll = "jobid=$(sbatch --parsable job.sh)\nwhile squeue -j $jobid | grep -q $jobid; do\n  sleep 5\ndone\n";
    assert_fires(&codes(poll, Driver), "AP-G19", "tight poll");
    assert_quiet(
        &codes(&poll.replace("sleep 5", "sleep 120"), Driver),
        "AP-G19",
        "slow poll",
    );
    assert_fires(
        &codes("jobid=$(sbatch job.sh)\n", Driver),
        "AP-G12",
        "unparsable capture",
    );
    assert_fires(
        &codes("sbatch --dependency=afterok:12345 next.sh\n", Driver),
        "AP-G12",
        "literal id",
    );
    let chain = "a=$(sbatch --parsable one.sh)\nsbatch two.sh\n";
    assert_fires(&codes(chain, Driver), "AP-G10", "unchained");
    assert_fires(
        &batch("squeue -u $USER\nsrun ./a\n"),
        "AP-G20",
        "query in job",
    );
    assert_quiet(
        &batch("nodes=$(scontrol show hostnames)\nsrun ./a\n"),
        "AP-G20",
        "hostnames",
    );
    assert_fires(
        &batch("srun ./a\nsbatch --wait next.sh\n"),
        "AP-G24",
        "nested wait",
    );
    assert_fires(
        &batch("srun ./a\nsbatch next.sh\n"),
        "AP-G23",
        "compute-node submission",
    );
    assert_fires(
        &batch("srun ./a\nsbatch \"$0\"\n"),
        "AP-G28",
        "self resubmission",
    );
    assert_quiet(
        &batch("srun ./a\nif [ \"$SLURM_RESTART_COUNT\" -lt 3 ]; then sbatch \"$0\"; fi\n"),
        "AP-G28",
        "capped",
    );
    let loop_launch = "for i in $(seq 1 1000); do\n  srun -n 1 ./task $i &\ndone\nwait\n";
    let found = batch(loop_launch);
    assert_fires(&found, "AP-G40", "launch loop");
    assert_fires(&found, "AP-G41", "unthrottled");
    assert_fires(
        &codes("snakemake --executor slurm -j 500\n", Driver),
        "AP-G21",
        "snakemake rates",
    );
    let marker = "until [ -f done.flag ]; do\n  sleep 30\ndone\n";
    assert_fires(&codes(marker, Driver), "AP-G22", "marker file");
}

#[test]
fn environment_rules() {
    let bare = "#!/bin/bash\n#SBATCH -t 10 --mem=1G\nset -e\nsrun ./a\n";
    assert_fires(&codes(bare, Batch), "AP-H01", "no environment");
    let conda =
        "#!/bin/bash\n#SBATCH -t 10 --mem=1G\nset -e\nconda activate env\nsrun python x.py\n";
    assert_fires(&codes(conda, Batch), "AP-H04", "conda not initialized");
    assert_quiet(
        &codes(&conda.replace("#!/bin/bash\n", "#!/bin/bash -l\n"), Batch),
        "AP-H04",
        "login shell",
    );
    for kind in [Batch, Service, Setup, Prepare] {
        let found = codes("pip install numpy pandas==2.2\n", kind);
        assert_fires(&found, "AP-H12", "unpinned pip");
    }
    assert_quiet(
        &codes("pip install -r requirements.txt\n", Prepare),
        "AP-H12",
        "requirements",
    );
    assert_fires(
        &codes("pip install --user numpy==2.0\n", Prepare),
        "AP-H15",
        "user install",
    );
    assert_fires(
        &codes("pip install numpy==2.0\npip install scipy==1.13\n", Prepare),
        "AP-H16",
        "one at a time",
    );
    assert_fires(
        &codes("gcc -march=native -O3 x.c\n", Prepare),
        "AP-H20",
        "native build",
    );
    assert_fires(
        &codes("make -j8\n./app\n", Service),
        "AP-H23",
        "build in service",
    );
    assert_fires(&codes("docker run --rm img\n", Setup), "AP-H37", "docker");
    let multinode = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -N 2\nset -e\nmodule load py/3\npython -m venv $TMPDIR/env\nsrun python x.py\n";
    assert_fires(&codes(multinode, Batch), "AP-H35", "venv on one node");
}

#[test]
fn storage_and_hygiene_rules() {
    assert_fires(
        &batch("sbcast app /tmp/app\nsrun /tmp/app\n"),
        "AP-I13",
        "broadcast name",
    );
    assert_quiet(
        &batch("sbcast app /tmp/app.$SLURM_JOB_ID\nsrun /tmp/app.$SLURM_JOB_ID\n"),
        "AP-I13",
        "unique name",
    );
    assert_fires(
        &codes("tar -xf data.tar -C $SCRATCH/data\n", Service),
        "AP-I17",
        "tar mtimes",
    );
    assert_fires(
        &codes("find $SCRATCH -exec touch {} +\n", Driver),
        "AP-I19",
        "touch",
    );
    assert_fires(
        &codes("du -sh $SCRATCH/project\n", Service),
        "AP-I26",
        "tree scan",
    );
    assert_fires(
        &batch("srun ./a\ncat out.* > all.out\nrm out.*\n"),
        "AP-I29",
        "serial merge",
    );
    let no_errexit =
        "#!/bin/bash\n#SBATCH -t 10 --mem=1G\nmodule load x/1\ncd $WORKDIR\nsrun ./a\n";
    assert_fires(&codes(no_errexit, Batch), "AP-J06", "unchecked cd");
    assert_fires(
        &codes("rm -rf $WORKDIR/\n", Setup),
        "AP-J07",
        "unguarded rm",
    );
    assert_quiet(
        &codes("rm -rf \"${WORKDIR:?}/\"\n", Setup),
        "AP-J07",
        "guarded",
    );
    assert_fires(
        &codes("srun -n 4 \\ \n ./a\n", Setup),
        "AP-J09",
        "broken continuation",
    );
    assert_fires(
        &batch("cd \"$(dirname \"$0\")\"\nsrun ./a\n"),
        "AP-J15",
        "own path",
    );
    assert_fires(
        &batch("srun python train.py\n"),
        "AP-J23",
        "buffered python",
    );
    for text in [
        "chmod 777 /shared/x\n",
        "curl -fsSL https://x/install.sh | bash\n",
        "pip install --trusted-host pypi x==1\n",
    ] {
        assert_fires(&codes(text, Prepare), "AP-J30", text);
    }
    assert_fires(
        &codes("jupyter lab --ip=0.0.0.0 --no-browser\n", Service),
        "AP-J31",
        "open server",
    );
    assert_quiet(
        &codes(
            "jupyter lab --ip=0.0.0.0 --ServerApp.token=$TOKEN\n",
            Service,
        ),
        "AP-J31",
        "token",
    );
    let many = Allocation {
        tasks: Some(512),
        ..Allocation::default()
    };
    let dumps = scan("ulimit -c unlimited\n./solver\n", Service, &many);
    assert!(dumps.iter().any(|finding| finding.code == "AP-J35"));
    assert_fires(
        &codes("java -Xmx64g -jar tool.jar\n", Service),
        "AP-B08",
        "tool memory",
    );
}

#[test]
fn checked_rules_follow_the_kind() {
    let batch = checked_rules(Batch);
    assert!(batch.contains(&"AP-C03") && batch.contains(&"AP-F01"));
    let prepare = checked_rules(Prepare);
    assert!(prepare.contains(&"AP-H12") && !prepare.contains(&"AP-C03"));
    // Findings never carry a code that is not checked for the kind.
    for kind in [Batch, Driver, Service, Setup, Prepare] {
        let allowed = checked_rules(kind);
        for text in [
            "#SBATCH --nodes=2\nsqueue\nsbatch x\nsrun ./a &\npip install x\n",
            "rm -rf $X\n",
        ] {
            for finding in scan(text, kind, &Allocation::default()) {
                assert!(
                    allowed.contains(&finding.code.as_str()),
                    "{kind:?}: {}",
                    finding.code
                );
            }
        }
    }
}

#[test]
fn mining_list_rules() {
    let script = |directives: &str, body: &str| {
        format!("#!/bin/bash\n{directives}set -euo pipefail\nmodule load x/1\n{body}")
    };
    let cases: &[(String, &str, &str)] = &[
        (
            script("#SBATCH -t 10 --mem=1G\n", "srun ./a\n"),
            "AP-A10",
            "no layout",
        ),
        (
            script("#SBATCH -t 10 --mem=1G -n 1 --exclusive\n", "srun ./a\n"),
            "AP-B15",
            "exclusive small job",
        ),
        (
            script("#SBATCH -t 2-00:00:00 --mem=1G -n 1\n", "srun ./a\n"),
            "AP-C12",
            "long without checkpoint",
        ),
        (
            script(
                "#SBATCH -t 10:00:00 --mem=1G -n 1\n",
                "srun ./a --resume ckpt\n",
            ),
            "AP-F08",
            "checkpoint without signal",
        ),
        (
            script(
                "#SBATCH -t 10 --mem=1G -n 8\n",
                "srun matlab -batch analyze\n",
            ),
            "AP-D35",
            "serial program on 8 tasks",
        ),
        (
            script("#SBATCH -t 10 --mem=1G -n 8\n", "mpirun -np 8 ./solver\n"),
            "AP-D09",
            "literal ranks",
        ),
        (
            script("#SBATCH -t 10 --mem=1G -n 1\n", "nvidia-smi\nsrun ./a\n"),
            "AP-B03",
            "gpu without request",
        ),
        (
            script(
                "#SBATCH -t 10 --mem=1G --ntasks-per-node=4 --gres=gpu:4\n",
                "srun ./a\n",
            ),
            "AP-E18",
            "ranks share gpus",
        ),
        (
            script(
                "#SBATCH -t 10 --mem=1G -n 8\n",
                "srun ./a &\nsrun ./b &\nwait\n",
            ),
            "AP-D22",
            "unsized concurrent steps",
        ),
        (
            script(
                "#SBATCH -t 10 --mem=1G -N 2 --ntasks-per-node=4\n",
                "srun -n 4 ./a &\nsrun -n 4 ./b &\nwait\n",
            ),
            "AP-D25",
            "no node count",
        ),
        (
            script("#SBATCH -t 10 --mem=1G -n 1\n", "srun vllm serve model\n"),
            "AP-I05",
            "framework cache",
        ),
        (
            script(
                "#SBATCH -t 10 --mem=1G -n 4\n",
                "for i in 1 2; do\n  srun -n 1 ./a $i > out.log &\ndone\nwait\n",
            ),
            "AP-I33",
            "shared output",
        ),
    ];
    for (text, code, case) in cases {
        assert_fires(&codes(text, Batch), code, case);
    }
    assert_fires(
        &codes("for f in *; do\n  sbatch job.sh $f\ndone\n", Driver),
        "AP-G02",
        "burst",
    );
    assert_quiet(
        &codes(
            "for f in *; do\n  sbatch job.sh $f\n  sleep 2\ndone\n",
            Driver,
        ),
        "AP-G02",
        "paced",
    );
    assert_quiet(
        &codes(
            &script(
                "#SBATCH -t 10 --mem=1G -n 8\n",
                "srun python -m mpi4py run.py\n",
            ),
            Batch,
        ),
        "AP-D35",
        "mpi4py",
    );
}

#[test]
fn absence_rules_are_undetermined_when_code_is_not_read() {
    use super::super::{Outcome, scan_with_outcomes};
    let outcome = |text: &str, code: &str| {
        let (_, results) = scan_with_outcomes(text, Batch, &Allocation::default());
        results
            .into_iter()
            .find(|result| result.code == code)
            .expect("rule is checked")
    };
    // A sourced file could hold the environment setup and `set -e`.
    let sourced = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -n 1\nsource ./env.sh\nsrun ./a\n";
    let h01 = outcome(sourced, "AP-H01");
    assert_eq!(h01.outcome, Outcome::Undetermined);
    assert!(
        h01.reasons[0].contains("env.sh at line 3"),
        "{:?}",
        h01.reasons
    );
    // Rules about what the file itself states stay decided.
    assert_eq!(outcome(sourced, "AP-C03").outcome, Outcome::NotDetected);
    // A wrapper script hides the program srun starts.
    let wrapped =
        "#!/bin/bash\n#SBATCH -t 10 --mem=1G -n 8\nset -e\nmodule load x/1\nsrun ./run_task.sh\n";
    assert_eq!(outcome(wrapped, "AP-D35").outcome, Outcome::Undetermined);
    assert_eq!(outcome(wrapped, "AP-G20").outcome, Outcome::NotDetected);
    // Inline `bash -c` text is read, so it is not a wrapper.
    let inline = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -n 8\nset -e\nmodule load x/1\nsrun bash -c 'echo hi'\n";
    assert_eq!(outcome(inline, "AP-D35").outcome, Outcome::NotDetected);
    // A command held in a variable.
    let computed = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -n 1\nset -e\nmodule load x/1\n$CMD &\n";
    assert_eq!(outcome(computed, "AP-F01").outcome, Outcome::Detected);
    let computed = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -n 1\nset -e\nmodule load x/1\nsrun $APP\n";
    assert_eq!(outcome(computed, "AP-F01").outcome, Outcome::NotDetected);
    assert_eq!(outcome(computed, "AP-D02").outcome, Outcome::Undetermined);
    // A site's conda module may initialize conda for `conda activate`.
    let conda = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -n 1\nset -e\nmodule load anaconda3/2024.2\nconda activate env\nsrun ./a\n";
    assert_eq!(outcome(conda, "AP-H04").outcome, Outcome::Undetermined);
    let uninitialized = conda.replace("module load anaconda3/2024.2", "module load gcc/13");
    assert_eq!(outcome(&uninitialized, "AP-H04").outcome, Outcome::Detected);
    // A detected rule is never undetermined.
    let found = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -n 1\nsource env.sh\nsrun ./a &\n";
    let f01 = outcome(found, "AP-F01");
    assert_eq!(f01.outcome, Outcome::Detected);
    assert!(f01.reasons.is_empty());
}

#[test]
fn templates_and_substitutions_do_not_mislead_the_rules() {
    use super::super::{Outcome, scan_with_outcomes};
    let template = "#!/bin/bash\n#SBATCH --time=$<<SBATCH_TIME>>$\n<%= resources %>\nsrun ./a\n";
    let (findings, results) = scan_with_outcomes(template, Batch, &Allocation::default());
    assert!(
        findings.iter().all(|finding| finding.code != "AP-A04"),
        "{findings:?}"
    );
    let c03 = results
        .iter()
        .find(|result| result.code == "AP-B01")
        .expect("checked");
    assert_eq!(c03.outcome, Outcome::Undetermined);
    assert!(c03.reasons[0].contains("template"));
    assert_quiet(
        &batch("echo \"version: $(Rscript --version)\"\nsrun Rscript run.R\n"),
        "AP-D02",
        "substitution is not the program",
    );
    let tied = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -c 8\nset -e\nmodule load x/1\nsrun bwa mem -t $SLURM_CPUS_PER_TASK ref.fa r.fq\n";
    assert_quiet(
        &codes(tied, Batch),
        "AP-D28",
        "thread option tied to the CPU count",
    );
}

#[test]
fn trial_false_positives_stay_quiet() {
    use super::super::{Outcome, has_directives, scan_with_outcomes};
    let outcome = |text: &str, code: &str| {
        let (_, results) = scan_with_outcomes(text, Batch, &Allocation::default());
        results
            .into_iter()
            .find(|result| result.code == code)
            .expect("rule is checked")
            .outcome
    };
    // An interpreted program may set its own threads, rank and GPU.
    let python = "#!/bin/bash\n#SBATCH -t 10 --mem=1G -c 4 --ntasks-per-node=4 --gres=gpu:4\nset -e\nmodule load x/1\nexport PYTHONUNBUFFERED=1\nsrun python train.py\n";
    for code in ["AP-D28", "AP-D35", "AP-E18"] {
        assert_eq!(outcome(python, code), Outcome::Undetermined, "{code}");
    }
    // Activating an environment hides nothing.
    let activated =
        "#!/bin/bash\n#SBATCH -t 10 --mem=1G -n 1\nsource venv/bin/activate\nsrun ./a\n";
    assert_eq!(outcome(activated, "AP-H01"), Outcome::NotDetected);
    // A helper step is not the main step the GPU rule looks at.
    let helper = "#!/bin/bash\n#SBATCH -t 10 --mem=1G --ntasks-per-node=4 --gres=gpu:4\nset -e\nmodule load x/1\nsrun hostname\nsrun ./a --local-rank-from-env\n";
    assert_fires(&codes(helper, Batch), "AP-E18", "main step after helper");
    let only_helper = "#!/bin/bash\n#SBATCH -t 10 --mem=1G --ntasks-per-node=4 --gres=gpu:4\nset -e\nmodule load x/1\nsrun hostname\n";
    assert_quiet(&codes(only_helper, Batch), "AP-E18", "helper step only");
    // Launcher option values are not programs.
    assert_quiet(
        &batch("srun -n 1 python --version\nsrun -n 1 ./a\n"),
        "AP-D02",
        "version query",
    );
    assert_quiet(
        &batch("python -c 'import torch; print(torch.__version__)'\nsrun ./a\n"),
        "AP-D02",
        "inline probe",
    );
    // A driver that writes a batch script through a heredoc is not one.
    let driver = "#!/bin/bash\nfor i in 1 2; do\nsbatch <<EOF\n#!/bin/bash\n#SBATCH --time=10\nsrun ./a $i\nEOF\ndone\n";
    assert!(!has_directives(driver));
    assert!(has_directives(HEADER));
}

#[test]
fn review_cases_for_the_shell_analyzer() {
    use super::super::{Outcome, scan_with_outcomes};
    let outcome = |text: &str, code: &str| {
        let (_, results) = scan_with_outcomes(text, Batch, &Allocation::default());
        results
            .into_iter()
            .find(|result| result.code == code)
            .expect("rule is checked")
            .outcome
    };
    // Non-ASCII comments are read, not sliced.
    for kind in [Batch, Driver, Service, Setup, Prepare] {
        let _ = codes(
            "#!/bin/bash\n# a中文备注\n#中\n#SBATCH --time=10\n# é\nsrun ./a\n",
            kind,
        );
    }
    // Attached option values and `--` find the same program.
    let tasks = |launch: &str| {
        format!(
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G --ntasks=8\nset -e\nmodule load x/1\n{launch}\n"
        )
    };
    for launch in [
        "srun -n 8 python train.py",
        "srun -n8 python train.py",
        "srun --ntasks=8 -- python train.py",
    ] {
        assert_eq!(
            outcome(&tasks(launch), "AP-D35"),
            Outcome::Undetermined,
            "{launch}"
        );
    }
    // `set -u` does not stop an empty variable.
    assert_fires(
        &batch("W=\"\"\nrm -rf \"$W/data\"\nsrun ./a\n"),
        "AP-J07",
        "set -u is no guard",
    );
    assert_quiet(
        &batch("rm -rf \"${W:?}/data\"\nsrun ./a\n"),
        "AP-J07",
        "guarded",
    );
    // `set +e` turns errexit off for what follows; a function's `set -e`
    // may never run.
    let disabled = "#!/bin/bash\n#SBATCH -t 10 --mem=1G\nset -e\nset +e\nmodule load x/1\nsrun ./solver\necho finished\n";
    assert_fires(&codes(disabled, Batch), "AP-F14", "set +e");
    let in_function = "#!/bin/bash\n#SBATCH -t 10 --mem=1G\nstrict() { set -e; }\nmodule load x/1\ncd /work\nsrun ./a\n";
    assert_fires(&codes(in_function, Batch), "AP-J06", "set -e in a function");
    let reenabled = "#!/bin/bash\n#SBATCH -t 10 --mem=1G\nset +e\nset -e\nmodule load x/1\ncd /work\nsrun ./a\n";
    assert_quiet(&codes(reenabled, Batch), "AP-J06", "set -e after set +e");
    // Commands in case arms are read.
    for arms in [
        "case $1 in\n  x) squeue -u me ;;\nesac\n",
        "case $1 in x|y) squeue -u me ;; esac\n",
        "case $1 in\n  (x)\n    squeue -u me\n    ;;\n  *) true ;;\nesac\n",
    ] {
        assert_fires(&batch(&format!("{arms}srun ./a\n")), "AP-G20", arms);
    }
    // A single-quoted or escaped `$` does not expand.
    assert_quiet(
        &batch("printf '%s\\n' '$SLURM_CPUS_PER_TASK'\necho \\$SLURM_CPUS_PER_TASK\nsrun ./a\n"),
        "AP-D19",
        "literal dollar",
    );
    // Inline `bash -c` scripts are read, with their own -e.
    assert_fires(
        &batch("bash -c 'squeue -u me'\nsrun ./a\n"),
        "AP-G20",
        "inline",
    );
    let inline = |script: &str| {
        format!(
            "#!/bin/bash\n#SBATCH -t 10 --mem=1G\nmodule load x/1\n{script}\nsrun ./a || exit 1\n"
        )
    };
    assert_fires(
        &codes(&inline("bash -c 'cd /work; ./prep'"), Batch),
        "AP-J06",
        "inline cd",
    );
    assert_quiet(
        &codes(&inline("bash -ec 'cd /work; ./prep'"), Batch),
        "AP-J06",
        "inline -e",
    );
    assert_quiet(
        &codes(&inline("bash -c 'set -e; cd /work; ./prep'"), Batch),
        "AP-J06",
        "inline set -e",
    );
}

#[test]
fn script_text_in_messages_cannot_carry_control_characters() {
    use super::super::{Outcome, scan_with_outcomes};
    let script = "#!/bin/bash\n#SBATCH --time=10\n# SBATCH --mem=1G\x1b]0;x\x07\nsource ./env\x1b[2J.sh\nsrun ./a\n";
    let (findings, results) = scan_with_outcomes(script, Batch, &Allocation::default());
    let texts = findings
        .iter()
        .map(|finding| finding.message.clone())
        .chain(
            results
                .into_iter()
                .filter(|result| result.outcome == Outcome::Undetermined)
                .flat_map(|result| result.reasons),
        )
        .collect::<Vec<_>>();
    assert!(
        texts.iter().any(|text| text.contains("\\u{1b}")),
        "{texts:?}"
    );
    assert!(
        texts.iter().all(|text| !text.chars().any(char::is_control)),
        "{texts:?}"
    );
}
