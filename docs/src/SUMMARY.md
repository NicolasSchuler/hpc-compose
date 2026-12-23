# Summary

# Get started

- [Overview](README.md)
- [Why hpc-compose](why-hpc-compose.md)
- [Slurm and container basics](slurm-container-basics.md)
- [Install the CLI](installation.md)
- [Preview a job offline](offline-preview.md)
- [Your first cluster job](quickstart.md)
- [Supported platforms](support-matrix.md)

# Write a job

- [Plan your workflow](task-guide.md)
- [Choose a runtime](runtime-backends.md)
- [Choose an example](examples.md)
  - [Full example files](example-source.md)
- [Move from an sbatch script](sbatch-migration.md)
- [Adapt Docker Compose](docker-compose-migration.md)
- [Use secrets](secrets.md)
- [Continuous integration](ci-integration.md)

# Run and monitor

- [Submit a job](runbook.md)
  - [Production checklist](production-readiness.md)
- [Work interactively](interactive.md)
- [Submit remotely](remote-submission.md)
- [Start a notebook or IDE](notebook.md)
- [Watch services and logs](watch.md)
  - [Menu bar and status line](menu-bar-companion.md)
- [Read the run receipt](run-receipt.md)
- [Compare runs](compare-runs.md)
- [Export results](export-results.md)

# Fix and maintain

- [Troubleshoot a run](troubleshooting.md)
  - [Walkthrough: debug a failed job](failure-recovery.md)
- [Save and resume](artifacts-and-resume.md)
- [Manage storage](cache-management.md)
  - [Cluster workspaces](workspaces.md)

# Reference

- [CLI commands](cli-reference.md)
  - [Commands by task](command-families.md)
  - [JSON output](json-output-stability.md)
- [YAML fields](spec-reference.md)
  - [Spec grammar and pipeline](spec-grammar.md)
  - [Lint rules](lint-rules.md)
- [Monitoring and reports](runtime-observability.md)
  - [Telemetry methodology](telemetry-methodology.md)
- [Exit codes](exit-codes.md)
- [Files and directories](files-and-directories.md)
- [Glossary](glossary.md)
- [FAQ](faq.md)

# Learn more

- [How it works](execution-model.md)
  - [Supported Slurm features](slurm-capability-scope.md)
- [Cluster guides](cluster-profiles.md)
  - [HAICORE at KIT](haicore-guide.md)
- [Use an AI assistant](ai-agent-setup.md)
  - [Command safety](agent-command-safety.md)
- [Develop locally](development-workflow.md)
  - [Local Slurm cluster](local-slurm-dev-cluster.md)
- [Brand assets](brand-assets.md)

# For contributors

- [Architecture](architecture.md)
- [Extending hpc-compose](contributing/extending.md)
- [Roadmap](roadmap.md)
- [Feature status and backlog](backlog.md)

<!-- Unlisted on purpose: [Page not found](404.md) is built through output.html.input-404. -->
