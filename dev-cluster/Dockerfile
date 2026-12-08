# syntax=docker/dockerfile:1
#
# The image behind every node of the local Slurm dev cluster (login/controller
# and compute; see compose.yaml), with hpc-compose preinstalled, for running
# compose specs against a REAL scheduler on a laptop (no fake-Slurm shim). Build
# context is the repo root so the binary is compiled for the container's
# Linux/arch:
#
#   docker build -f dev-cluster/Dockerfile -t hpc-compose-devcluster .
#
# See dev-cluster/README.md for the full flow and the host-backend caveat.

# --- Stage 1: build hpc-compose for the container target --------------------
# Copy only the crate's build inputs (src + compile-time include/generation
# roots) so edits to dev-cluster/ config don't bust the cargo cache layer.
# The builder stays on Debian bookworm on purpose: the remote-submit suite
# copies this binary out and runs it on the CI host, so it must not link
# against a newer glibc than that host has.
FROM rust:1-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
# Pre-build and cache third-party dependencies in their own Docker layer so
# edits to src/, docs/, examples/, or schema/ do not recompile ~130 crates.
RUN mkdir -p src/bin \
 && printf 'fn main() {}\n' > src/main.rs \
 && printf 'fn main() {}\n' > src/bin/gen-manpages.rs \
 && touch src/lib.rs \
 && cargo build --release --locked --bin hpc-compose \
 && rm -rf src target/release/.fingerprint/hpc-compose-* target/release/deps/hpc_compose* target/release/deps/libhpc_compose* target/release/hpc-compose*
COPY build.rs ./
COPY src ./src
COPY docs/src ./docs/src
COPY docs/plans/2026-07-feature-brainstorm.md ./docs/plans/2026-07-feature-brainstorm.md
COPY examples ./examples
COPY schema ./schema
RUN cargo build --release --locked --bin hpc-compose

# --- Stage 2: Slurm daemons + accounting + hpc-compose ----------------------
FROM ubuntu:26.04@sha256:a8417def3fc37c2d8cf513fe69ef871d415a45a27847779fae461c5047710edd
ENV DEBIAN_FRONTEND=noninteractive
# Pin the Slurm packages for reproducible image builds. slurm-wlm and slurmdbd
# ship from the same source package, so they share one version string.
# To bump: query the current candidate in the base image and update the default:
#   docker run --rm ubuntu:26.04 sh -c 'apt-get update && apt-cache policy slurm-wlm'
# The ubuntu:26.04 archive occasionally supersedes this version (security
# updates); if the pinned build fails with "Version ... not found", either bump
# the ARG or unpin for this build: `--build-arg SLURM_VERSION=` (empty = no pin).
ARG SLURM_VERSION=25.11.2-1ubuntu2
# slurm-wlm: slurmctld/slurmd/client commands. slurmdbd + mariadb-server give
# `sacct` accounting so `up`/`stats` track jobs to a terminal state.
# munge: auth. Extra tools let host-backend example services actually run.
# openssh-server + rsync make the node an SSH-reachable login-node stand-in for
# the remote-submit e2e (host -> ssh/rsync -> this node); ssh-keygen -A
# pre-generates host keys so sshd can start at boot.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      "slurm-wlm${SLURM_VERSION:+=$SLURM_VERSION}" "slurmdbd${SLURM_VERSION:+=$SLURM_VERSION}" munge mariadb-server \
      ca-certificates procps iproute2 tini \
      python3 curl redis-server socat \
      openssh-server rsync \
 && rm -rf /var/lib/apt/lists/* \
 && ssh-keygen -A

# The base image ships an `ubuntu` account with uid 1000. The cluster user is
# created at boot with the uid that owns the mounted project directory (see
# entrypoint.sh), which is 1000 on most single-user Linux hosts.
RUN userdel --remove ubuntu

# One munge key for the whole cluster, created at build time so that the login
# node and both compute nodes, which all start from this image, hold the same
# one. It only authenticates the nodes of this disposable local cluster to each
# other: do not publish the image or reuse the key anywhere else.
RUN mungekey --create --force --keyfile=/etc/munge/munge.key \
 && chown munge:munge /etc/munge/munge.key \
 && chmod 0400 /etc/munge/munge.key

COPY --from=build /src/target/release/hpc-compose /usr/local/bin/hpc-compose
COPY dev-cluster/slurm.conf /etc/slurm/slurm.conf
COPY dev-cluster/cgroup.conf /etc/slurm/cgroup.conf
COPY dev-cluster/job_submit.lua /etc/slurm/job_submit.lua
COPY dev-cluster/gres.conf /etc/slurm/gres.conf
# The simulated nvidia-smi. The entrypoint puts it on PATH only on the node
# that gres.conf gives GPUs to.
COPY dev-cluster/simgpu/nvidia-smi /usr/local/libexec/simgpu/nvidia-smi
# slurmdbd refuses a world-readable config; the entrypoint installs this to
# /etc/slurm/slurmdbd.conf with 0600 perms at boot.
COPY dev-cluster/slurmdbd.conf /etc/slurm/slurmdbd.conf.in
COPY dev-cluster/entrypoint.sh /usr/local/bin/devcluster-entrypoint.sh
# OTP/2FA login simulation toggle for the SSH login-node stand-in, used by the
# one-OTP ControlMaster e2e (scripts/devcluster_otp_e2e.sh). Inert until enabled.
COPY dev-cluster/otp-sim.sh /usr/local/bin/otp-sim
RUN chmod +x /usr/local/bin/devcluster-entrypoint.sh /usr/local/bin/otp-sim \
      /usr/local/libexec/simgpu/nvidia-smi

# tini reaps the daemons started by the entrypoint.
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/devcluster-entrypoint.sh"]
