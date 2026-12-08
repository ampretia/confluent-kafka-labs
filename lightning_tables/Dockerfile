# Lightning Tables heat race (Rust) — interactive dev container.
#
# Ships the Rust toolchain with a prebuilt release of rust/feed and rust/watch,
# the `just` task runner and justfile, an OpenSSH server, and zsh + oh-my-zsh,
# so you can ssh in and run `just feed` / `just watch` / `just query ...`.
#
# Build (native):
#   docker build -t heatrace .
#
# Cross-build for arm64 (works from any host via QEMU; everything in this image
# is apt/git/cargo-sourced, no architecture-specific downloads):
#   docker buildx build --platform linux/arm64 -t heatrace:arm64 --load .
#
# Run:
#   docker run -d --name heatrace -p 2222:22 -p 8080:8080 heatrace
#
# Ssh in (default user `racer`, password `heat-race`):
#   ssh -p 2222 racer@localhost
#
# Override the default password at run time with -e SSH_PASSWORD=..., or inject
# a key with -e SSH_PUBLIC_KEY='ssh-ed25519 AAAA... me@host'.
#
# /app/.env starts as a copy of .env.example (placeholders, no secrets are
# baked into the image): fill it in inside the container, or bind-mount your
# real one with -v "$PWD/.env:/app/.env".

# Multi-arch base (linux/amd64 + linux/arm64); cargo is kept in the final image
# because the justfile's feed/watch recipes run `cargo run`.
FROM rust:1-bookworm

ARG DEBIAN_FRONTEND=noninteractive

# System packages: sshd, zsh, build deps for librdkafka/OpenSSL (rdkafka's
# cmake-build + reqwest's native-tls), and the utilities the justfile recipes
# use (curl/jq/python3/column for query, show-tables, up/down).
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      openssh-server \
      zsh \
      sudo \
      git \
      curl \
      jq \
      python3 \
      tmux \
      bsdextrautils \
      cmake \
      pkg-config \
      libssl-dev \
 && rm -rf /var/lib/apt/lists/*

# just, compiled from source with cargo: architecture-independent, so arm64
# cross builds work without any per-arch binary downloads. Also linked into
# /usr/local/bin so it is on PATH for non-login shells (plain `ssh host just ...`).
# Version pinned for reproducible image builds.
RUN cargo install just --locked --version 1.59.0 \
  && ln -s /usr/local/cargo/bin/just /usr/local/bin/just

# Rust/zsh completions (oh-my-zsh no longer ships a cargo plugin).
RUN rustup completions zsh cargo > /usr/local/share/zsh/site-functions/_cargo \
 && rustup completions zsh rustup > /usr/local/share/zsh/site-functions/_rustup

# oh-my-zsh as a shared (read-only) checkout for all users.
RUN git clone --depth=1 https://github.com/ohmyzsh/ohmyzsh /opt/ohmyzsh \
 && rm -rf /opt/ohmyzsh/.git

# Container config: skel zshrc (copied into new homes), login banner, sshd
# drop-in, PATH for login shells, entrypoint.
COPY docker/zshrc /etc/skel/.zshrc
COPY docker/motd /etc/motd
COPY docker/entrypoint.sh /usr/local/bin/heatrace-entrypoint
RUN chmod 0755 /usr/local/bin/heatrace-entrypoint \
 && chmod 0644 /etc/skel/.zshrc /etc/motd \
 && (grep -qx '^/usr/bin/zsh$' /etc/shells || echo /usr/bin/zsh >> /etc/shells)

# Rust toolchain env for every shell: /etc/zsh/zshenv is sourced by ALL zsh
# invocations (Debian's global zshenv; including non-interactive
# `ssh host just feed`), /etc/profile.d covers bash login shells, and the base
# image ENV covers docker exec.
RUN printf '%s\n' \
      'export RUSTUP_HOME="${RUSTUP_HOME:-/usr/local/rustup}"' \
      'export CARGO_HOME="${CARGO_HOME:-/usr/local/cargo}"' \
      'export PATH="/usr/local/cargo/bin:$PATH"' \
      >> /etc/zsh/zshenv \
 && printf '%s\n' \
      'export RUSTUP_HOME="${RUSTUP_HOME:-/usr/local/rustup}"' \
      'export CARGO_HOME="${CARGO_HOME:-/usr/local/cargo}"' \
      'export PATH="/usr/local/cargo/bin:$PATH"' \
      > /etc/profile.d/cargo.sh

# sshd drop-in: no root login, password auth for the racer user.
RUN printf '%s\n' \
      'PermitRootLogin no' \
      'PasswordAuthentication yes' \
      'KbdInteractiveAuthentication no' \
      'X11Forwarding no' \
      > /etc/ssh/sshd_config.d/10-heatrace.conf

# SSH user (passwordless sudo for convenience), and give it the shared CARGO_HOME
# so `cargo run`/`cargo build` can write the registry cache.
RUN useradd -m -s /usr/bin/zsh racer \
 && echo "racer:heat-race" | chpasswd \
 && usermod -aG sudo racer \
 && printf 'racer ALL=(ALL) NOPASSWD: ALL\n' > /etc/sudoers.d/racer \
 && chmod 0440 /etc/sudoers.d/racer \
 && install -m 0644 /etc/skel/.zshrc /root/.zshrc \
 && chown -R racer:racer /usr/local/cargo

# Project: prebuild the release binaries so `just feed` / `just watch` start
# instantly (the justfile recipes call `cargo run --release`).
USER racer
WORKDIR /app

# Dependencies first (cached across source-only edits).
COPY --chown=racer:racer rust/Cargo.toml rust/Cargo.lock ./rust/
RUN mkdir -p rust/src/bin \
 && : > rust/src/lib.rs \
 && printf 'fn main() {}\n' > rust/src/bin/feed.rs \
 && printf 'fn main() {}\n' > rust/src/bin/watch.rs \
 && cargo build --release --manifest-path rust/Cargo.toml

# Real sources; touch so cargo's mtime fingerprints pick them up over the dummies.
COPY --chown=racer:racer rust/src ./rust/src
RUN find rust/src -name '*.rs' -exec touch {} + \
 && cargo build --release --manifest-path rust/Cargo.toml

# Task runner inputs. .env is regenerated from the example so no secrets from
# the build context ever enter the image (see .dockerignore).
COPY --chown=racer:racer justfile heat_sensors-value.avsc README.md .env.example ./
RUN cp .env.example .env

USER root
EXPOSE 22
ENTRYPOINT ["/usr/local/bin/heatrace-entrypoint"]
CMD ["sshd"]
