#!/usr/bin/env bash
# Container entrypoint: prepare sshd, then run it in the foreground.
# Any other command (e.g. `docker run heatrace bash`) replaces sshd entirely.
set -euo pipefail

prepare_sshd() {
  mkdir -p /run/sshd
  # Fresh host keys per container: no private keys baked into image layers.
  ssh-keygen -A >/dev/null

  # Runtime password override (build-arg default is `heat-race`).
  if [ -n "${SSH_PASSWORD:-}" ]; then
    echo "racer:${SSH_PASSWORD}" | chpasswd
  fi

  # Optional public key injection, e.g.
  #   docker run -e SSH_PUBLIC_KEY="$(cat ~/.ssh/id_ed25519.pub)" ...
  if [ -n "${SSH_PUBLIC_KEY:-}" ]; then
    install -d -m 0700 -o racer -g racer /home/racer/.ssh
    printf '%s\n' "${SSH_PUBLIC_KEY}" > /home/racer/.ssh/authorized_keys
    chown racer:racer /home/racer/.ssh/authorized_keys
    chmod 0600 /home/racer/.ssh/authorized_keys
  fi
}

if [ "${1:-sshd}" = "sshd" ]; then
  prepare_sshd
  exec /usr/sbin/sshd -D -e
fi

exec "$@"
