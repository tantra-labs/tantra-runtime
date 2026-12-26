#!/usr/bin/env bash
# Run tantra-runtime-persistence tests against a throwaway PostgreSQL container.
# Usage (repo root): scripts/test-postgres.sh [test_binary ...]
set -euo pipefail

NAME=tantra-pg-test
PORT=55432
PW=tantra_test_pw
DEFAULT_BINS=($(cd crates/tantra-runtime-persistence/tests && ls *_tests.rs | sed "s/_tests.rs$//"))

cleanup() { podman rm -f "$NAME" >/dev/null 2>&1 || true; }

if [ -z "${TANTRA_TEST_DATABASE_URL:-}" ]; then
  trap cleanup EXIT
  cleanup

  podman run -d --rm --name "$NAME" -e POSTGRES_PASSWORD="$PW" \
    -p "127.0.0.1:${PORT}:5432" docker.io/library/postgres:17-alpine >/dev/null

  for _ in $(seq 1 60); do
    if podman exec "$NAME" pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1; then ready=1; break; fi
    sleep 1
  done
  [ "${ready:-0}" = 1 ] || { echo "postgres did not become ready" >&2; exit 1; }
  sleep 2 # the init-time server restarts once; wait for the final one
  until podman exec "$NAME" pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1; do sleep 1; done

  export TANTRA_TEST_DATABASE_URL="postgres://postgres:${PW}@127.0.0.1:${PORT}/postgres"
  podman exec "$NAME" psql -U postgres -tAc 'SELECT version()'
fi

if [ "$#" -gt 0 ]; then BINS=("$@"); else BINS=("${DEFAULT_BINS[@]}"); fi
failed=()
for b in "${BINS[@]}"; do
  case "$b" in *_tests) ;; postgres) b=postgres_tests ;; *) b="${b}_tests" ;; esac
  echo "=== $b ==="
  cargo test -p tantra-runtime-persistence --locked --profile prod --test "$b" || failed+=("$b")
done
if [ "${#failed[@]}" -gt 0 ]; then echo "FAILED: ${failed[*]}" >&2; exit 1; fi
