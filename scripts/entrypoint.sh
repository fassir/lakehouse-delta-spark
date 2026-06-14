#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────
# entrypoint.sh
# Generic entrypoint helper used by custom container images.
# Waits for dependent services, then executes the passed command.
# ─────────────────────────────────────────────────────────────────
set -euo pipefail

# ── Colour helpers ────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
log_info()  { echo -e "${GREEN}[INFO]${NC}  $*"; }
log_warn()  { echo -e "${YELLOW}[WARN]${NC}  $*"; }
log_error() { echo -e "${RED}[ERROR]${NC} $*" >&2; }

# ── Wait for a TCP port to become available ───────────────────────
wait_for() {
    local host="$1" port="$2" timeout="${3:-60}"
    log_info "Waiting for ${host}:${port} (timeout ${timeout}s)..."
    local elapsed=0
    until nc -z "$host" "$port" 2>/dev/null; do
        if [ "$elapsed" -ge "$timeout" ]; then
            log_error "Timed out waiting for ${host}:${port}"
            exit 1
        fi
        sleep 2
        elapsed=$((elapsed + 2))
    done
    log_info "${host}:${port} is available (${elapsed}s)."
}

# ── Wait for PostgreSQL ───────────────────────────────────────────
wait_for_postgres() {
    local host="${POSTGRES_HOST:-postgres}"
    local port="${POSTGRES_PORT:-5432}"
    local user="${POSTGRES_USER:-admin}"
    local db="${POSTGRES_DB:-airflow}"
    local timeout="${POSTGRES_TIMEOUT:-120}"

    log_info "Waiting for PostgreSQL at ${host}:${port}..."
    local elapsed=0
    until pg_isready -h "$host" -p "$port" -U "$user" -d "$db" -q 2>/dev/null; do
        if [ "$elapsed" -ge "$timeout" ]; then
            log_error "Timed out waiting for PostgreSQL."
            exit 1
        fi
        sleep 3
        elapsed=$((elapsed + 3))
    done
    log_info "PostgreSQL is ready (${elapsed}s)."
}

# ── Wait for MinIO S3 API ─────────────────────────────────────────
wait_for_minio() {
    local endpoint="${MINIO_ENDPOINT:-http://minio:9000}"
    local timeout="${MINIO_TIMEOUT:-120}"
    log_info "Waiting for MinIO at ${endpoint}..."
    local elapsed=0
    until curl -sf "${endpoint}/minio/health/ready" > /dev/null 2>&1; do
        if [ "$elapsed" -ge "$timeout" ]; then
            log_error "Timed out waiting for MinIO."
            exit 1
        fi
        sleep 3
        elapsed=$((elapsed + 3))
    done
    log_info "MinIO is ready (${elapsed}s)."
}

# ── Wait for Spark Master ─────────────────────────────────────────
wait_for_spark() {
    local host="${SPARK_MASTER_HOST:-spark-master}"
    local port="${SPARK_MASTER_PORT:-7077}"
    wait_for "$host" "$port" 120
}

# ── Parse flags ───────────────────────────────────────────────────
WAIT_POSTGRES=false
WAIT_MINIO=false
WAIT_SPARK=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --wait-postgres) WAIT_POSTGRES=true; shift ;;
        --wait-minio)    WAIT_MINIO=true;    shift ;;
        --wait-spark)    WAIT_SPARK=true;    shift ;;
        --)              shift; break ;;
        *)               break ;;
    esac
done

[[ "$WAIT_POSTGRES" == "true" ]] && wait_for_postgres
[[ "$WAIT_MINIO"    == "true" ]] && wait_for_minio
[[ "$WAIT_SPARK"    == "true" ]] && wait_for_spark

# ── Execute the provided command ──────────────────────────────────
if [ $# -gt 0 ]; then
    log_info "Executing: $*"
    exec "$@"
else
    log_warn "No command provided — exiting."
fi
