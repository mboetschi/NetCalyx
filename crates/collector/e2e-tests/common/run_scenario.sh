#!/usr/bin/env bash
# Copyright (C) 2026-present The NetCalyx Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
# implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# Parse the scenario argument.
if (($# > 1)); then
  echo "Usage: $0 [SCENARIO_DIRECTORY]" >&2
  exit 2
fi

e2e_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
root=$(cd "$e2e_dir/../../.." && pwd)

# Without an argument, run all scenarios sequentially (they share host ports).
if (($# == 0)); then
  total=0
  failed=()
  for dir in "$e2e_dir"/scenarios/*/; do
    total=$((total + 1))
    status=0
    bash "${BASH_SOURCE[0]}" "$dir" || status=$?
    # Stop everything when the user presses Ctrl+C.
    if ((status == 130 || status == 143)); then
      exit "$status"
    elif ((status != 0)); then
      failed+=("$(basename "$dir")")
    fi
  done
  if ((${#failed[@]} > 0)); then
    echo "${#failed[@]} of $total scenarios failed: ${failed[*]}" >&2
    exit 1
  fi
  echo "All $total scenarios passed"
  exit 0
fi

# With an argument, run that single scenario.
scenario_dir=$(cd "$1" && pwd)
scenario=${scenario_dir##*/}
set -a
source "$e2e_dir/common/endpoints.env"
set +a

for command in docker cargo envsubst nl6-e2e ssh-keygen yq; do
  if ! command -v "$command" > /dev/null; then
    echo "$command is required (see the requirements in the e2e README)" >&2
    exit 1
  fi
done
if yq --version 2>&1 | grep -q mikefarah; then
  echo "yq must be the jq-wrapper version, not mikefarah/yq" >&2
  exit 1
fi

# The runner reads nl6's journal, so it must be of the same release as the
# nl6 image. A custom NL6_IMAGE is the caller's responsibility.
if [[ -z "${NL6_IMAGE:-}" ]]; then
  export NL6_IMAGE="ghcr.io/labmonkeys-space/nl6:${E2E_NL6_VERSION:?}"
  runner_version=$(nl6-e2e -version)
  if [[ "$runner_version" != "$E2E_NL6_VERSION" ]]; then
    echo "nl6-e2e is $runner_version, but endpoints.env asks for nl6 $E2E_NL6_VERSION" >&2
    exit 1
  fi
fi

setup_file="$scenario_dir/setup.yml"
scenario_type=$(yq -r '.type // error("setup.type is required")' "$setup_file")
admin_api=$(yq -r '.admin_api // false' "$setup_file")
if [[ "$admin_api" != true && "$admin_api" != false ]]; then
  echo "setup.admin_api must be true or false" >&2
  exit 1
fi
if [[ "$admin_api" == true ]] && ! command -v openssl > /dev/null; then
  echo "openssl is required for scenarios with admin_api (see the requirements in the e2e README)" >&2
  exit 1
fi

case "$scenario_type" in
  yang-push)
    description=$(yq -r '.description // error("setup.description is required")' "$setup_file")
    ;;
  *)
    echo "Unsupported setup type: $scenario_type" >&2
    exit 1
    ;;
esac

echo "Scenario: $description"
# Build the test framework from the workspace root.
cd "$root"
cargo build --locked -p netcalyx-e2e --bin netcalyx-e2e-test-framework

# Prepare temporary files and configure the Compose stack.
mkdir -p "$e2e_dir/.tmp"
temp_dir=$(mktemp -d "$e2e_dir/.tmp/run.XXXXXXXX")
export NETCALYX_CONFIG="$temp_dir/netcalyx.yaml"
export KEYS_DIR="$temp_dir"
export ADMIN_DIR="$temp_dir/admin"
export COMPOSE_PROJECT_NAME="netcalyx-e2e-$$"
export E2E_COLLECTOR_STARTED_FILE="$temp_dir/collector-started"
log_dir=${E2E_LOG_DIR:-"$e2e_dir/logs"}
stack_attempted=false

compose() {
  docker compose --env-file "$e2e_dir/common/endpoints.env" "$@"
}

# Clean up on exit.
cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [[ "$stack_attempted" == true ]]; then
    if ! compose logs --no-color --timestamps > "$temp_dir/compose.log"; then
      echo "Failed to collect Compose logs" >&2
      status=1
    fi
    echo "Cleaning up Compose stack"
    if ! compose down -v; then
      echo "Failed to remove Compose stack $COMPOSE_PROJECT_NAME" >&2
      status=1
    fi
    if ((status != 0)); then
      if ! mkdir -p "$log_dir" || ! cp "$temp_dir/compose.log" "$log_dir/$scenario.log"; then
        echo "Failed to save Compose logs" >&2
        status=1
      fi
    fi
  fi
  if ! rm -rf -- "$temp_dir"; then
    echo "Failed to remove temporary files in $temp_dir" >&2
    status=1
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Placeholders that scenarios may use in netcalyx_config.yaml.
envsubst_vars='${E2E_LISTENER_IP} ${E2E_LISTENER_PORT} ${E2E_TOPIC} ${E2E_REGISTRY_PORT} ${E2E_KAFKA_PORT}'

# Create a throwaway token and self-signed certificate for the admin API.
setup_admin_api() {
  export E2E_ADMIN_TOKEN
  E2E_ADMIN_TOKEN=$(openssl rand -hex 32)
  export E2E_ADMIN_CA_CERT="$ADMIN_DIR/cert.pem"
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -pkeyopt ec_param_enc:named_curve -nodes -days 1 \
    -config <(printf '[req]\ndistinguished_name=dn\n[dn]\n') \
    -keyout "$ADMIN_DIR/key.pem" -out "$E2E_ADMIN_CA_CERT" \
    -subj "/CN=NetCalyx E2E" \
    -addext "subjectAltName=IP:${E2E_HOST_IP}" \
    -addext "extendedKeyUsage=serverAuth" 2> /dev/null
  # Allow the netcalyx user in Docker to read the key.
  chmod 644 "$ADMIN_DIR/key.pem"
  envsubst_vars+=' ${E2E_ADMIN_PORT} ${E2E_ADMIN_TOKEN}'
}

mkdir "$ADMIN_DIR"
if [[ "$admin_api" == true ]]; then
  setup_admin_api
fi

# Render shared endpoint settings into the collector configuration.
envsubst "$envsubst_vars" < "$scenario_dir/netcalyx_config.yaml" > "$NETCALYX_CONFIG"
chmod 644 "$NETCALYX_CONFIG"
if grep -Fq '${E2E_' "$NETCALYX_CONFIG"; then
  echo "Unrecognized E2E variable in $scenario_dir/netcalyx_config.yaml" >&2
  exit 1
fi

case "$scenario_type" in
  yang-push)
    export COMPOSE_FILE="$e2e_dir/common/compose/yang_push.yml"
    ssh-keygen -q -t ed25519 -N '' -f "$KEYS_DIR/id_ed25519"
    chmod 644 "$KEYS_DIR/id_ed25519"
    echo "Starting Kafka, schema registry and nl6"
    stack_attempted=true
    compose build schema-registry
    compose up -d --wait kafka schema-registry nl6

    # test.yml starts NetCalyx through start_netcalyx.sh, creates the router
    # and triggers the input. --keep leaves the router in place for the admin
    # API check.
    echo "Running nl6-e2e"
    nl6-e2e run "$scenario_dir/test.yml" --keep \
      --nl6 "http://$E2E_HOST_IP:$E2E_NL6_HOST_PORT" --out "$temp_dir/expected.json"
    ;;
  *)
    echo "Unsupported scenario type: $scenario_type" >&2
    exit 1
    ;;
esac

# Run the test.
echo "Running test framework"
cargo run --locked -q -p netcalyx-e2e --bin netcalyx-e2e-test-framework -- \
  "$scenario_dir" --type "$scenario_type" --cache-dir "$temp_dir/yang-cache" \
  --expected "$temp_dir/expected.json" \
  --collector-started "$(< "$E2E_COLLECTOR_STARTED_FILE")"
echo "Scenario verification passed: $scenario"
