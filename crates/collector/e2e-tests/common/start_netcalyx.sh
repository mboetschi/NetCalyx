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

# Usage: start_netcalyx.sh
#
# Starts NetCalyx and returns once it listens for UDP-notif. The scenarios call
# this from a run step of their test.yml. It records the time in
# $E2E_COLLECTOR_STARTED_FILE, so the test framework knows which messages
# NetCalyx could have received. run_scenario.sh provides the environment.

set -euo pipefail

docker compose up -d --wait netcalyx

# The collector image has no health check. Its listener shows in the network
# namespace it shares with nl6.
listener="${E2E_LISTENER_IP:?}:${E2E_LISTENER_PORT:?}"
for ((attempt = 0; ; attempt++)); do
  if grep -Fq "$listener" <<< "$(docker compose exec -T nl6 netstat -lun)"; then
    break
  fi
  if ((attempt >= 120)); then
    echo "NetCalyx did not open $listener within 60 seconds" >&2
    exit 1
  fi
  sleep 0.5
done

# nl6's clock, because nl6 timestamps its messages with it. The stamp has no
# fraction, so it is up to a second early. A later stamp would rule out the
# router's start burst when the router is created right after this script.
docker compose exec -T nl6 date -u +%Y-%m-%dT%H:%M:%SZ > "${E2E_COLLECTOR_STARTED_FILE:?}"
