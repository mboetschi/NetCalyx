# Collector end-to-end tests

Each scenario starts the collector together with its dependencies in Docker
Compose, triggers some input, and lets a Rust test check what the collector
produced. CI runs every directory under `scenarios/` as its own job.

Scenarios have a `type` that decides which stack and checks they use. Today
there is one: [`yang-push`](#yang-push).

## Run locally

Requirements: Docker Compose, Cargo, curl, jq, `envsubst` (GNU gettext),
the jq-wrapper version of `yq`, and `ssh-keygen`. OpenSSL is only needed by
scenarios that set `admin_api: true`. The ports in
[common/endpoints.env](common/endpoints.env) must be free.

```sh
docker build -f crates/collector/Dockerfile -t netcalyx-collector .
bash crates/collector/e2e-tests/common/run_scenario.sh crates/collector/e2e-tests/scenarios/scenario1
```

The runner removes the stack when it exits. On failure it saves the Compose
logs to `crates/collector/e2e-tests/logs/` (or `$E2E_LOG_DIR`).

## How a scenario is built

```text
scenarios/<name>/
├── setup.yml      # type, description and how to start the stack
├── netcalyx_config.yaml  # collector config
└── verification.yml # what to trigger, which message to expect and what to check
common/
├── run_scenario.sh   # starts the stack, runs the test, cleans up
├── endpoints.env     # all hosts, ports and topic names, in one place
├── compose/          # Compose file per scenario type
└── test_framework/   # Rust checker; code specific to a type lives in its own folder
```

`run_scenario.sh` reads `setup.yml`, renders `netcalyx_config.yaml`, starts the stack
for the scenario's `type`, and then runs the test framework against
`verification.yml`. In `netcalyx_config.yaml`, `${E2E_*}` endpoint placeholders are
filled from `endpoints.env`.

A scenario that checks the admin API sets `admin_api: true` in `setup.yml`.
The runner then generates a temporary token and self-signed certificate for
that run, mounts them at `/keys/admin/` in the NetCalyx container, and fills
`${E2E_ADMIN_PORT}` and `${E2E_ADMIN_TOKEN}` in `netcalyx_config.yaml`. The
test framework receives them as `E2E_ADMIN_TOKEN` and `E2E_ADMIN_CA_CERT`.

## YANG-Push

Checks that NetCalyx turns YANG-Push notifications from simulated routers
([NL6](https://github.com/labmonkeys-space/nl6)) into valid Kafka records.
The stack is Kafka, a schema registry, NL6 and NetCalyx.

| Scenario    | What it covers                                   |
|-------------|--------------------------------------------------|
| `scenario1` | periodic updates, collector starts first         |
| `scenario2` | periodic updates, routers start first            |
| `scenario3` | interface-down on-change update, collector first |

**`setup.yml`**
- `startup`: `collector-first` or `routers-first`.
- `router`: the NL6 device request. The runner fills in the router IP, the
  device count and the collector address.

**`verification.yml`** (the checks run in this order: `action`, `expect`,
`validate`, `admin_api`)
- `action` (optional): something to trigger first, such as
  `interface-oper-status`. Without it the test waits for the router's periodic
  updates.
- `expect`: the Kafka record the scenario must produce: the `subscription_id`
  and `update` kind (`push-update` or `push-change-update`), `contents_pointer`
  to the YANG-Push envelope, and `timeout_seconds`. Optionally
  `exactly_one_matching_message_window_seconds`: after the first match, fail if
  another matching update arrives within that many seconds.
- `validate`: what that record must satisfy: `anydata_strict_validation`
  (keep it the same as in `netcalyx_config.yaml`; nothing checks that they
  match) and the expected `registry_response` (`schema`, `subject`,
  `references`, `metadata`) for the schema registered with the record. `guid`,
  `version`, `ts` and `deleted` are not compared.
- `admin_api` (optional, needs `admin_api: true` in `setup.yml`): after the
  message checks, send the `request` (`method` and `path`) to the admin API and
  compare the status and complete JSON body with `response.status` and
  `response.body`. A mismatch reports the actual response.

**What is checked:** for the first Kafka record with the expected subscription
ID and update kind, the registered schema equals `registry_response` and the
record is valid against its YANG schema.

**Good to know**
- Collector first: the router is created five seconds after NetCalyx starts.
  This delay does not guarantee that the UDP listener is ready.
- Routers first: NetCalyx starts after NL6 reports four startup messages for
  the router, counting both sent and failed attempts because nothing is
  listening yet.
- The test reads Kafka from `earliest`, so records produced before the action
  can also match.
