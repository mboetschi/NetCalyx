# Collector end-to-end tests

Each scenario starts the collector together with its dependencies in Docker
Compose, triggers some input, and lets a Rust test check what the collector
produced. CI runs every directory under `scenarios/` as its own job.

Scenarios have a `type` that decides which stack and checks they use. Today
there is one: [`yang-push`](#yang-push).

## Run locally

Requirements: Docker Compose, Cargo, curl, jq, `envsubst` (GNU gettext),
the jq-wrapper version of `yq`, and `ssh-keygen`. The ports in
[common/endpoints.env](common/endpoints.env) must be free.

```sh
docker build -f crates/collector/Dockerfile -t netcalyx-collector .
bash crates/collector/e2e/common/run_scenario.sh crates/collector/e2e/scenarios/scenario1
```

The runner removes the stack when it exits. On failure it saves the Compose
logs to `crates/collector/e2e/logs/` (or `$E2E_LOG_DIR`).

## How a scenario is built

```text
scenarios/<name>/
├── setup.yml      # type, description and how to start the stack
├── netcalyx.yaml  # collector config
└── test.yml       # what to trigger and what to expect
common/
├── run_scenario.sh   # starts the stack, runs the test, cleans up
├── endpoints.env     # all hosts, ports and topic names, in one place
├── compose/          # Compose file per scenario type
└── test_framework/   # Rust checker; code specific to a type lives in its own folder
```

`run_scenario.sh` reads `setup.yml`, renders `netcalyx.yaml`, starts the stack
for the scenario's `type`, and then runs the test framework against
`test.yml`. In `netcalyx.yaml`, `${E2E_*}` placeholders are filled from
`endpoints.env`.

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

**`test.yml`**
- `action` (optional): something to trigger first, such as
  `interface-oper-status`. Without it the test waits for the router's periodic
  updates.
- `expect`: the `subscription_id` and `update` kind (`push-update` or
  `push-change-update`) to wait for, `contents_pointer` to the YANG-Push
  envelope, and `timeout_seconds`. Optionally
  `exactly_one_matching_message_window_seconds`: after the first match, fail if
  another matching update arrives within that many seconds.
- `validation`: `anydata_strict_validation` (keep it the same as in
  `netcalyx.yaml`; nothing checks that they match) and the expected
  `registry_response` (`schema`, `subject`, `references`, `metadata`) for the
  schema registered with the record. `guid`, `version`, `ts` and `deleted` are
  not compared.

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
