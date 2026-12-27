# Collector end-to-end tests

Each scenario starts the collector together with its dependencies in Docker Compose, triggers some input, and lets a Rust test check what the collector produced against what the simulator sent.
CI builds the collector image once and runs every directory under `scenarios/` as its own job.

Scenarios have a `type` that decides which stack and checks they use. Today
there is one: [`yang-push`](#yang-push).

## Run locally

Requirements: Docker Compose, Docker Buildx, Cargo, OpenSSL, `envsubst` (GNU gettext), the jq-wrapper version of `yq`, `ssh-keygen`, and [`nl6-e2e`](https://nl6.eu/reference/e2e-runner).
`nl6-e2e` must be the release that `E2E_NL6_VERSION` in [common/endpoints.env](common/endpoints.env) names, which is also the NL6 image the stack runs.
The ports in [common/endpoints.env](common/endpoints.env) must be free.

From the repository root:

```sh
docker build -f crates/collector/Dockerfile -t netcalyx-collector .

# Run all scenarios under crates/collector/e2e-tests/scenarios sequentially
bash crates/collector/e2e-tests/common/run_scenario.sh

# Run one scenario directory
bash crates/collector/e2e-tests/common/run_scenario.sh crates/collector/e2e-tests/scenarios/scenario1
```

The runner removes the stack when it exits. On failure it saves the Compose
logs to `crates/collector/e2e-tests/logs/` (or `$E2E_LOG_DIR`).

## How a scenario is built

```text
scenarios/<name>/
├── setup.yml             # type, description and whether the admin API is checked
├── netcalyx_config.yaml  # collector config
├── test.yml              # nl6-e2e test file: routers, start order, input, waits
└── verification.yml      # schema and admin API fixtures
common/
├── run_scenario.sh       # starts the stack, runs the test, cleans up
├── start_netcalyx.sh     # starts the collector; called from test.yml
├── endpoints.env         # NL6 release, hosts, ports and topic names, in one place
├── compose/              # Compose file per scenario type
└── test_framework/       # Rust checker; code specific to a type lives in its own folder
```

`run_scenario.sh` reads `setup.yml`, renders `netcalyx_config.yaml` (`${E2E_*}` placeholders come from `endpoints.env`), starts the stack for the scenario's `type`, and runs `nl6-e2e` with `test.yml`.
`nl6-e2e` writes `expected.json`, the list of messages NL6 sent.
The test framework then checks the Kafka topic against `expected.json` and `verification.yml`.

## YANG-Push

Checks that NetCalyx turns YANG-Push notifications from simulated routers
([NL6](https://github.com/labmonkeys-space/nl6)) into valid Kafka records.
The stack is Kafka, a schema registry, NL6 and NetCalyx.

| Scenario    | What it covers                                   |
|-------------|--------------------------------------------------|
| `scenario1` | periodic updates, collector starts first         |
| `scenario2` | periodic updates, routers start first            |
| `scenario3` | interface-down on-change update, collector first |

**`setup.yml`**: `admin_api: true` if the scenario also checks the collector's admin API.

**`test.yml`**: an [`nl6-e2e` test file](https://nl6.eu/reference/e2e-runner).
It creates the router and starts NetCalyx with a `run` step that calls `common/start_netcalyx.sh`.
For collector first, that step is in `before_fleet`.
It triggers input such as an interface going down, and waits until NL6 has sent the messages the scenario is about.
`${E2E_*}` and `${KEYS_DIR}` come from the runner's environment.

`start_netcalyx.sh` records when NetCalyx began to listen.
A periodic update that NL6 sent only before that moment is not required, because nobody listened.

The test framework reads the topic from its start and requires:
- exactly one record for each `push-change-update` in `expected.json`,
- at least one record for each subscription that sent a periodic `push-update` to the running collector,
- no `push-change-update` that NL6 did not send.

A periodic `push-update` that is not in `expected.json` is accepted, because the router keeps sending after the file is written.
The framework reads for 5 seconds after the last required record, so it catches a duplicate that the collector publishes within that time.
A `settle` step in `test.yml` gives the collector more time before the check starts.

**`verification.yml`**:
- `dropped` (optional): updates NL6 sends that the collector must not publish, each as `{subscription_id, kind}`.
  No record may arrive for them.
  `test.yml` must wait until NL6 has sent each of them to the running collector, or the check fails.
- `validate`: the first record of every update must be valid against its YANG schema, and the registry response must match `registry_response`.
  Only the top-level registry timestamp `ts` is ignored because it varies between runs.
- `admin_api` (optional): sends a request to the collector's admin API and compares the response status and body.
