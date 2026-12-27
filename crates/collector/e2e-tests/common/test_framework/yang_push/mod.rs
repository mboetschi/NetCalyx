// Copyright (C) 2026-present The NetCalyx Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod config;
mod expected;
mod yang_validator;

use crate::Endpoints;
use crate::admin_api::{self, AdminCredentials};
use crate::kafka::{consumer, recv_json};
use crate::schema_registry::verify_registered_schema;
use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, FixedOffset};
use config::{Validation, YangPushTest};
use expected::{RequiredRecords, UpdateId, UpdateKind};
use rdkafka::Message;
use rdkafka::consumer::StreamConsumer;
use rdkafka::message::{BorrowedMessage, Headers};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;
use tokio::time::Instant;
use yang_validator::{YangContextCache, validate_message};

/// How long the collector may take to publish every required record. nl6 sent
/// them all before the test started, so this only covers the collector's lag.
const RECORDS_TIMEOUT: Duration = Duration::from_secs(30);

/// How long to keep reading once every required record is there. It catches a
/// record that must not exist, such as a duplicate or a dropped update, when
/// the collector publishes it within this time after the test started. A
/// scenario gives the collector more time with a `settle` step in `test.yml`.
const EXTRA_RECORDS_WINDOW: Duration = Duration::from_secs(5);

/// Checks one scenario. `expected_file` is what `nl6-e2e` wrote, and
/// `collector_started` is when NetCalyx began to listen, by nl6's clock.
pub(crate) async fn run(
    scenario_dir: &Path,
    expected_file: &Path,
    collector_started: DateTime<FixedOffset>,
    cache_dir: &Path,
    endpoints: &Endpoints,
    admin: &AdminCredentials,
) -> Result<()> {
    let test = YangPushTest::load(&scenario_dir.join("verification.yml"))?;
    let mut required = expected::load(expected_file, collector_started)?;
    ensure!(
        !required.is_empty(),
        "{} lists no YANG-Push update sent after the collector started, so there is nothing to check",
        expected_file.display()
    );
    for update in &test.dropped {
        // Without the send, "dropped" and "not sent yet" look the same.
        ensure!(
            required.contains_key(update),
            "verification.yml lists a {update} as dropped, but nl6 sent none after the collector \
             started. Add a wait for it to test.yml"
        );
        required.insert(*update, RequiredRecords::Exactly(0));
    }
    let name = scenario_dir
        .file_name()
        .and_then(|name| name.to_str())
        .context("scenario directory has no name")?;
    eprintln!("Running scenario: {name}");

    let consumer = consumer(&endpoints.kafka_bootstrap_servers(), &endpoints.topic)?;
    let mut validator = RecordValidator {
        checks: &test.validate,
        registry_url: endpoints.schema_registry_url(),
        cache_dir,
        yang_ctx_cache: YangContextCache::new(),
    };
    verify_records(&consumer, &required, &mut validator).await?;

    if let Some(api) = &test.admin_api {
        admin_api::verify(api, endpoints, admin).await?;
    }
    Ok(())
}

/// Reads the topic from its start and checks that it holds the `required`
/// records. The first record of every update is validated, also of one that
/// is not in `required`.
async fn verify_records(
    consumer: &StreamConsumer,
    required: &BTreeMap<UpdateId, RequiredRecords>,
    validator: &mut RecordValidator<'_>,
) -> Result<()> {
    let mut received: BTreeMap<UpdateId, usize> = BTreeMap::new();
    let mut validated = BTreeSet::new();

    let mut deadline = Instant::now() + RECORDS_TIMEOUT;
    let mut met = false;
    while let Some((message, json)) = recv_json(consumer, deadline).await? {
        let Some(update) = UpdateId::of_record(&json) else {
            continue;
        };
        match required.get(&update) {
            Some(required) => {
                let count = received.entry(update).or_default();
                *count += 1;
                ensure!(
                    !required.is_exceeded_by(*count),
                    "Expected {required} {update}, but received {count}"
                );
            }
            // The router keeps sending periodic updates after nl6-e2e wrote
            // the expected file, so only an on-change update is out of place.
            None => ensure!(
                update.kind != UpdateKind::PushChangeUpdate,
                "Received a {update}, which nl6 did not send"
            ),
        }
        if validated.insert(update) {
            validator.validate(&message).await.with_context(|| {
                format!("E2E test framework failed to validate Kafka record for {update}")
            })?;
        }
        if !met && unmet(required, &received).next().is_none() {
            met = true;
            deadline = Instant::now() + EXTRA_RECORDS_WINDOW;
        }
    }
    if met {
        return Ok(());
    }
    let missing: Vec<String> = unmet(required, &received).collect();
    bail!(
        "Records are missing after {} seconds: expected {}",
        RECORDS_TIMEOUT.as_secs(),
        missing.join("; ")
    )
}

/// Describes each requirement that the `received` record counts do not meet.
fn unmet<'a>(
    required: &'a BTreeMap<UpdateId, RequiredRecords>,
    received: &'a BTreeMap<UpdateId, usize>,
) -> impl Iterator<Item = String> + 'a {
    required.iter().filter_map(|(update, required)| {
        let count = received.get(update).copied().unwrap_or(0);
        (!required.is_met_by(count)).then(|| format!("{required} {update}, received {count}"))
    })
}

/// Checks a Kafka record against the registry fixture and its YANG schema.
struct RecordValidator<'a> {
    checks: &'a Validation,
    registry_url: String,
    cache_dir: &'a Path,
    yang_ctx_cache: YangContextCache,
}

impl RecordValidator<'_> {
    async fn validate(&mut self, message: &BorrowedMessage<'_>) -> Result<()> {
        let schema_id = message
            .headers()
            .and_then(|headers| headers.iter().find(|header| header.key == "schema-id"))
            .and_then(|header| header.value)
            .context("Kafka record has no schema-id header")?;
        verify_registered_schema(
            &self.registry_url,
            schema_id,
            &self.checks.registry_response,
        )
        .await?;
        validate_message(
            message,
            &self.registry_url,
            self.cache_dir,
            self.checks.anydata_strict_validation,
            &mut self.yang_ctx_cache,
        )
        .await
    }
}
