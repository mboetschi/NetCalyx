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

use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Headers;
use rdkafka::{ClientConfig, Message};
use serde_json::Value;
use std::process::Command;
use std::time::{Duration, Instant};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const TOPIC: &str = "telemetry-message-yang";
const GROUP: &str = "netcalyx-e2e";
const SUBSCRIPTION_ID: u64 = 8;
const TIMEOUT_SECS: u64 = 150;
const YANG_CONSUMER: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../target/debug/netcalyx-yang-consumer"
);
const EXPECTED_SCHEMA: &str = include_str!(
    "../../assets/yang/ietf-telemetry-message/modules/ietf-telemetry-message@2026-11-14.yang"
);

const SUBSCRIPTION_ID_PTR: &str = "/ietf-telemetry-message:message/telemetry-message-metadata/ietf-yang-push-telemetry-message:yang-push-subscription/id";

#[tokio::test]
#[ignore = "requires the running yangpush E2E stack"]
async fn yangpush_message_has_registered_schema_and_validates() -> TestResult {
    // Wait for the first message of the subscription.
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", "127.0.0.1:19092")
        .set("group.id", GROUP)
        .set("auto.offset.reset", "latest")
        .set("enable.auto.commit", "false")
        .create()?;
    consumer.subscribe(&[TOPIC])?;

    let deadline = Instant::now() + Duration::from_secs(TIMEOUT_SECS);
    let message = loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .ok_or(format!(
                "No message for subscription {SUBSCRIPTION_ID} within {TIMEOUT_SECS} seconds"
            ))?;
        let Some(message) = consumer.poll(remaining) else {
            continue;
        };
        let message = match message {
            Ok(message) => message,
            // The topic is auto-created, so it may not exist yet when the test
            // starts.
            Err(KafkaError::MessageConsumption(RDKafkaErrorCode::UnknownTopicOrPartition)) => {
                std::thread::sleep(Duration::from_millis(500));
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let json: Value = serde_json::from_slice(message.payload().ok_or("no payload")?)?;
        if json.pointer(SUBSCRIPTION_ID_PTR).and_then(Value::as_u64) == Some(SUBSCRIPTION_ID) {
            break message;
        }
    };

    // The schema registered for the message must match the bundled module.
    let schema_id = message
        .headers()
        .and_then(|headers| headers.iter().find(|header| header.key == "schema-id"))
        .and_then(|header| header.value)
        .ok_or("Kafka record has no schema-id header")?;
    let url = format!(
        "http://127.0.0.1:8081/schemas/ids/{}",
        std::str::from_utf8(schema_id)?
    );
    let registry_response: Value = reqwest::get(url).await?.error_for_status()?.json().await?;
    assert_eq!(
        registry_response["schema"].as_str(),
        Some(EXPECTED_SCHEMA),
        "Registered telemetry schema differs from the bundled module"
    );

    // Validate exactly this record with the YANG consumer, built with
    // `cargo build -p netcalyx-yang-consumer`.
    let cache = std::env::temp_dir().join("netcalyx-e2e-yang-cache");
    let output = Command::new(YANG_CONSUMER)
        .args(["-b", "127.0.0.1:19092"])
        .args(["-s", "http://127.0.0.1:8081"])
        .args(["--group", GROUP])
        .args(["-t", TOPIC])
        .args(["-p", &message.partition().to_string()])
        .args(["-o", &message.offset().to_string()])
        .args(["-l", "1"])
        .arg("--cache-root-path")
        .arg(&cache)
        .output()?;
    let logs = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.status.success(),
        "Consumer failed: {}\n{logs}",
        output.status
    );
    assert!(
        logs.lines()
            .any(|line| line.contains("Validation success rate:")
                && line.trim_end().ends_with("100.00%")),
        "YANG validation did not fully succeed:\n{logs}"
    );
    Ok(())
}
