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

use anyhow::{Context as _, Result, ensure};
use serde_json::Value;

pub(super) async fn verify_registered_schema(
    registry_url: &str,
    schema_id: &[u8],
    expected: &Value,
) -> Result<()> {
    let schema_id = std::str::from_utf8(schema_id).context("schema-id header is not UTF-8")?;
    let url = format!("{registry_url}/schemas/ids/{schema_id}");
    let response: Value = reqwest::get(url).await?.error_for_status()?.json().await?;
    compare_registry_response(&response, expected)?;
    Ok(())
}

fn compare_registry_response(actual: &Value, expected: &Value) -> Result<()> {
    for field in ["schema", "schemaType", "subject", "references", "metadata"] {
        if let Some(expected_value) = expected.get(field) {
            ensure!(
                actual.get(field) == Some(expected_value),
                "Registered telemetry schema field `{field}` differs from the fixture\n\
                 Expected:\n{expected_value:#}\nActual:\n{}",
                actual
                    .get(field)
                    .map(|value| format!("{value:#}"))
                    .unwrap_or_else(|| "<missing>".to_owned())
            );
        }
    }
    Ok(())
}
