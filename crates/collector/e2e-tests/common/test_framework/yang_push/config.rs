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

use crate::admin_api::ApiCheck;
use anyhow::{Context as _, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::num::NonZeroU64;
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct YangPushTest {
    pub(super) action: Option<Action>,
    pub(super) admin_api: Option<ApiCheck>,
    pub(super) expect: Expect,
    pub(super) validate: Validation,
}

impl YangPushTest {
    pub(super) fn load(path: &Path) -> Result<Self> {
        let file =
            std::fs::File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
        serde_yaml::from_reader(file).with_context(|| format!("cannot parse {}", path.display()))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Validation {
    pub(super) anydata_strict_validation: bool,
    pub(super) registry_response: Value,
}

/// An action performed on the simulated stack once the test is listening.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case", deny_unknown_fields)]
pub(super) enum Action {
    InterfaceOperStatus { interface: u32, status: OperStatus },
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub(super) enum OperStatus {
    Up,
    Down,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Expect {
    pub(super) subscription_id: u64,
    pub(super) update: UpdateKind,
    pub(super) contents_pointer: String,
    pub(super) timeout_seconds: NonZeroU64,
    /// How long after the first matching message to check for additional matches.
    pub(super) exactly_one_matching_message_window_seconds: Option<NonZeroU64>,
}

impl Expect {
    /// JSON pointer to the `ietf-yang-push` update member the test waits for.
    pub(super) fn update_pointer(&self) -> String {
        let member = match self.update {
            UpdateKind::PushUpdate => "push-update",
            UpdateKind::PushChangeUpdate => "push-change-update",
        };
        format!("{}/ietf-yang-push:{member}", self.contents_pointer)
    }

    /// Whether `json` is an update of the expected kind for the expected subscription.
    pub(super) fn matches(&self, json: &Value) -> bool {
        json.pointer(&self.update_pointer())
            .and_then(|update| update.get("id"))
            .and_then(Value::as_u64)
            == Some(self.subscription_id)
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(super) enum UpdateKind {
    PushUpdate,
    PushChangeUpdate,
}
