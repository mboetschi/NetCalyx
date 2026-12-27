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

use super::expected::UpdateId;
use crate::admin_api::ApiCheck;
use anyhow::{Context as _, Result};
use serde::Deserialize;
use serde_json::Value;
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct YangPushTest {
    pub(super) admin_api: Option<ApiCheck>,
    /// Updates nl6 sends that the collector must not publish.
    #[serde(default)]
    pub(super) dropped: Vec<UpdateId>,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_yang_push_scenarios_parse() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("scenarios");
        let mut checked = 0;
        for entry in std::fs::read_dir(&root).unwrap() {
            let dir = entry.unwrap().path();
            if !dir.is_dir() {
                continue;
            }
            let setup: Value = serde_yaml::from_slice(
                &std::fs::read(dir.join("setup.yml"))
                    .unwrap_or_else(|e| panic!("{}: cannot read setup.yml: {e}", dir.display())),
            )
            .unwrap_or_else(|e| panic!("{}: invalid setup.yml: {e}", dir.display()));
            if setup["type"] != "yang-push" {
                continue;
            }
            let test = YangPushTest::load(&dir.join("verification.yml")).unwrap();
            assert!(
                test.admin_api.is_none() || setup["admin_api"] == true,
                "{}: verification.yml checks the admin API but setup.yml lacks `admin_api: true`",
                dir.display()
            );
            checked += 1;
        }
        assert!(checked > 0, "no yang-push scenarios found");
    }
}
