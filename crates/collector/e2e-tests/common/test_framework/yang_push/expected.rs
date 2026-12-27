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

//! What the collector must have produced, read from the `expected.json` that
//! `nl6-e2e` writes from the sends nl6 recorded during the run.

use anyhow::{Context as _, Result};
use chrono::{DateTime, FixedOffset};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;

/// JSON pointer to the notification contents inside a Kafka record.
const CONTENTS_POINTER: &str =
    "/ietf-telemetry-message:message/payload/ietf-yp-notification:envelope/contents";

/// Identifies the updates of one kind from one subscription.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub(super) struct UpdateId {
    pub(super) subscription_id: u64,
    pub(super) kind: UpdateKind,
}

impl UpdateId {
    /// The update a Kafka record carries, if it carries one.
    pub(super) fn of_record(json: &Value) -> Option<Self> {
        let contents = json.pointer(CONTENTS_POINTER)?;
        UpdateKind::ALL.into_iter().find_map(|kind| {
            let id = contents
                .get(format!("ietf-yang-push:{}", kind.name()))?
                .get("id")?;
            Some(Self {
                subscription_id: id.as_u64()?,
                kind,
            })
        })
    }
}

impl fmt::Display for UpdateId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} of subscription {}",
            self.kind.name(),
            self.subscription_id
        )
    }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(try_from = "String")]
pub(super) enum UpdateKind {
    PushUpdate,
    PushChangeUpdate,
}

impl UpdateKind {
    const ALL: [Self; 2] = [Self::PushUpdate, Self::PushChangeUpdate];

    /// The name nl6 and the `ietf-yang-push` module give the kind.
    fn name(self) -> &'static str {
        match self {
            Self::PushUpdate => "push-update",
            Self::PushChangeUpdate => "push-change-update",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.name() == name)
    }
}

impl TryFrom<String> for UpdateKind {
    type Error = String;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::from_name(&name).ok_or_else(|| format!("unknown update kind {name:?}"))
    }
}

/// How many Kafka records the updates of one [`UpdateId`] must have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RequiredRecords {
    /// One record per `push-change-update` nl6 sent, or none for an update
    /// the collector must drop.
    Exactly(usize),
    /// A periodic subscription keeps sending after nl6-e2e wrote the file,
    /// so the count nl6 recorded is only a lower bound of what arrives.
    AtLeastOne,
}

impl RequiredRecords {
    pub(super) fn is_met_by(self, records: usize) -> bool {
        match self {
            Self::Exactly(count) => records == count,
            Self::AtLeastOne => records >= 1,
        }
    }

    pub(super) fn is_exceeded_by(self, records: usize) -> bool {
        matches!(self, Self::Exactly(count) if records > count)
    }
}

impl fmt::Display for RequiredRecords {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exactly(count) => write!(f, "exactly {count}"),
            Self::AtLeastOne => write!(f, "at least 1"),
        }
    }
}

/// Reads from `expected.json` the YANG-Push updates the collector could have
/// received. A periodic update whose last send is older than
/// `collector_started` is left out: nobody listened.
pub(super) fn load(
    path: &Path,
    collector_started: DateTime<FixedOffset>,
) -> Result<BTreeMap<UpdateId, RequiredRecords>> {
    let file =
        std::fs::File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
    let file: ExpectedFile = serde_json::from_reader(file)
        .with_context(|| format!("cannot parse {}", path.display()))?;
    file.updates(collector_started)
        .with_context(|| format!("cannot read {}", path.display()))
}

// Only the fields the test reads. See https://nl6.eu/schemas/e2e-expected-1.json.
#[derive(Deserialize)]
struct ExpectedFile {
    events: Vec<Event>,
    periodic: Vec<PeriodicGroup>,
}

#[derive(Deserialize)]
struct Event {
    id: SendIdentity,
}

#[derive(Deserialize)]
struct PeriodicGroup {
    #[serde(flatten)]
    id: SendIdentity,
    last_sent_at: String,
}

/// What nl6 says a send was. Trap and syslog sends have no subscription, and
/// `kind` also names messages that are not updates, so both stay as nl6
/// writes them until [`SendIdentity::update`] sorts them out.
#[derive(Deserialize)]
struct SendIdentity {
    subscription_id: Option<u64>,
    kind: Option<String>,
}

impl SendIdentity {
    fn update(&self) -> Option<UpdateId> {
        Some(UpdateId {
            subscription_id: self.subscription_id?,
            kind: UpdateKind::from_name(self.kind.as_deref()?)?,
        })
    }
}

impl ExpectedFile {
    fn updates(
        &self,
        collector_started: DateTime<FixedOffset>,
    ) -> Result<BTreeMap<UpdateId, RequiredRecords>> {
        let mut updates = BTreeMap::new();
        for group in &self.periodic {
            let Some(update) = group.id.update() else {
                continue;
            };
            let last_sent_at = DateTime::parse_from_rfc3339(&group.last_sent_at)
                .with_context(|| format!("last_sent_at of the {update} group"))?;
            if last_sent_at >= collector_started {
                updates.insert(update, RequiredRecords::AtLeastOne);
            }
        }
        for update in self.events.iter().filter_map(|event| event.id.update()) {
            let count = match updates.get(&update) {
                Some(RequiredRecords::Exactly(count)) => count + 1,
                _ => 1,
            };
            updates.insert(update, RequiredRecords::Exactly(count));
        }
        Ok(updates)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn update(subscription_id: u64, kind: UpdateKind) -> UpdateId {
        UpdateId {
            subscription_id,
            kind,
        }
    }

    fn time(rfc3339: &str) -> DateTime<FixedOffset> {
        DateTime::parse_from_rfc3339(rfc3339).unwrap()
    }

    #[test]
    fn test_updates_fold_events_and_periodic_groups() {
        let file: ExpectedFile = serde_json::from_value(json!({
            "events": [
                {"protocol": "trap", "id": {"entry": "linkDown"}},
                {"protocol": "yang-push", "id": {"subscription_id": 11, "kind": "push-change-update"}},
                {"protocol": "yang-push", "id": {"subscription_id": 11, "kind": "push-change-update"}},
            ],
            "periodic": [
                {"protocol": "syslog", "entry": "interface-down", "count": 3,
                 "last_sent_at": "2026-01-01T00:01:00.000Z"},
                {"protocol": "yang-push", "subscription_id": 8, "kind": "subscription-started", "count": 1,
                 "last_sent_at": "2026-01-01T00:01:00.000Z"},
                {"protocol": "yang-push", "subscription_id": 8, "kind": "push-update", "count": 2,
                 "last_sent_at": "2026-01-01T00:01:00.000Z"},
            ],
        }))
        .unwrap();
        assert_eq!(
            file.updates(time("2026-01-01T00:00:00Z")).unwrap(),
            BTreeMap::from([
                (
                    update(8, UpdateKind::PushUpdate),
                    RequiredRecords::AtLeastOne
                ),
                (
                    update(11, UpdateKind::PushChangeUpdate),
                    RequiredRecords::Exactly(2)
                ),
            ])
        );
    }

    #[test]
    fn test_updates_leave_out_a_group_sent_before_the_collector_started() {
        let file: ExpectedFile = serde_json::from_value(json!({
            "events": [],
            "periodic": [
                {"subscription_id": 11, "kind": "push-update", "last_sent_at": "2026-01-01T00:00:04.487Z"},
                {"subscription_id": 8, "kind": "push-update", "last_sent_at": "2026-01-01T00:00:30.000Z"},
            ],
        }))
        .unwrap();
        assert_eq!(
            file.updates(time("2026-01-01T00:00:10Z")).unwrap(),
            BTreeMap::from([(
                update(8, UpdateKind::PushUpdate),
                RequiredRecords::AtLeastOne
            )])
        );
    }

    #[test]
    fn test_of_record_requires_kind_and_numeric_id() {
        let record = |member: &str, id: Value| {
            json!({"ietf-telemetry-message:message": {"payload": {"ietf-yp-notification:envelope": {
                "contents": {format!("ietf-yang-push:{member}"): {"id": id}}
            }}}})
        };
        assert_eq!(
            UpdateId::of_record(&record("push-update", json!(8))),
            Some(update(8, UpdateKind::PushUpdate))
        );
        assert_eq!(
            UpdateId::of_record(&record("push-change-update", json!(11))),
            Some(update(11, UpdateKind::PushChangeUpdate))
        );
        assert_eq!(
            UpdateId::of_record(&record("push-update", json!("8"))),
            None
        );
        assert_eq!(
            UpdateId::of_record(&record("subscription-started", json!(8))),
            None
        );
        assert_eq!(UpdateId::of_record(&json!({})), None);
    }

    #[test]
    fn test_update_id_parses_from_verification_yml() {
        let parsed: UpdateId =
            serde_yaml::from_str("{subscription_id: 6, kind: push-update}").unwrap();
        assert_eq!(parsed, update(6, UpdateKind::PushUpdate));
        assert!(
            serde_yaml::from_str::<UpdateId>("{subscription_id: 6, kind: subscription-started}")
                .is_err()
        );
    }

    #[test]
    fn test_required_records_are_met_and_exceeded() {
        assert!(!RequiredRecords::AtLeastOne.is_met_by(0));
        assert!(RequiredRecords::AtLeastOne.is_met_by(5));
        assert!(!RequiredRecords::AtLeastOne.is_exceeded_by(5));
        assert!(RequiredRecords::Exactly(1).is_met_by(1));
        assert!(!RequiredRecords::Exactly(1).is_met_by(0));
        assert!(RequiredRecords::Exactly(1).is_exceeded_by(2));
        assert!(RequiredRecords::Exactly(0).is_met_by(0));
        assert!(RequiredRecords::Exactly(0).is_exceeded_by(1));
    }
}
