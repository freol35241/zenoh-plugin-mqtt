//
// Copyright (c) 2022 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

use std::collections::HashMap;

use ntex::util::Bytes;
use tokio::sync::RwLock;

/// Stores MQTT retained messages.
///
/// In MQTT, a retained message is the last message published to a topic with the retain flag set.
/// When a new client subscribes to a topic, they immediately receive any matching retained message.
#[derive(Debug, Default)]
pub(crate) struct RetainedMessageStore {
    /// Map from exact MQTT topic to retained message payload
    messages: RwLock<HashMap<String, Bytes>>,
}

impl RetainedMessageStore {
    pub(crate) fn new() -> Self {
        Self {
            messages: RwLock::new(HashMap::new()),
        }
    }

    /// Stores or updates a retained message for the given topic.
    /// If the payload is empty, the retained message for this topic is deleted.
    pub(crate) async fn set(&self, topic: String, payload: Bytes) {
        let mut messages = self.messages.write().await;
        if payload.is_empty() {
            // Empty payload with retain flag means "delete retained message"
            messages.remove(&topic);
            tracing::debug!("Deleted retained message for topic '{}'", topic);
        } else {
            messages.insert(topic.clone(), payload);
            tracing::debug!("Stored retained message for topic '{}'", topic);
        }
    }

    /// Returns all retained messages that match the given MQTT subscription pattern.
    /// The pattern may contain MQTT wildcards (+ for single level, # for multi-level).
    pub(crate) async fn get_matching(&self, pattern: &str) -> Vec<(String, Bytes)> {
        let messages = self.messages.read().await;
        let mut result = Vec::new();

        for (topic, payload) in messages.iter() {
            if mqtt_topic_matches_pattern(topic, pattern) {
                result.push((topic.clone(), payload.clone()));
            }
        }

        result
    }
}

/// Checks if an MQTT topic matches a subscription pattern.
///
/// MQTT wildcards:
/// - `+` matches exactly one topic level
/// - `#` matches zero or more topic levels (must be at the end)
fn mqtt_topic_matches_pattern(topic: &str, pattern: &str) -> bool {
    let topic_parts: Vec<&str> = topic.split('/').collect();
    let pattern_parts: Vec<&str> = pattern.split('/').collect();

    let mut topic_idx = 0;
    let mut pattern_idx = 0;

    while pattern_idx < pattern_parts.len() {
        let pattern_part = pattern_parts[pattern_idx];

        if pattern_part == "#" {
            // # matches zero or more levels, and must be at the end
            return true;
        } else if pattern_part == "+" {
            // + matches exactly one level
            if topic_idx >= topic_parts.len() {
                return false;
            }
            topic_idx += 1;
            pattern_idx += 1;
        } else {
            // Exact match required
            if topic_idx >= topic_parts.len() || topic_parts[topic_idx] != pattern_part {
                return false;
            }
            topic_idx += 1;
            pattern_idx += 1;
        }
    }

    // Pattern consumed; topic must also be fully consumed
    topic_idx == topic_parts.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_exact_match() {
        assert!(mqtt_topic_matches_pattern("a/b/c", "a/b/c"));
        assert!(!mqtt_topic_matches_pattern("a/b/c", "a/b/d"));
        assert!(!mqtt_topic_matches_pattern("a/b/c", "a/b"));
        assert!(!mqtt_topic_matches_pattern("a/b", "a/b/c"));
    }

    #[test]
    fn test_single_level_wildcard() {
        assert!(mqtt_topic_matches_pattern("a/b/c", "a/+/c"));
        assert!(mqtt_topic_matches_pattern("a/x/c", "a/+/c"));
        assert!(mqtt_topic_matches_pattern("a/b/c", "+/b/c"));
        assert!(mqtt_topic_matches_pattern("a/b/c", "a/b/+"));
        assert!(mqtt_topic_matches_pattern("a/b/c", "+/+/+"));
        assert!(!mqtt_topic_matches_pattern("a/b/c", "a/+"));
        assert!(!mqtt_topic_matches_pattern("a/b", "a/+/c"));
    }

    #[test]
    fn test_multi_level_wildcard() {
        assert!(mqtt_topic_matches_pattern("a/b/c", "a/#"));
        assert!(mqtt_topic_matches_pattern("a/b/c/d", "a/#"));
        assert!(mqtt_topic_matches_pattern("a", "a/#"));
        assert!(mqtt_topic_matches_pattern("a/b/c", "#"));
        assert!(mqtt_topic_matches_pattern("a", "#"));
        assert!(!mqtt_topic_matches_pattern("b/c", "a/#"));
    }

    #[test]
    fn test_combined_wildcards() {
        assert!(mqtt_topic_matches_pattern("a/b/c/d", "a/+/c/#"));
        assert!(mqtt_topic_matches_pattern("a/x/c/d/e", "a/+/c/#"));
        assert!(mqtt_topic_matches_pattern("a/b/c", "a/+/c/#"));
        assert!(!mqtt_topic_matches_pattern("a/b/d/e", "a/+/c/#"));
    }

    #[tokio::test]
    async fn test_retained_store_set_get() {
        let store = RetainedMessageStore::new();

        store
            .set("sensors/temp".into(), Bytes::from("25"))
            .await;
        store
            .set("sensors/humidity".into(), Bytes::from("60"))
            .await;
        store
            .set("actuators/fan".into(), Bytes::from("on"))
            .await;

        // Exact match
        let matches = store.get_matching("sensors/temp").await;
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].0, "sensors/temp");
        assert_eq!(matches[0].1, Bytes::from("25"));

        // Wildcard match
        let matches = store.get_matching("sensors/+").await;
        assert_eq!(matches.len(), 2);

        // Multi-level wildcard
        let matches = store.get_matching("#").await;
        assert_eq!(matches.len(), 3);

        // Delete retained message
        store.set("sensors/temp".into(), Bytes::new()).await;
        let matches = store.get_matching("sensors/+").await;
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].0, "sensors/humidity");
    }
}
