//! Past states of the store, reconstructed from the event log, and compaction.

use std::collections::BTreeMap;

use serde_json::Value;

use super::{ObjectKey, Store, StoreError};

impl Store {
    /// The oldest resourceVersion whose state can still be reconstructed:
    /// everything at or below it has been compacted away.
    pub fn compacted_through(&self) -> u64 {
        self.events.compacted_through()
    }

    /// Forgets the history at and below `resource_version`. Watches resuming
    /// from a forgotten version get `410 Gone`, and no stale read can go back
    /// that far.
    pub fn compact(&mut self, resource_version: u64) {
        self.events
            .compact(resource_version.min(self.resource_version));
    }

    /// Every object as it stood right after `resource_version`, rebuilt by
    /// undoing later changes. Fails with `Gone` for a compacted version.
    pub fn state_at(
        &self,
        resource_version: u64,
    ) -> Result<BTreeMap<ObjectKey, Value>, StoreError> {
        if resource_version < self.compacted_through() {
            return Err(StoreError::Gone {
                requested: resource_version,
                oldest: self.compacted_through(),
            });
        }
        let mut state = self.objects.clone();
        for event in self.changes_since(resource_version).iter().rev() {
            match &event.previous {
                Some(previous) => state.insert(event.key.clone(), previous.clone()),
                None => state.remove(&event.key),
            };
        }
        Ok(state)
    }
}
