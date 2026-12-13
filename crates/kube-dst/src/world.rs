//! A read-only, typed view of ground truth, for invariants and actors.

use std::sync::Arc;

use kube::Resource;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::external::ExternalService;
use crate::store::{Gvk, ObjectKey, Store};

/// What the cluster really holds, as opposed to what a controller's cache says.
#[derive(Debug, Clone, Copy)]
pub struct World<'a> {
    store: &'a Store,
    externals: &'a [(String, Arc<dyn ExternalService>)],
}

impl std::fmt::Debug for dyn ExternalService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ExternalService")
    }
}

/// The group/version/kind of resource type `K`.
pub fn gvk_of<K: Resource<DynamicType = ()>>() -> Gvk {
    Gvk::new(&K::group(&()), &K::version(&()), &K::kind(&()))
}

impl<'a> World<'a> {
    /// A view of `store` with no external services.
    pub fn new(store: &'a Store) -> Self {
        Self {
            store,
            externals: &[],
        }
    }

    pub(crate) fn with_externals(
        store: &'a Store,
        externals: &'a [(String, Arc<dyn ExternalService>)],
    ) -> Self {
        Self { store, externals }
    }

    /// The current state of the external service registered as `name`.
    pub fn external(&self, name: &str) -> Option<Value> {
        self.externals
            .iter()
            .find(|(registered, _)| registered == name)
            .map(|(_, service)| service.state())
    }

    /// The raw store, for checks the typed accessors do not cover.
    pub fn store(&self) -> &'a Store {
        self.store
    }

    /// Every object of type `K`, in every namespace, ordered by namespace and
    /// name. Objects that do not deserialize as `K` are left out.
    pub fn list<K>(&self) -> Vec<K>
    where
        K: Resource<DynamicType = ()> + DeserializeOwned,
    {
        self.store
            .list(&gvk_of::<K>(), None)
            .items
            .into_iter()
            .filter_map(|obj| serde_json::from_value(obj).ok())
            .collect()
    }

    /// One object of type `K`; `namespace` is `None` for cluster-scoped kinds.
    pub fn get<K>(&self, namespace: Option<&str>, name: &str) -> Option<K>
    where
        K: Resource<DynamicType = ()> + DeserializeOwned,
    {
        let key = ObjectKey::new(&gvk_of::<K>(), namespace, name);
        let obj = self.store.get(&key).ok()?.clone();
        serde_json::from_value(obj).ok()
    }
}
