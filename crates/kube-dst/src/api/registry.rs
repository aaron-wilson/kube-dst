//! The resource types the simulated API server serves.

use std::collections::BTreeMap;

use kube::core::{ClusterResourceScope, NamespaceResourceScope, Resource};

use crate::store::Gvk;

/// Compile-time knowledge of whether a resource scope is namespaced.
pub trait ScopeKind {
    /// `true` for namespaced resources, `false` for cluster-scoped ones.
    const NAMESPACED: bool;
}

impl ScopeKind for NamespaceResourceScope {
    const NAMESPACED: bool = true;
}

impl ScopeKind for ClusterResourceScope {
    const NAMESPACED: bool = false;
}

/// One served resource type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceType {
    /// Group, version and kind of stored objects.
    pub gvk: Gvk,
    /// Lower-case plural used in URLs, e.g. `configmaps`.
    pub plural: String,
    /// Whether objects live in a namespace.
    pub namespaced: bool,
}

impl ResourceType {
    /// The resource name as the API server writes it in messages:
    /// `configmaps` for the core group, `widgets.example.com` otherwise.
    pub fn qualified_name(&self) -> String {
        if self.gvk.group.is_empty() {
            self.plural.clone()
        } else {
            format!("{}.{}", self.plural, self.gvk.group)
        }
    }
}

/// The set of resource types the simulated API server routes requests for.
#[derive(Debug, Clone, Default)]
pub struct Registry {
    by_path: BTreeMap<(String, String, String), ResourceType>,
}

impl Registry {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Serves resource type `K`, built-in or custom.
    pub fn register<K>(&mut self)
    where
        K: Resource<DynamicType = ()>,
        K::Scope: ScopeKind,
    {
        let rt = ResourceType {
            gvk: Gvk::new(&K::group(&()), &K::version(&()), &K::kind(&())),
            plural: K::plural(&()).into_owned(),
            namespaced: <K::Scope as ScopeKind>::NAMESPACED,
        };
        let path = (
            rt.gvk.group.clone(),
            rt.gvk.version.clone(),
            rt.plural.clone(),
        );
        self.by_path.insert(path, rt);
    }

    /// Finds the type served at `/{group}/{version}/{plural}`.
    pub fn lookup(&self, group: &str, version: &str, plural: &str) -> Option<&ResourceType> {
        self.by_path
            .get(&(group.to_owned(), version.to_owned(), plural.to_owned()))
    }
}
