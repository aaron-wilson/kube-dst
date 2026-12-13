//! The resource types the simulated API server serves.

use std::collections::BTreeMap;

use kube::core::{ClusterResourceScope, CustomResourceExt, NamespaceResourceScope, Resource};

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
    /// Whether `status` is served at `/status` and protected from other writes.
    pub status_subresource: bool,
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

    /// Serves resource type `K` without a status subresource, like `ConfigMap`.
    pub fn register<K>(&mut self)
    where
        K: Resource<DynamicType = ()>,
        K::Scope: ScopeKind,
    {
        self.insert::<K>(false);
    }

    /// Serves a built-in type `K` that has a status subresource, like `Job`.
    pub fn register_with_status<K>(&mut self)
    where
        K: Resource<DynamicType = ()>,
        K::Scope: ScopeKind,
    {
        self.insert::<K>(true);
    }

    /// Serves custom resource `K`, with a status subresource if its
    /// `CustomResourceDefinition` declares one.
    pub fn register_crd<K>(&mut self)
    where
        K: Resource<DynamicType = ()> + CustomResourceExt,
        K::Scope: ScopeKind,
    {
        let crd = serde_json::to_value(K::crd()).unwrap_or_default();
        let version = K::version(&());
        let declared = crd["spec"]["versions"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|v| v["name"].as_str() == Some(version.as_ref()))
            .any(|v| v["subresources"]["status"].is_object());
        self.insert::<K>(declared);
    }

    fn insert<K>(&mut self, status_subresource: bool)
    where
        K: Resource<DynamicType = ()>,
        K::Scope: ScopeKind,
    {
        let rt = ResourceType {
            gvk: Gvk::new(&K::group(&()), &K::version(&()), &K::kind(&())),
            plural: K::plural(&()).into_owned(),
            namespaced: <K::Scope as ScopeKind>::NAMESPACED,
            status_subresource,
        };
        let path = (
            rt.gvk.group.clone(),
            rt.gvk.version.clone(),
            rt.plural.clone(),
        );
        self.by_path.insert(path, rt);
    }

    /// Every served type, in path order.
    pub fn types(&self) -> impl Iterator<Item = &ResourceType> {
        self.by_path.values()
    }

    /// Finds the type served at `/{group}/{version}/{plural}`.
    pub fn lookup(&self, group: &str, version: &str, plural: &str) -> Option<&ResourceType> {
        self.by_path
            .get(&(group.to_owned(), version.to_owned(), plural.to_owned()))
    }
}
