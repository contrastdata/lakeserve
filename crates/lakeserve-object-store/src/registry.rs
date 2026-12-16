use std::fmt;
use std::sync::Arc;

use dashmap::DashMap;
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion_common::{Result, plan_datafusion_err};
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common::storage_credentials::is_scoped_scheme;
use log::debug;
use object_store::http::{HttpBuilder, HttpStore};
use object_store::memory::InMemory;
use object_store::{ClientOptions, ObjectStore, ObjectStoreScheme};
use url::Url;

use crate::layers::lazy::LazyObjectStore;
use crate::layers::local::LocalFiles;
use crate::layers::logging::LoggingObjectStore;
use crate::layers::runtime::RuntimeAwareObjectStore;
use crate::s3::get_s3_object_store;

#[derive(Debug, Eq, PartialEq, Hash)]
struct ObjectStoreKey {
    scheme: String,
    authority: String,
}

impl ObjectStoreKey {
    fn new(url: &Url) -> Self {
        let key = Self {
            scheme: url.scheme().to_string(),
            authority: url.authority().to_string(),
        };
        debug!("ObjectStoreKey::new({url}) = {key:?}");
        key
    }
}

/// Wraps an object store that a [`DynamicObjectStoreRegistry`] creates, given its URL.
pub type ObjectStoreLayer =
    Arc<dyn Fn(&Url, Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> + Send + Sync>;

/// The layers that wrap the object stores a [`DynamicObjectStoreRegistry`] creates.
#[derive(Clone, Default)]
pub struct ObjectStoreLayers {
    /// The server's default local store when its sessions share one. Registrations
    /// made by a session still take precedence in that session alone.
    pub local: Option<Arc<dyn ObjectStore>>,
    /// Wraps the store that sends requests, below the runtime layer.
    pub remote: Option<ObjectStoreLayer>,
    /// Wraps the store that callers get, above the runtime layer, so that what it serves without
    /// the inner store stays on the caller's runtime.
    pub outer: Option<ObjectStoreLayer>,
    /// Whether `http://` and `https://` URLs of hosts other than object stores are read, with
    /// GET and HEAD requests to the host. Listing, and so a directory or a glob, needs a WebDAV
    /// server.
    pub http: bool,
}

pub struct DynamicObjectStoreRegistry {
    stores: DashMap<ObjectStoreKey, Arc<dyn ObjectStore>>,
    runtime: RuntimeHandle,
    layers: ObjectStoreLayers,
}

impl fmt::Debug for DynamicObjectStoreRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicObjectStoreRegistry")
            .field("stores", &self.stores)
            .field("runtime", &self.runtime)
            .finish_non_exhaustive()
    }
}

impl DynamicObjectStoreRegistry {
    pub fn local_store() -> Arc<dyn ObjectStore> {
        Arc::new(LoggingObjectStore::new(Arc::new(LocalFiles::new())))
    }

    pub fn new(runtime: RuntimeHandle, layers: ObjectStoreLayers) -> Self {
        let stores: DashMap<ObjectStoreKey, Arc<dyn ObjectStore>> = DashMap::new();
        stores.insert(
            ObjectStoreKey {
                scheme: "file".to_string(),
                authority: "".to_string(),
            },
            layers.local.clone().unwrap_or_else(Self::local_store),
        );
        Self {
            stores,
            runtime,
            layers,
        }
    }
}

impl ObjectStoreRegistry for DynamicObjectStoreRegistry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        let key = ObjectStoreKey::new(url);
        // A store registered for a read with credentials of its own sends its requests on the
        // I/O runtime, as the stores the registry creates do.
        let store = if is_scoped_scheme(url.scheme()) {
            Arc::new(RuntimeAwareObjectStore::new(
                store,
                self.runtime.io().clone(),
            ))
        } else {
            store
        };
        self.stores.insert(key, store)
    }

    fn deregister_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        let key = ObjectStoreKey::new(url);
        self.stores
            .remove(&key)
            .map(|(_, store)| store)
            .ok_or_else(|| plan_datafusion_err!("no object store is registered for {url}"))
    }

    fn get_store(&self, url: &Url) -> Result<Arc<dyn ObjectStore>> {
        let key = ObjectStoreKey::new(url);

        // Use entry API for atomic get-or-insert
        let store = self
            .stores
            .entry(key)
            .or_try_insert_with(|| -> object_store::Result<Arc<dyn ObjectStore>> {
                let store: Arc<dyn ObjectStore> = Arc::new(RuntimeAwareObjectStore::try_new(
                    || {
                        let store = get_dynamic_object_store(url, self.layers.http)?;
                        Ok(wrap(self.layers.remote.as_ref(), url, store))
                    },
                    self.runtime.io().clone(),
                )?);
                Ok(wrap(self.layers.outer.as_ref(), url, store))
            })?
            .clone();

        Ok(store)
    }
}

/// `store` wrapped by `layer`, if there is one.
fn wrap(
    layer: Option<&ObjectStoreLayer>,
    url: &Url,
    store: Arc<dyn ObjectStore>,
) -> Arc<dyn ObjectStore> {
    match layer {
        Some(layer) => layer(url, store),
        None => store,
    }
}

/// The store at `url`: S3 for table data, local files and memory for tests and development, and
/// the host of an HTTP URL if `http` allows it.
fn get_dynamic_object_store(url: &Url, http: bool) -> object_store::Result<Arc<dyn ObjectStore>> {
    let (scheme, _path) = ObjectStoreScheme::parse(url)?;
    let store: Arc<dyn ObjectStore> = match scheme {
        ObjectStoreScheme::Http if http => Arc::new(http_store(url)?),
        ObjectStoreScheme::Http => {
            return Err(object_store::Error::Generic {
                store: "DynamicObjectStoreRegistry",
                source: Box::new(plan_datafusion_err!(
                    "reading {url} needs runtime.read_http_urls = true, which lets clients make \
                     the server request any URL"
                )),
            });
        }
        ObjectStoreScheme::Local => Arc::new(LocalFiles::new()),
        ObjectStoreScheme::Memory => Arc::new(InMemory::new()),
        ObjectStoreScheme::AmazonS3 => {
            let url = url.clone();
            let store = LazyObjectStore::new(move || {
                let url = url.clone();
                async move { get_s3_object_store(&url).await }
            });
            Arc::new(store)
        }
        other => {
            return Err(object_store::Error::Generic {
                store: "DynamicObjectStoreRegistry",
                source: Box::new(plan_datafusion_err!(
                    "unsupported object store URL: {url} ({other:?}); only S3, HTTP and local \
                     files are supported"
                )),
            });
        }
    };
    Ok(Arc::new(LoggingObjectStore::new(store)))
}

/// The store of the host of `url`, an `http` or `https` URL, whose objects are its paths there.
fn http_store(url: &Url) -> object_store::Result<HttpStore> {
    let host = &url[..url::Position::BeforePath];
    HttpBuilder::new()
        .with_url(host)
        .with_client_options(ClientOptions::new().with_allow_http(url.scheme() == "http"))
        .build()
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use tokio::runtime::Handle;

    use super::*;

    #[tokio::test]
    async fn local_store_overrides_are_private() -> std::result::Result<(), Box<dyn Error>> {
        let runtime = RuntimeHandle::new(Handle::current(), Handle::current());
        let layers = ObjectStoreLayers {
            local: Some(DynamicObjectStoreRegistry::local_store()),
            ..Default::default()
        };
        let first = DynamicObjectStoreRegistry::new(runtime.clone(), layers.clone());
        let second = DynamicObjectStoreRegistry::new(runtime, layers);
        let url = Url::parse("file:///")?;
        let local = first.get_store(&url)?;
        assert!(Arc::ptr_eq(&local, &second.get_store(&url)?));

        let custom: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let replaced = first.register_store(&url, Arc::clone(&custom));
        assert!(replaced.is_some_and(|store| Arc::ptr_eq(&store, &local)));
        assert!(Arc::ptr_eq(&custom, &first.get_store(&url)?));
        assert!(Arc::ptr_eq(&local, &second.get_store(&url)?));
        first.deregister_store(&url)?;
        assert!(Arc::ptr_eq(&local, &second.get_store(&url)?));
        Ok(())
    }
}
