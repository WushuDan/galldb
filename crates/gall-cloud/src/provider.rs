use gall::error::Result;
use std::future::Future;
use std::pin::Pin;

/// Boxed future type alias used by [`CloudStorageProvider`] methods.
pub type CloudFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// Object-safe abstraction over cloud storage backends.
///
/// Implementations provide basic key-value operations (put/get/delete/list)
/// as async futures. The trait is object-safe via `Pin<Box<dyn Future>>`,
/// following the same pattern as `AsyncTrunk` in the core crate.
pub trait CloudStorageProvider: Send + Sync {
    fn put(&self, key: &str, data: &[u8]) -> CloudFuture<'_, ()>;
    fn get(&self, key: &str) -> CloudFuture<'_, Option<Vec<u8>>>;
    fn delete(&self, key: &str) -> CloudFuture<'_, ()>;
    fn list_keys(&self) -> CloudFuture<'_, Vec<String>>;
    fn provider_type(&self) -> &'static str;
}
