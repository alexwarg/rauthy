//! The cache and cluster abstraction.
//!
//! Callers only use [`CacheClient`], via `DB::cache()`. All of its methods are inherent, so no
//! trait has to be imported:
//!
//! - the typed API (`get`, `put`, `get_remove`), which encodes values with bincode in its
//!   `legacy()` config, the same encoding hiqlite uses for its own typed API, so both stay
//!   compatible with existing data,
//! - [`Cached`] values (`get_cached`), the same bytes read in place: decoded borrowing from the
//!   backend's buffer, without allocating an owned value,
//! - the bytes and counter API with generic keys,
//! - everything else forwarded to the backend selected at startup, see "Backends" below.
//!
//! Backends implement two traits, the contract `CacheClient` dispatches to:
//!
//! - [`KVCache`]: key / value storage and counters, per [`Cache`], with raw byte values and
//!   concrete key types.
//! - [`ClusterBus`]: the event bus and leadership. Payloads are generic, like with hiqlite, and
//!   each backend keeps its own wire format for them.
//!
//! The generic methods are `get_snapshot`, `notify` and `listen`.
//!
//! [`CacheBackend`] combines both. Both traits are declared through `cache_trait!`, which also
//! generates the forwarding methods on `CacheClient` from the same method list.
//!
//! The traits return `impl Future + Send` instead of boxed futures, so a call allocates nothing
//! and the dispatch can be inlined. Implementations use `async fn`, or return the future of the
//! client they wrap. The price: the traits are not dyn-compatible, so `CacheClient` knows its
//! backends at compile time, see "Backends" below.
//!
//! The backend traits only need to be imported to implement a backend or to call one directly,
//! e.g. in its tests.
//!
//! # Backends
//!
//! A backend is one file, `cache/be/<name>.rs`, built with the feature `cache_be_<name>`, and one
//! line `pub mod <name>;` in `mod be` below. `<name>` is also its `database.cache_backend` value
//! and its `[cluster.<name>]` section. From the module list, `#[cache_backends]` (in
//! `rauthy-derive`) gates each module with its feature and generates what depends on which
//! backends are built: [`CacheClient`], `dispatch!` and `registry()`.
//!
//! - One backend: `CacheClient` holds it as it is, and `dispatch!` returns its futures as they are,
//!   so a call costs what calling the backend directly costs.
//! - Several: `CacheClient` is an enum of them, boxed, and `dispatch!` matches and awaits the call
//!   in an `async` block, one layer (about 80 bytes in the caller's future), no allocation.
//!
//! `cargo expand -p rauthy-data cache` shows the generated code.
//!
//! # Adding a backend
//!
//! 1. `cache/be/<name>.rs` with
//!    - `pub struct Backend`, implementing [`KVCache`] and [`ClusterBus`],
//!    - its config, implementing [`BackendConfig`], whose `start` returns
//!      `CacheClient::from(backend)`,
//!    - `pub(crate) fn parse_config(section: toml::Table) -> Box<dyn BackendConfig>`, which parses
//!      its `[cluster.<name>]` section.
//! 2. `pub mod <name>;` in `mod be` below.
//! 3. The feature `cache_be_<name>` in `src/data/Cargo.toml`, with the backend's dependencies,
//!    forwarded in `src/bin/Cargo.toml`.
//! 4. Its own docs page under "High Availability" in the book, with its `[cluster.<name>]` config.

mod config;

use crate::database::Cache;
use bytes::Bytes;
pub(crate) use config::parse_config;
pub use config::{BackendConfig, StartCtx, default_config};
use rauthy_error::{ErrorResponse, ErrorResponseType};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::time::Duration;

/// The cache backends, one line each: `be/<name>.rs`, built with the feature `cache_be_<name>`.
/// `#[cache_backends]` generates [`CacheClient`], `dispatch!` and `registry()` from them, see
/// "Backends" above.
#[rauthy_derive::cache_backends]
pub mod be {
    use super::*;

    pub mod hiqlite;
    pub mod vkv;
}

#[allow(
    dead_code,
    reason = "used by the key / value backends, unused with hiqlite alone"
)]
impl Cache {
    /// Stable 2-character code for the keys of the key / value backends, independent of the
    /// variant order and of hiqlite's `hiqlite_cache_index()`. Must be exactly 2 characters out of
    /// `[a-z0-9]` and unique per cache. The fixed length guarantees that no code is a prefix of
    /// another one, which the `SCAN` patterns rely on.
    pub(crate) fn str_key(self) -> &'static str {
        match self {
            Cache::Atproto => "at",
            Cache::App => "ap",
            Cache::AuthCode => "ac",
            Cache::DeviceCode => "dc",
            Cache::AuthProviderCallback => "pc",
            Cache::ClientDynamic => "cd",
            Cache::ClientEphemeral => "ce",
            Cache::ClientSecret => "cs",
            Cache::DPoPNonce => "dn",
            Cache::JwksRemote => "jr",
            Cache::ThemeTs => "tt",
            Cache::Html => "ht",
            Cache::IpBlacklist => "ib",
            Cache::IpRateLimit => "ir",
            Cache::Session => "se",
            Cache::PoW => "pw",
            Cache::User => "us",
            Cache::Webauthn => "wa",
            Cache::PAM => "pa",
            Cache::ToS => "ts",
            Cache::EmailRateLimit => "er",
            Cache::CredStuffDetect => "cr",
            Cache::OneTimePassword => "ot",
            Cache::ConsentContent => "co",
        }
    }
}

/// Every cache, e.g. for backends that walk all of them. `tests::all_contains_every_variant`
/// checks it against hiqlite's list.
#[allow(dead_code, reason = "used by backends that walk all caches")]
pub(crate) const ALL_CACHES: [Cache; 24] = [
    Cache::Atproto,
    Cache::App,
    Cache::AuthCode,
    Cache::DeviceCode,
    Cache::AuthProviderCallback,
    Cache::ClientDynamic,
    Cache::ClientEphemeral,
    Cache::ClientSecret,
    Cache::DPoPNonce,
    Cache::JwksRemote,
    Cache::ThemeTs,
    Cache::Html,
    Cache::IpBlacklist,
    Cache::IpRateLimit,
    Cache::Session,
    Cache::PoW,
    Cache::User,
    Cache::Webauthn,
    Cache::PAM,
    Cache::ToS,
    Cache::EmailRateLimit,
    Cache::CredStuffDetect,
    Cache::OneTimePassword,
    Cache::ConsentContent,
];

/// Keys up to this length are joined on the stack by [`CacheKey::key_str`].
pub const KEY_INLINE: usize = 128;

/// A cache key: one or more string parts, joined without a separator. Each backend builds from
/// the parts the key it needs, without an intermediate `String`:
///
/// - `&str`, `&String`, `String`, `Cow<str>`: a key in one piece,
/// - tuples of 2 to 8 `AsRef<str>` parts: a composite key, e.g. a prefix and an id. A key function
///   returns its parts instead of a `format!`ed `String`; where an owned key is needed (e.g. for
///   [`DB::cache_delete_delayed`](crate::database::DB::cache_delete_delayed)), it calls
///   [`CacheKey::into_string`].
pub trait CacheKey: Send + Sync {
    /// Calls `f` with each part, in order.
    fn parts(&self, f: &mut impl FnMut(&str));

    /// The length of the joined key in bytes.
    fn key_len(&self) -> usize {
        let mut len = 0;
        self.parts(&mut |p| len += p.len());
        len
    }

    /// The key as one owned `String`: an owned key moves, parts are joined into one allocation
    /// of the exact size.
    fn into_string(self) -> String
    where
        Self: Sized,
    {
        let mut out = String::with_capacity(self.key_len());
        self.parts(&mut |p| out.push_str(p));
        out
    }

    /// The key as one `&str`: a key in one piece is borrowed, parts are joined on the stack
    /// (on the heap beyond [`KEY_INLINE`] bytes).
    fn key_str(&self) -> KeyStr<'_> {
        let len = self.key_len();
        if len > KEY_INLINE {
            let mut out = String::with_capacity(len);
            self.parts(&mut |p| out.push_str(p));
            return KeyStr::Heap(out);
        }
        let mut buf = [0u8; KEY_INLINE];
        let mut at = 0;
        self.parts(&mut |p| {
            buf[at..at + p.len()].copy_from_slice(p.as_bytes());
            at += p.len();
        });
        KeyStr::Inline { buf, len }
    }
}

/// A joined [`CacheKey`], see [`CacheKey::key_str`].
pub enum KeyStr<'a> {
    Borrowed(&'a str),
    Inline { buf: [u8; KEY_INLINE], len: usize },
    Heap(String),
}

impl KeyStr<'_> {
    /// The key.
    ///
    /// # Panics
    ///
    /// Never: the inline bytes are whole `str` parts, joined.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(s) => s,
            Self::Inline { buf, len } => {
                std::str::from_utf8(&buf[..*len]).expect("joined from whole str parts")
            }
            Self::Heap(s) => s,
        }
    }
}

impl CacheKey for str {
    fn parts(&self, f: &mut impl FnMut(&str)) {
        f(self);
    }

    fn key_len(&self) -> usize {
        self.len()
    }

    fn key_str(&self) -> KeyStr<'_> {
        KeyStr::Borrowed(self)
    }
}

impl CacheKey for String {
    fn parts(&self, f: &mut impl FnMut(&str)) {
        f(self);
    }

    fn key_len(&self) -> usize {
        self.len()
    }

    fn into_string(self) -> String {
        self
    }

    fn key_str(&self) -> KeyStr<'_> {
        KeyStr::Borrowed(self)
    }
}

impl CacheKey for Cow<'_, str> {
    fn parts(&self, f: &mut impl FnMut(&str)) {
        f(self);
    }

    fn key_len(&self) -> usize {
        self.len()
    }

    fn into_string(self) -> String {
        self.into_owned()
    }

    fn key_str(&self) -> KeyStr<'_> {
        KeyStr::Borrowed(self)
    }
}

impl<T: CacheKey + ?Sized> CacheKey for &T {
    fn parts(&self, f: &mut impl FnMut(&str)) {
        (**self).parts(f);
    }

    fn key_len(&self) -> usize {
        (**self).key_len()
    }

    fn key_str(&self) -> KeyStr<'_> {
        (**self).key_str()
    }
}

/// `CacheKey` for tuples of `AsRef<str>` parts.
macro_rules! tuple_keys {
    ($(($($part:ident),+))+) => {
        $(
            impl<$($part: AsRef<str> + Send + Sync),+> CacheKey for ($($part,)+) {
                #[allow(non_snake_case, reason = "the parts are named after their types")]
                fn parts(&self, f: &mut impl FnMut(&str)) {
                    let ($($part,)+) = self;
                    $(f($part.as_ref());)+
                }
            }
        )+
    };
}

tuple_keys! {
    (A, B)
    (A, B, C)
    (A, B, C, D)
    (A, B, C, D, E)
    (A, B, C, D, E, F)
    (A, B, C, D, E, F, G)
    (A, B, C, D, E, F, G, H)
}

/// The bound for values a backend decodes: [`KVCache::get_snapshot`], [`ClusterBus::listen`].
/// A named trait because `cache_trait!` takes a single path per generic bound. `Send`, since a
/// backend may hold decoded values across awaits.
pub trait DecodeValue: DeserializeOwned + Send {}

impl<T: DeserializeOwned + Send> DecodeValue for T {}

/// The bound for values a backend encodes: [`ClusterBus::notify`]. `Sync`, since the payload is
/// borrowed across awaits.
pub trait EncodeValue: Serialize + Sync {}

impl<T: Serialize + Sync> EncodeValue for T {}

/// Declares a backend trait and the matching forwarding methods on [`CacheClient`] from one
/// method list, so a new method is written once and cannot be forgotten in the forwarding.
///
/// Each method is written like an `async fn` without `async`:
///
/// - `vis fn name(&self, arg: Ty, ..) -> Ret;` declares `fn name(&self, arg: Ty, ..) -> impl
///   Future<Output = Ret> + Send;` in the trait.
/// - `vis fn name(&self, arg: Ty, ..) -> Ret = expr;` does the same with `expr` as the default
///   result. The default cannot use `self` (macro hygiene), arguments it ignores are fine.
///
/// `vis` is the visibility of the inherent `async fn name` on `CacheClient`, which forwards to
/// the active backend, defaults included, so a backend's override is always called. The trait
/// method itself is public, like every trait method. Doc comments go to both.
///
/// Generic methods take one path per bound: `fn name<V: Bound>(&self, ..) -> Ret;`, combine
/// several bounds into a trait like [`DecodeValue`]. Arguments must be plain identifiers,
/// since they are passed on by name. The supertraits are fixed to `Send + Sync`.
macro_rules! cache_trait {
    (
        @decl [$($meta:tt)*] $name:ident [$($gen:ident: $bound:path),*]
        [$($arg:ident: $ty:ty),*] $ret:ty
    ) => {
        $($meta)*
        fn $name<$($gen: $bound),*>(&self $(, $arg: $ty)*) -> impl Future<Output = $ret> + Send;
    };
    (
        @decl [$($meta:tt)*] $name:ident [$($gen:ident: $bound:path),*]
        [$($arg:ident: $ty:ty),*] $ret:ty = $default:expr
    ) => {
        $($meta)*
        fn $name<$($gen: $bound),*>(&self $(, $arg: $ty)*) -> impl Future<Output = $ret> + Send {
            $(let _ = &$arg;)*
            async move { $default }
        }
    };

    (
        $(#[$trait_meta:meta])*
        $vis:vis trait $trait:ident: Send + Sync {
            $(
                $(#[$meta:meta])*
                $mvis:vis fn $name:ident $(<$($gen:ident: $bound:path),+>)?
                    (&self $(, $arg:ident: $ty:ty)* $(,)?) -> $ret:ty
                    $(= $default:expr)?;
            )*
        }
    ) => {
        $(#[$trait_meta])*
        $vis trait $trait: Send + Sync {
            $(
                cache_trait!(
                    @decl [$(#[$meta])*] $name [$($($gen: $bound),+)?] [$($arg: $ty),*] $ret
                    $(= $default)?
                );
            )*
        }

        impl CacheClient {
            $(
                $(#[$meta])*
                $mvis fn $name $(<$($gen: $bound),+>)? (&self $(, $arg: $ty)*)
                    -> impl Future<Output = $ret> + Send
                {
                    dispatch!(self, b => b.$name($($arg),*))
                }
            )*
        }
    };
}

cache_trait! {
    /// Key / value storage with raw byte values. Methods that take a key are prefixed with `raw_`
    /// and take a concrete key type. [`CacheClient`] provides them under the usual names with
    /// generic keys and typed values.
    ///
    /// Keys are handed over as a [`CacheKey`], borrowed or in parts as the caller has them: a
    /// backend builds from it exactly what it needs. Hiqlite needs an owned `String`
    /// ([`CacheKey::into_string`]: an owned key moves, anything else is joined into one
    /// allocation), vkv a `&str` ([`CacheKey::key_str`]: joined on the stack), redis its prefixed
    /// key ([`CacheKey::parts`]).
    pub trait KVCache: Send + Sync {
        /// `Bytes`, so a backend can hand out its stored value without copying it.
        pub(crate) fn raw_get<K: CacheKey>(
            &self,
            cache: Cache,
            key: K,
        ) -> Result<Option<Bytes>, ErrorResponse>;

        /// `ttl` in seconds from now. `None` keeps the value until it is deleted or evicted.
        pub(crate) fn raw_put<K: CacheKey>(
            &self,
            cache: Cache,
            key: K,
            value: Vec<u8>,
            ttl: Option<i64>,
        ) -> Result<(), ErrorResponse>;

        /// Gets and removes a value atomically.
        pub(crate) fn raw_get_remove<K: CacheKey>(
            &self,
            cache: Cache,
            key: K,
        ) -> Result<Option<Bytes>, ErrorResponse>;

        pub(crate) fn raw_delete<K: CacheKey>(
            &self,
            cache: Cache,
            key: K,
        ) -> Result<(), ErrorResponse>;

        pub(crate) fn raw_counter_get<K: CacheKey>(
            &self,
            cache: Cache,
            key: K,
        ) -> Result<Option<i64>, ErrorResponse>;

        /// Adds `value` to the counter and returns the new value.
        pub(crate) fn raw_counter_add<K: CacheKey>(
            &self,
            cache: Cache,
            key: K,
            value: i64,
        ) -> Result<i64, ErrorResponse>;

        pub(crate) fn raw_counter_del<K: CacheKey>(
            &self,
            cache: Cache,
            key: K,
        ) -> Result<(), ErrorResponse>;

        /// Clears all values of `cache`. Its counters stay, like with hiqlite's `clear_cache`,
        /// e.g. the failed-login counters in [`Cache::IpBlacklist`].
        pub fn clear_cache(&self, cache: Cache) -> Result<(), ErrorResponse>;

        /// Clears all values and counters of every cache.
        pub fn clear_cache_all(&self) -> Result<(), ErrorResponse>;

        pub fn is_healthy_cache(&self) -> Result<(), ErrorResponse>;

        /// All values of `cache` (not its counters), decoded as `V`. A copy frozen in time:
        /// entries that expire later are still in it.
        ///
        /// Generic, since hiqlite only offers a typed snapshot.
        pub fn get_snapshot<V: DecodeValue>(
            &self,
            cache: Cache,
        ) -> Result<BTreeMap<String, V>, ErrorResponse>;
    }
}

/// The typed and generic-key API on top of the `raw_` methods. Values are encoded before the
/// returned future, so they need not be `Send` or `Sync`. Keys are a [`CacheKey`]: `&str` or
/// `&String` where the key is still needed afterwards, an owned `String` where it is not, or
/// the parts of a composite key, e.g. `(IDX_USERS, "_", id)`, so that no `format!` is needed.
/// Nothing is copied here; see [`KVCache`] for what each backend does with the key.
impl CacheClient {
    pub fn get<V>(
        &self,
        cache: Cache,
        key: impl CacheKey,
    ) -> impl Future<Output = Result<Option<V>, ErrorResponse>> + Send
    where
        V: DeserializeOwned,
    {
        futures_util::FutureExt::map(self.raw_get(cache, key), |r| r.and_then(decode_opt))
    }

    /// `ttl` in seconds from now. `None` keeps the value until it is deleted or evicted.
    pub fn put<V>(
        &self,
        cache: Cache,
        key: impl CacheKey,
        value: &V,
        ttl: Option<i64>,
    ) -> impl Future<Output = Result<(), ErrorResponse>> + Send
    where
        V: Serialize + ?Sized,
    {
        match encode(value) {
            Ok(bytes) => futures_util::future::Either::Left(self.raw_put(cache, key, bytes, ttl)),
            Err(err) => futures_util::future::Either::Right(futures_util::future::ready(Err(err))),
        }
    }

    /// Gets and removes a value atomically.
    pub fn get_remove<V>(
        &self,
        cache: Cache,
        key: impl CacheKey,
    ) -> impl Future<Output = Result<Option<V>, ErrorResponse>> + Send
    where
        V: DeserializeOwned,
    {
        futures_util::FutureExt::map(self.raw_get_remove(cache, key), |r| r.and_then(decode_opt))
    }

    /// The value under `key`, read in place: see [`Cached`]. Decoding happens on
    /// [`Cached::view`].
    pub fn get_cached<T>(
        &self,
        cache: Cache,
        key: impl CacheKey,
    ) -> impl Future<Output = Result<Option<Cached<T>>, ErrorResponse>> + Send
    where
        T: CacheView,
    {
        futures_util::TryFutureExt::map_ok(self.raw_get(cache, key), |v| v.map(Cached::new))
    }

    pub fn get_bytes(
        &self,
        cache: Cache,
        key: impl CacheKey,
    ) -> impl Future<Output = Result<Option<Bytes>, ErrorResponse>> + Send {
        self.raw_get(cache, key)
    }

    pub fn put_bytes(
        &self,
        cache: Cache,
        key: impl CacheKey,
        value: Vec<u8>,
        ttl: Option<i64>,
    ) -> impl Future<Output = Result<(), ErrorResponse>> + Send {
        self.raw_put(cache, key, value, ttl)
    }

    pub fn get_remove_bytes(
        &self,
        cache: Cache,
        key: impl CacheKey,
    ) -> impl Future<Output = Result<Option<Bytes>, ErrorResponse>> + Send {
        self.raw_get_remove(cache, key)
    }

    pub fn delete(
        &self,
        cache: Cache,
        key: impl CacheKey,
    ) -> impl Future<Output = Result<(), ErrorResponse>> + Send {
        self.raw_delete(cache, key)
    }

    pub fn counter_get(
        &self,
        cache: Cache,
        key: impl CacheKey,
    ) -> impl Future<Output = Result<Option<i64>, ErrorResponse>> + Send {
        self.raw_counter_get(cache, key)
    }

    /// Adds `value` to the counter and returns the new value.
    pub fn counter_add(
        &self,
        cache: Cache,
        key: impl CacheKey,
        value: i64,
    ) -> impl Future<Output = Result<i64, ErrorResponse>> + Send {
        self.raw_counter_add(cache, key, value)
    }

    pub fn counter_del(
        &self,
        cache: Cache,
        key: impl CacheKey,
    ) -> impl Future<Output = Result<(), ErrorResponse>> + Send {
        self.raw_counter_del(cache, key)
    }
}

cache_trait! {
    /// The cluster-wide event bus and leadership.
    pub trait ClusterBus: Send + Sync {
        /// Publishes `payload` to all nodes, including this one.
        pub fn notify<P: EncodeValue>(&self, payload: &P) -> Result<(), ErrorResponse>;

        /// Waits for the next payload published via [`ClusterBus::notify`], decoded as `T`.
        pub fn listen<T: DecodeValue>(&self) -> Result<T, ErrorResponse>;

        /// `true` if this node is the current leader, which runs the leader-only scheduled jobs.
        pub fn is_leader(&self) -> bool;

        /// Gives up leadership on shutdown, so another node takes over right away.
        pub fn release_leader(&self) -> Result<(), ErrorResponse> = Ok(());

        /// Stops the backend on shutdown, after [`ClusterBus::release_leader`]. Hiqlite is shut
        /// down by `DB::shutdown()` instead, since it may be the database as well.
        pub fn shutdown(&self) -> Result<(), ErrorResponse> = Ok(());

        /// Waits until this node is in sync with the cluster. A no-op for backends without a
        /// local replica.
        pub fn wait_for_cluster_sync_timeout(
            &self,
            timeout: Duration,
        ) -> Result<(), ErrorResponse> = Ok(());
    }
}

/// A complete cache backend.
pub trait CacheBackend: KVCache + ClusterBus {}

impl<T: KVCache + ClusterBus> CacheBackend for T {}

/// Encodes a cache value. Same format as hiqlite's own typed API.
fn encode<V: Serialize + ?Sized>(value: &V) -> Result<Vec<u8>, ErrorResponse> {
    bincode_next::serde::encode_to_vec(value, bincode_next::config::legacy()).map_err(|err| {
        ErrorResponse::new(
            ErrorResponseType::Internal,
            format!("Encoding a cache value: {err}"),
        )
    })
}

/// Decodes a cache value written by [`encode`] or by hiqlite's own typed API.
fn decode<V: DeserializeOwned>(bytes: &[u8]) -> Result<V, ErrorResponse> {
    bincode_next::serde::decode_from_slice(bytes, bincode_next::config::legacy())
        .map(|(value, _)| value)
        .map_err(|err| {
            ErrorResponse::new(
                ErrorResponseType::Database,
                format!("Decoding a cache value: {err}"),
            )
        })
}

fn decode_opt<V: DeserializeOwned>(bytes: Option<Bytes>) -> Result<Option<V>, ErrorResponse> {
    bytes.map(|b| decode(&b)).transpose()
}

/// Decodes a cache value borrowing from `bytes`: strings point into them, nothing is allocated.
fn decode_borrowed<'a, V: Deserialize<'a>>(bytes: &'a [u8]) -> Result<V, ErrorResponse> {
    bincode_next::serde::borrow_decode_from_slice(bytes, bincode_next::config::legacy())
        .map(|(value, _)| value)
        .map_err(|err| {
            ErrorResponse::new(
                ErrorResponseType::Database,
                format!("Decoding a cache value: {err}"),
            )
        })
}

/// A type that can be read from the cache in place. `Ref` is a view of it with the same serde
/// layout, field for field, with `&str` where `Self` has `String` (serde encodes both alike). So
/// a value written by [`CacheClient::put`] reads as a `Ref`, and a [`Cached::encode`]d one reads
/// as `Self`: the stored bytes and keys stay the same.
pub trait CacheView: Serialize {
    type Ref<'a>: Deserialize<'a>;
}

/// A cache value kept as the bytes the backend handed out (vkv: the stored value itself, hiqlite:
/// its copy). [`Cached::view`] decodes them in place, unlike [`CacheClient::get`], which
/// allocates every string of an owned value.
pub struct Cached<T> {
    bytes: Bytes,
    _value: PhantomData<fn() -> T>,
}

impl<T: CacheView> Cached<T> {
    fn new(bytes: Bytes) -> Self {
        Self {
            bytes,
            _value: PhantomData,
        }
    }

    /// Encodes `value` the way [`CacheClient::put`] does, e.g. to cache it after a database
    /// lookup and read it like a cached one.
    pub fn encode(value: &T) -> Result<Self, ErrorResponse> {
        Ok(Self::new(Bytes::from(encode(value)?)))
    }

    /// The value, decoded borrowing from the bytes: no allocation. Each call decodes again, in
    /// time linear in the number of fields, so keep the view while it is needed.
    pub fn view(&self) -> Result<T::Ref<'_>, ErrorResponse> {
        decode_borrowed(&self.bytes)
    }

    /// The encoded value, e.g. for [`CacheClient::put_bytes`].
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::database::Cache;

    pub(crate) const ALL: [Cache; 24] = super::ALL_CACHES;

    /// Makes sure `ALL` contains every variant: hiqlite's derive lists all of them.
    #[test]
    fn all_contains_every_variant() {
        use hiqlite::CacheVariants;

        let names = Cache::hiqlite_cache_names();
        assert_eq!(ALL.len(), names.len());
        for (idx, cache) in ALL.iter().enumerate() {
            assert_eq!(names.index(idx), Some(&cache.hiqlite_cache_name()));
        }
    }

    #[test]
    fn str_keys_are_unique_and_well_formed() {
        use std::collections::HashSet;

        let mut seen = HashSet::new();
        for cache in ALL {
            let code = cache.str_key();
            assert_eq!(code.len(), 2, "{cache:?}: {code}");
            assert!(
                code.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit()),
                "{cache:?}: {code}"
            );
            assert!(seen.insert(code), "duplicate str_key {code} for {cache:?}");
        }
    }

    /// The typed API must stay byte-compatible with hiqlite's own typed API (bincode, `legacy()`
    /// config: fixed-width little-endian integers, `u64` length prefixes), which existing on-disk
    /// cache data was written with. Pins the exact bytes, so a codec change cannot slip through.
    #[test]
    fn codec_is_bincode_legacy() {
        let bytes = super::encode(&("ab", 1u32)).unwrap();
        assert_eq!(bytes, [2, 0, 0, 0, 0, 0, 0, 0, b'a', b'b', 1, 0, 0, 0]);

        let back: (String, u32) = super::decode(&bytes).unwrap();
        assert_eq!(back, ("ab".to_string(), 1));

        assert!(super::decode::<(String, u32)>(&bytes[..9]).is_err());
    }

    #[test]
    fn cache_key_parts_join_without_copies_where_possible() {
        use super::{CacheKey, KEY_INLINE, KeyStr};
        use std::borrow::Cow;

        let id = String::from("u-1");
        let key = ("users_", "_", id.as_str());
        assert_eq!(key.key_len(), 10);
        assert_eq!(key.into_string(), "users__u-1");
        assert!(matches!(key.key_str(), KeyStr::Inline { .. }));
        assert_eq!(key.key_str().as_str(), "users__u-1");

        // a key in one piece is borrowed, an owned one moves
        assert!(matches!("plain".key_str(), KeyStr::Borrowed("plain")));
        assert!(matches!(id.key_str(), KeyStr::Borrowed("u-1")));
        let ptr = id.as_ptr();
        let moved = id.into_string();
        assert_eq!(moved.as_ptr(), ptr, "moved, not copied");
        assert_eq!(Cow::Borrowed("c").into_string(), "c");

        // beyond the inline buffer: on the heap, same key
        let long = "x".repeat(KEY_INLINE);
        let key = ("p:", long.as_str());
        assert!(matches!(key.key_str(), KeyStr::Heap(_)));
        assert_eq!(key.key_str().as_str(), format!("p:{long}"));

        // multi-byte parts stay whole
        assert_eq!(("grüße/", "ü").key_str().as_str(), "grüße/ü");
    }

    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct Owned {
        name: String,
        alias: Option<String>,
        none: Option<String>,
        n: i64,
    }

    #[derive(serde::Serialize, serde::Deserialize, Debug, PartialEq)]
    struct Ref<'a> {
        name: &'a str,
        #[serde(borrow)]
        alias: Option<&'a str>,
        #[serde(borrow)]
        none: Option<&'a str>,
        n: i64,
    }

    impl super::CacheView for Owned {
        type Ref<'a> = Ref<'a>;
    }

    /// A view reads what the typed API wrote, borrowing its strings from the cached bytes, and
    /// encodes to the same bytes.
    #[test]
    fn cached_view_reads_typed_values_in_place() {
        let owned = Owned {
            name: "ada".to_string(),
            alias: Some("countess".to_string()),
            none: None,
            n: -7,
        };
        let bytes = super::encode(&owned).unwrap();
        let cached = super::Cached::<Owned>::new(bytes::Bytes::from(bytes.clone()));
        let view = cached.view().unwrap();
        assert_eq!(
            view,
            Ref {
                name: "ada",
                alias: Some("countess"),
                none: None,
                n: -7
            }
        );
        let range = cached.bytes().as_ptr_range();
        assert!(range.contains(&view.name.as_ptr()), "borrowed, not copied");
        assert_eq!(super::encode(&view).unwrap(), bytes);
        assert_eq!(
            super::Cached::encode(&owned).unwrap().bytes().as_ref(),
            bytes
        );

        let cut = super::Cached::<Owned>::new(bytes::Bytes::from(bytes[..9].to_vec()));
        assert!(cut.view().is_err());
    }
}
