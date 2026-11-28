//! The cache backend config: which backend is used, and its settings.
//!
//! `rauthy_config` only reads `cache.backend` and hands it, with the `[cache]` table, to
//! [`parse_config`]. Each backend owns its config: a type implementing [`BackendConfig`], next to
//! the backend, which it parses from its own `[cache.<name>]` section in `parse_config(section)`.
//! `#[cache_backends]` generates [`registry`](super::registry) from the backend modules in
//! `cache/mod.rs`.
//!
//! Generic settings, like `cache.data_dir`, are not part of a backend's config.
//!
//! Config, startup and shutdown run once, so they use `dyn` and boxed futures. The cache calls
//! themselves go through the `CacheClient` enum without either.

use super::{CacheClient, registry};
use crate::rauthy_config::Vars;
use futures_util::future::BoxFuture;
use rauthy_error::ErrorResponse;
use std::fmt::Debug;
use tracing::warn;

/// The backend used when `cache.backend` is not set.
const DEFAULT_BACKEND: &str = "hiqlite";

/// Parses a backend's `[cache.<name>]` section (empty if not given). Panics on invalid values
/// or unknown keys, like the rest of the config.
pub(crate) type ParseFn = fn(toml::Table) -> Box<dyn BackendConfig>;

/// A backend from `cache/be/`. `parse` is `None` if this build does not include it: its name
/// is known anyway, so its config is warned about instead of rejected as unknown.
pub(crate) struct Registered {
    pub name: &'static str,
    pub parse: Option<ParseFn>,
}

/// A backend's config, parsed from its `[cache.<name>]` section.
pub trait BackendConfig: Debug + Send + Sync {
    /// The `cache.backend` value.
    fn name(&self) -> &'static str;

    /// Whether several Rauthy nodes share this cache, without hiqlite (with hiqlite, it follows
    /// from its `nodes`). A node that is not part of an HA cluster is always the primary node.
    fn ha_cluster(&self) -> bool {
        true
    }

    /// Whether this node is the primary node of an HA cluster, without hiqlite (with hiqlite,
    /// it is node 1): the one node that runs the one-time work on startup. Only asked if
    /// [`ha_cluster`](Self::ha_cluster) is `true`, so a backend that can be HA decides it from its
    /// own config.
    fn primary_node(&self, _vars: &Vars) -> bool {
        false
    }

    /// Whether it can replicate between regions, for `multi_region.region`.
    fn supports_multi_region(&self) -> bool {
        false
    }

    /// Whether hiqlite must be started for it.
    fn needs_hiqlite(&self) -> bool {
        false
    }

    /// Checks that need other parts of the config.
    fn validate(&self, _vars: &Vars) {}

    /// Starts the backend.
    fn start<'a>(
        &'a self,
        ctx: &'a StartCtx<'a>,
    ) -> BoxFuture<'a, Result<CacheClient, ErrorResponse>>;
}

/// What the backends get at startup from outside their own config.
pub struct StartCtx<'a> {
    /// `multi_region.region`
    pub region: Option<&'a str>,
    /// The data dir: `cluster.data_dir` with hiqlite, `cache.data_dir` without.
    pub data_dir: &'a str,
}

/// The config before `cache.backend` is parsed: the default backend. In a build without
/// it, a placeholder that fails when used, the same way as parsing it would.
#[must_use]
pub fn default_config() -> Box<dyn BackendConfig> {
    match registry()
        .into_iter()
        .find(|b| b.name == DEFAULT_BACKEND)
        .and_then(|b| b.parse)
    {
        Some(parse) => parse(toml::Table::new()),
        None => Box::new(NotBuilt(DEFAULT_BACKEND)),
    }
}

/// Parses `cache.backend` (`name`, the default backend if `None`) and the backend's
/// `[cache.<name>]` section from `cache`, the `[cache]` table. The sections of all registered
/// backends are taken out of it; those of the other backends are ignored with a warning.
pub(crate) fn parse_config(name: Option<&str>, cache: &mut toml::Table) -> Box<dyn BackendConfig> {
    let name = name.unwrap_or(DEFAULT_BACKEND);
    let backends = registry();
    let Some(backend) = backends.iter().find(|b| b.name == name) else {
        let names = backends.iter().map(|b| b.name).collect::<Vec<_>>();
        panic!("`cache.backend` must be one of: {}", names.join(", "));
    };
    let Some(parse) = backend.parse else {
        panic!(
            "`cache.backend = {name}` requires Rauthy to be built with the `cache_be_{name}` \
            feature"
        );
    };

    let mut section = toml::Table::new();
    for b in &backends {
        let s = crate::rauthy_config::t_table(cache, b.name);
        if b.name == name {
            section = s;
        } else if !s.is_empty() {
            warn!(
                "`[cache.{}]` is only used with `cache.backend = {}` - ignoring it",
                b.name, b.name
            );
        }
    }
    parse(section)
}

/// See [`default_config`].
#[derive(Debug)]
struct NotBuilt(&'static str);

impl BackendConfig for NotBuilt {
    fn name(&self) -> &'static str {
        self.0
    }

    fn needs_hiqlite(&self) -> bool {
        self.0 == "hiqlite"
    }

    fn start<'a>(
        &'a self,
        _ctx: &'a StartCtx<'a>,
    ) -> BoxFuture<'a, Result<CacheClient, ErrorResponse>> {
        panic!(
            "`cache.backend = {}` requires Rauthy to be built with the `cache_be_{}` \
            feature",
            self.0, self.0
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(name: &str, src: &str) -> (Box<dyn BackendConfig>, toml::Table) {
        let mut cache: toml::Table = toml::from_str(src).unwrap();
        let config = parse_config(Some(name), &mut cache);
        (config, cache)
    }

    /// The panic message of `f`.
    fn panic_msg(f: impl FnOnce() + std::panic::UnwindSafe) -> String {
        let err = std::panic::catch_unwind(f).expect_err("must panic");
        err.downcast_ref::<String>()
            .cloned()
            .or_else(|| err.downcast_ref::<&str>().map(ToString::to_string))
            .unwrap_or_default()
    }

    /// A `[<name>]` section of `[cache]` for every registered backend except `selected`, taken from
    /// the registry, so a new backend needs no change here. The content does not matter: the
    /// sections of other backends are only removed.
    #[cfg(feature = "cache_be_hiqlite")]
    fn other_backend_sections(selected: &str) -> String {
        registry()
            .iter()
            .filter(|b| b.name != selected)
            .flat_map(|b| ["\n[", b.name, "]\nsome_key = 1\n"])
            .collect()
    }

    #[cfg(feature = "cache_be_hiqlite")]
    #[test]
    fn hiqlite_ignores_the_config_of_other_backends() {
        let src = format!("data_dir = 'x'\n{}", other_backend_sections("hiqlite"));
        let (config, cache) = parse("hiqlite", &src);
        assert_eq!(config.name(), "hiqlite");
        assert!(config.needs_hiqlite());
        assert!(!config.supports_multi_region());
        // the backend sections are taken out of `[cache]`
        assert_eq!(cache.keys().collect::<Vec<_>>(), ["data_dir"]);
    }

    #[test]
    fn default_is_hiqlite() {
        let config = default_config();
        assert_eq!(config.name(), "hiqlite");
        assert!(config.needs_hiqlite());
    }

    #[test]
    fn unknown_backend_lists_all_registered() {
        let names = registry()
            .iter()
            .map(|b| b.name)
            .collect::<Vec<_>>()
            .join(", ");
        assert_eq!(
            panic_msg(|| {
                parse("memcached", "");
            }),
            format!("`cache.backend` must be one of: {names}")
        );
    }

    /// Every registered backend that this build does not include.
    #[test]
    fn backend_missing_from_the_build() {
        for name in registry()
            .iter()
            .filter(|b| b.parse.is_none())
            .map(|b| b.name)
        {
            let msg = panic_msg(|| {
                parse(name, "");
            });
            assert!(
                msg.contains(&format!("built with the `cache_be_{name}` feature")),
                "{name}: {msg}"
            );
        }
    }
}
