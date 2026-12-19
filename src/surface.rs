//! Tessera's machine-readable surface, as printed by `tesserax --cli-json`.
//!
//! Tessera owns the facts this module exposes: which HTTP routes belong to which workload, which
//! routes generate text, and which `[serve]` and `[weights.extra]` keys a shared recipe may set.
//! The daemon asks the installed engine at start ([`crate::machine::read_workload_routes`]).
//! Everything else reads the copy pinned at `schema/tessera/cli.json`, which
//! `scripts/tessera-cli-json.sh --check` keeps byte-identical to the release asset of the
//! version in `schema/tessera/VERSION`. Engines older than schema 1 print no routes, so the
//! pinned routes are their fallback table.
//!
//! Do not copy these lists anywhere else in the cli: read them from here.

use serde::Deserialize;
use std::collections::BTreeSet;
use std::sync::LazyLock;

/// `tesserax --cli-json` of the pinned Tessera release.
pub const PINNED_CLI_JSON: &str = include_str!("../schema/tessera/cli.json");

/// Tessera release the pinned `cli.json` comes from.
pub fn pinned_tessera_version() -> &'static str {
    include_str!("../schema/tessera/VERSION").trim()
}

/// First `cli.json` schema that carries `routes`, `backends` and `recipe`.
pub const MIN_SURFACE_SCHEMA: u64 = 1;

#[derive(Deserialize)]
struct RawSurface {
    #[serde(default)]
    schema: Option<u64>,
    #[serde(default)]
    routes: Option<Vec<RawRoute>>,
    #[serde(default)]
    recipe: Option<RawRecipe>,
}

#[derive(Deserialize)]
struct RawRoute {
    path: String,
    #[serde(default)]
    workload: Option<String>,
    #[serde(default)]
    generation: bool,
}

#[derive(Deserialize)]
struct RawRecipe {
    #[serde(default)]
    remote_allow: Vec<String>,
    #[serde(default)]
    remote_checked: Vec<String>,
    #[serde(default)]
    remote_extra: Vec<String>,
}

fn parse_surface(bytes: &[u8]) -> Option<RawSurface> {
    let raw: RawSurface = serde_json::from_slice(bytes).ok()?;
    (raw.schema? >= MIN_SURFACE_SCHEMA).then_some(raw)
}

/// One engine route that belongs to a workload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkloadRoute {
    /// Route label used for routing and metrics: the engine path without a trailing `/`.
    pub route: String,
    /// The engine path ends in `/`, so it also serves every sub-path of `route`.
    pub prefix: bool,
    pub workload: String,
    /// Text generation whose decode time and time to first token are tracked.
    pub generation: bool,
}

/// The proxy's route table: which workload answers a request path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkloadRoutes {
    routes: Vec<WorkloadRoute>,
}

impl WorkloadRoutes {
    /// Reads `routes` from `tesserax --cli-json` output. `None` when the output is not JSON or
    /// predates schema 1, so the caller falls back to [`WorkloadRoutes::pinned`].
    pub fn from_cli_json(bytes: &[u8]) -> Option<Self> {
        let raw = parse_surface(bytes)?;
        Some(Self::from_raw(raw.routes?))
    }

    fn from_raw(raw: Vec<RawRoute>) -> Self {
        let mut routes: Vec<WorkloadRoute> = Vec::new();
        for r in raw {
            let Some(workload) = r.workload.filter(|w| crate::recipe::is_valid_workload(w)) else {
                continue;
            };
            if !r.path.starts_with('/') {
                continue;
            }
            let prefix = r.path.len() > 1 && r.path.ends_with('/');
            let route = if prefix {
                r.path.trim_end_matches('/').to_string()
            } else {
                r.path
            };
            // One path can be listed once per method; the proxy routes on the path alone.
            match routes
                .iter_mut()
                .find(|e| e.route == route && e.prefix == prefix)
            {
                Some(existing) => existing.generation |= r.generation,
                None => routes.push(WorkloadRoute {
                    route,
                    prefix,
                    workload,
                    generation: r.generation,
                }),
            }
        }
        Self { routes }
    }

    /// Routes of the pinned Tessera release.
    pub fn pinned() -> &'static Self {
        static PINNED: LazyLock<WorkloadRoutes> = LazyLock::new(|| {
            WorkloadRoutes::from_cli_json(PINNED_CLI_JSON.as_bytes())
                .expect("schema/tessera/cli.json has schema >= 1 and routes")
        });
        &PINNED
    }

    /// `(workload, route)` for a request path: an exact route first, else the longest prefix route.
    pub fn matches(&self, path: &str) -> Option<(&str, &str)> {
        let exact = self.routes.iter().find(|r| !r.prefix && r.route == path);
        let prefixed = || {
            self.routes
                .iter()
                .filter(|r| {
                    r.prefix
                        && path
                            .strip_prefix(r.route.as_str())
                            .is_some_and(|rest| rest.starts_with('/'))
                })
                .max_by_key(|r| r.route.len())
        };
        exact
            .or_else(prefixed)
            .map(|r| (r.workload.as_str(), r.route.as_str()))
    }

    /// Whether `route` (a label returned by [`WorkloadRoutes::matches`]) generates text.
    pub fn is_generation(&self, route: &str) -> bool {
        self.routes
            .iter()
            .any(|r| !r.prefix && r.generation && r.route == route)
    }

    /// Every workload with at least one route.
    pub fn workloads(&self) -> BTreeSet<&str> {
        self.routes.iter().map(|r| r.workload.as_str()).collect()
    }

    pub fn routes(&self) -> &[WorkloadRoute] {
        &self.routes
    }
}

impl Default for WorkloadRoutes {
    fn default() -> Self {
        Self::pinned().clone()
    }
}

/// Keys a shared (remote) recipe may set, from the `recipe` block of `cli.json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecipeKeys {
    /// `[serve]` keys: Tessera's `REMOTE_ALLOW` plus `REMOTE_CHECKED`, whose values are checked.
    pub serve: BTreeSet<String>,
    /// `REMOTE_CHECKED` alone: the `[serve]` keys with value rules.
    pub checked: BTreeSet<String>,
    /// `[weights.extra]` and `[weights.extra_magnets]` keys (`REMOTE_EXTRA`).
    pub extra: BTreeSet<String>,
}

impl RecipeKeys {
    pub fn from_cli_json(bytes: &[u8]) -> Option<Self> {
        let recipe = parse_surface(bytes)?.recipe?;
        let checked: BTreeSet<String> = recipe.remote_checked.into_iter().collect();
        let mut serve: BTreeSet<String> = recipe.remote_allow.into_iter().collect();
        serve.extend(checked.iter().cloned());
        Some(Self {
            serve,
            checked,
            extra: recipe.remote_extra.into_iter().collect(),
        })
    }

    /// Keys of the pinned Tessera release.
    pub fn pinned() -> &'static Self {
        static PINNED: LazyLock<RecipeKeys> = LazyLock::new(|| {
            RecipeKeys::from_cli_json(PINNED_CLI_JSON.as_bytes())
                .expect("schema/tessera/cli.json has schema >= 1 and a recipe block")
        });
        &PINNED
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinned_surface_parses_with_every_block() {
        assert!(semver::Version::parse(pinned_tessera_version()).is_ok());
        let routes = WorkloadRoutes::pinned();
        assert!(!routes.routes().is_empty());
        assert!(routes.workloads().contains("llm"));
        let keys = RecipeKeys::pinned();
        assert!(keys.serve.contains("task"));
        assert!(keys.checked.contains("draft"));
        assert!(keys.checked.is_subset(&keys.serve));
        assert!(keys.extra.contains("asr"));
    }

    /// The default engine must not be newer than the vocabulary the cli validates against.
    #[test]
    fn pinned_surface_is_not_older_than_default_engine() {
        let pinned = semver::Version::parse(pinned_tessera_version()).unwrap();
        let default = semver::Version::parse(crate::tesserax_version()).unwrap();
        assert!(
            pinned >= default,
            "schema/tessera/VERSION {pinned} is older than TESSERAX_VERSION {default}; \
             run scripts/tessera-cli-json.sh --update {default}"
        );
    }

    #[test]
    fn pinned_routes_match_paths_and_prefixes() {
        let routes = WorkloadRoutes::pinned();
        let m = |p: &str| routes.matches(p);
        assert_eq!(
            m("/v1/chat/completions"),
            Some(("llm", "/v1/chat/completions"))
        );
        assert_eq!(m("/v1/responses/abc"), Some(("llm", "/v1/responses")));
        assert_eq!(m("/v1/responses"), Some(("llm", "/v1/responses")));
        assert_eq!(
            m("/v1/audio/voices/alice"),
            Some(("speech", "/v1/audio/voices"))
        );
        assert_eq!(m("/v1/systemone"), Some(("decide", "/v1/systemone")));
        assert_eq!(m("/v1/videos"), Some(("video", "/v1/videos")));
        assert_eq!(m("/v1/responsesx"), None);
        assert_eq!(m("/v1/chat/completions/x"), None);
        // Routes without a workload are not proxied by workload.
        assert_eq!(m("/metrics"), None);
        assert_eq!(m("/version"), None);
        assert_eq!(m("/tune/x"), None);
    }

    #[test]
    fn generation_routes_come_from_the_engine() {
        let routes = WorkloadRoutes::pinned();
        let generation: BTreeSet<&str> = routes
            .routes()
            .iter()
            .filter(|r| r.generation)
            .map(|r| r.route.as_str())
            .collect();
        assert!(generation.contains("/v1/chat/completions"));
        assert!(routes.is_generation("/v1/responses"));
        assert!(!routes.is_generation("/v1/embeddings"));
        assert!(!routes.is_generation("/v1/realtime"));
        assert!(!routes.is_generation("/tokenize"));
    }

    #[test]
    fn engine_routes_replace_the_pinned_table() {
        let json = br#"{"schema":2,"routes":[
            {"method":"POST","path":"/v1/new","workload":"newthing","generation":true},
            {"method":null,"path":"/v1/new/","workload":"newthing","generation":false},
            {"method":"GET","path":"/metrics","workload":null,"generation":false},
            {"method":"POST","path":"/v1/bad","workload":"Bad Name","generation":false},
            {"method":"POST","path":"relative","workload":"llm","generation":false}
        ],"unknown_block":{"ignored":true}}"#;
        let routes = WorkloadRoutes::from_cli_json(json).unwrap();
        assert_eq!(routes.matches("/v1/new"), Some(("newthing", "/v1/new")));
        assert_eq!(routes.matches("/v1/new/1"), Some(("newthing", "/v1/new")));
        assert!(routes.is_generation("/v1/new"));
        assert_eq!(routes.matches("/v1/chat/completions"), None);
        assert_eq!(routes.matches("/v1/bad"), None);
        assert_eq!(routes.workloads(), BTreeSet::from(["newthing"]));
    }

    #[test]
    fn engines_before_schema_1_have_no_surface() {
        for json in [
            r#"{"commands":[],"env":["TESSERA_RECIPES"]}"#,
            r#"{"schema":0,"routes":[]}"#,
            r#"{"schema":1}"#,
            "not json",
            "",
        ] {
            assert_eq!(
                WorkloadRoutes::from_cli_json(json.as_bytes()),
                None,
                "{json}"
            );
        }
        assert_eq!(
            RecipeKeys::from_cli_json(br#"{"env":[]}"#),
            None,
            "no recipe block"
        );
    }
}
