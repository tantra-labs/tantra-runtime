//! Specialist [`AgentSpec`] registry and per-model [`CoordinationMode`] resolution loaded
//! from `tantra.jsonc` (`tantra-agent` gap 0025).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use serde::Deserialize;
use tantra_agent_chat::{
    CoordinationMode, DelegateTool, ToolRegistry, ToolSet, TurnConfig, apply_inline_coordination,
};
use tantra_agent_core::{AgentSpec, SessionStore};
use tantra_agent_llm::LlmProvider;

use crate::serve_config::ServeConfigError;

/// Per-model specialist coordination mode parsed from the top-level `coordination` block of
/// `tantra.jsonc`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoordinationConfig {
    /// Fallback coordination mode when a model has no explicit entry in [`Self::models`].
    #[serde(default)]
    pub default: CoordinationMode,
    /// Per-model coordination overrides keyed by catalog model id or provider model name.
    #[serde(default)]
    pub models: BTreeMap<String, CoordinationMode>,
}

impl CoordinationConfig {
    /// Resolves the [`CoordinationMode`] for `model`, falling back to [`Self::default`].
    pub fn mode_for(&self, model: &str) -> CoordinationMode {
        if let Some(mode) = self.models.get(model) {
            return *mode;
        }
        if let Some((_, mode)) = self
            .models
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(model))
        {
            return *mode;
        }
        self.default
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CoordinationFile {
    default: Option<CoordinationMode>,
    #[serde(default)]
    models: BTreeMap<String, CoordinationMode>,
}

/// Merged specialist [`AgentSpec`] catalog and [`CoordinationConfig`] loaded across user and
/// project `tantra.jsonc` files.
#[derive(Debug, Clone, Default)]
pub struct SpecialistRegistry {
    /// Specialist agent specifications (later files override earlier ones with the same `id`).
    pub specs: Vec<AgentSpec>,
    /// Per-model coordination mode policy.
    pub coordination: CoordinationConfig,
}

impl SpecialistRegistry {
    /// Returns `true` when no specialist specs are registered.
    pub fn is_empty(&self) -> bool {
        self.specs.is_empty()
    }
}

/// Loads and merges optional top-level `"specialists"` and `"coordination"` blocks from each
/// JSON5 file in `paths` in order (later/project files override earlier/user files by `spec.id`
/// and by model key in `coordination.models`).
///
/// Runs at start-up only (synchronous file reads).
pub fn load_specialists_from_paths(
    paths: &[PathBuf],
) -> Result<SpecialistRegistry, ServeConfigError> {
    let mut merged = SpecialistRegistry::default();
    for path in paths {
        let text = std::fs::read_to_string(path).map_err(|e| ServeConfigError::FileRead {
            path: path.clone(),
            reason: e.to_string(),
        })?;
        let mut doc: serde_json::Value =
            json5::from_str(&text).map_err(|e| ServeConfigError::FileParse {
                path: path.clone(),
                reason: e.to_string(),
            })?;
        let Some(obj) = doc.as_object_mut() else {
            continue;
        };
        if let Some(raw_specs) = obj.remove("specialists") {
            let specs: Vec<AgentSpec> =
                serde_json::from_value(raw_specs).map_err(|e| ServeConfigError::FileParse {
                    path: path.clone(),
                    reason: format!("specialists block: {e}"),
                })?;
            for spec in specs {
                if let Some(existing) = merged.specs.iter_mut().find(|s| s.id == spec.id) {
                    *existing = spec;
                } else {
                    merged.specs.push(spec);
                }
            }
        }
        if let Some(raw_coord) = obj.remove("coordination") {
            let coord: CoordinationFile =
                serde_json::from_value(raw_coord).map_err(|e| ServeConfigError::FileParse {
                    path: path.clone(),
                    reason: format!("coordination block: {e}"),
                })?;
            if let Some(default_mode) = coord.default {
                merged.coordination.default = default_mode;
            }
            for (model, mode) in coord.models {
                merged.coordination.models.insert(model, mode);
            }
        }
    }
    Ok(merged)
}

/// Applies `specialists` for `model` onto `registry` and `base_prompt`:
/// - [`CoordinationMode::Delegate`]: mounts a [`DelegateTool`] (`delegate_<id>`) per specialist
///   onto `registry` and returns `(CoordinationMode::Delegate, base_prompt, registry.snapshot())`.
/// - [`CoordinationMode::Inline`]: merges specialist prompts into `base_prompt` and filters the
///   snapshot to the union of specialist tool allowlists via [`apply_inline_coordination`].
pub fn apply_specialists(
    registry: &mut ToolRegistry,
    specialists: &SpecialistRegistry,
    model: &str,
    provider: Arc<dyn LlmProvider>,
    session_store: Arc<dyn SessionStore>,
    base_prompt: &str,
) -> (CoordinationMode, String, ToolSet) {
    let mode = specialists.coordination.mode_for(model);
    if specialists.specs.is_empty() {
        return (mode, base_prompt.to_string(), registry.snapshot());
    }
    match mode {
        CoordinationMode::Delegate => {
            let parent_tools = registry.snapshot();
            for spec in &specialists.specs {
                registry.register(Arc::new(
                    DelegateTool::new(
                        spec.clone(),
                        parent_tools.clone(),
                        Arc::clone(&provider),
                        TurnConfig::default(),
                    )
                    .with_session_store(Arc::clone(&session_store)),
                ));
            }
            (mode, base_prompt.to_string(), registry.snapshot())
        }
        CoordinationMode::Inline => {
            let spec_refs: Vec<&AgentSpec> = specialists.specs.iter().collect();
            let (merged_prompt, filtered_tools) =
                apply_inline_coordination(base_prompt, &spec_refs, &registry.snapshot());
            (mode, merged_prompt, filtered_tools)
        }
    }
}
