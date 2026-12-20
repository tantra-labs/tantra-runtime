//! Architecture guard (plan 0026 Phase 4): the engine owns use-case logic and must stay free of
//! the HTTP stack; axum/tower live only in the server crate.

use toml::Value;

const FORBIDDEN_CRATES: [&str; 6] = [
    "axum",
    "axum-core",
    "axum-extra",
    "tower",
    "tower-http",
    "hyper-util",
];
const FORBIDDEN_SOURCE: [&str; 4] = ["axum::", "tower::", "tower_http::", "use axum"];
const DEP_TABLES: [&str; 3] = ["dependencies", "dev-dependencies", "build-dependencies"];

fn is_forbidden(name: &str) -> bool {
    FORBIDDEN_CRATES.contains(&name)
}

fn check_table(table: &toml::value::Table, ctx: &str, out: &mut Vec<String>) {
    for (key, val) in table {
        let mut hit = is_forbidden(key);
        // `package = "axum"` rename
        if let Some(pkg) = val.get("package").and_then(Value::as_str) {
            hit |= is_forbidden(pkg);
        }
        if hit {
            out.push(format!("{ctx}: {key}"));
        }
    }
}

/// Returns a description of every forbidden HTTP-stack reference in the manifest text.
fn forbidden_manifest_refs(manifest: &str) -> Vec<String> {
    let doc: Value = manifest.parse().expect("manifest parses as TOML");
    let mut out = Vec::new();
    let mut check_section = |sec: &Value, prefix: &str| {
        for t in DEP_TABLES {
            if let Some(tbl) = sec.get(t).and_then(Value::as_table) {
                check_table(tbl, &format!("{prefix}[{t}]"), &mut out);
            }
        }
    };
    check_section(&doc, "");
    if let Some(targets) = doc.get("target").and_then(Value::as_table) {
        for (cfg, sec) in targets {
            check_section(sec, &format!("[target.{cfg}]"));
        }
    }
    if let Some(features) = doc.get("features").and_then(Value::as_table) {
        for (feat, list) in features {
            for item in list
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
            {
                let dep = item.strip_prefix("dep:").unwrap_or(item);
                let dep = dep.split(['/', '?']).next().unwrap_or(dep);
                if is_forbidden(dep) {
                    out.push(format!("[features] {feat}: {item}"));
                }
            }
        }
    }
    out
}

fn forbidden_source_refs(text: &str) -> bool {
    FORBIDDEN_SOURCE.iter().any(|p| text.contains(p))
}

#[test]
fn engine_manifest_has_no_http_stack_dependencies() {
    let hits = forbidden_manifest_refs(include_str!("../Cargo.toml"));
    assert!(
        hits.is_empty(),
        "tantra-runtime-engine must not depend on the HTTP stack (belongs in the server crate): {hits:?}"
    );
}

#[test]
fn manifest_guard_rejects_every_forbidden_form() {
    let cases = [
        "[dependencies]\naxum = \"0.7\"\n",
        "[dev-dependencies]\ntower = { version = \"0.5\" }\n",
        "[build-dependencies]\ntower-http = \"0.6\"\n",
        "[target.'cfg(unix)'.dependencies]\naxum = \"0.7\"\n",
        "[target.'cfg(unix)'.dev-dependencies]\ntower = \"0.5\"\n",
        "[dependencies.axum]\nversion = \"0.7\"\n",
        "[dependencies]\nweb = { package = \"axum\", version = \"0.7\" }\n",
        "[dependencies]\ntower-http = { version = \"0.6\", optional = true }\n[features]\nhttp = [\"dep:tower-http\"]\n",
        "[features]\nhttp = [\"axum/json\"]\n",
    ];
    for case in cases {
        assert!(
            !forbidden_manifest_refs(case).is_empty(),
            "guard failed to reject: {case}"
        );
    }
    assert!(forbidden_manifest_refs("[dependencies]\nserde = \"1\"\n").is_empty());
}

#[test]
fn source_guard_rejects_forbidden_patterns() {
    for s in [
        "use axum::Router;",
        "let _ = tower::ServiceBuilder::new();",
        "tower_http::cors::CorsLayer",
        "use axum;",
    ] {
        assert!(forbidden_source_refs(s), "not rejected: {s}");
    }
    assert!(!forbidden_source_refs("use tokio::sync::mpsc;"));
}

#[test]
fn engine_sources_and_tests_do_not_reference_http_stack() {
    fn walk(dir: &std::path::Path, hits: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).expect("read_dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, hits);
            } else if path.extension().is_some_and(|e| e == "rs")
                && path
                    .file_name()
                    .is_some_and(|n| n != "engine_dependency_rules.rs")
            {
                let text = std::fs::read_to_string(&path).expect("read");
                if forbidden_source_refs(&text) {
                    hits.push(path.display().to_string());
                }
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut hits = Vec::new();
    for sub in ["src", "tests"] {
        walk(&root.join(sub), &mut hits);
    }
    assert!(
        hits.is_empty(),
        "HTTP stack referenced in engine sources/tests: {hits:?}"
    );
}
