//! Architecture guard (plan 0026 Phase 4): the engine owns use-case logic and must stay free of
//! the HTTP stack; axum/tower live only in the server crate.

const FORBIDDEN: [&str; 3] = ["axum", "tower", "tower-http"];

fn dependency_names(section: &str) -> Vec<String> {
    let manifest = include_str!("../Cargo.toml");
    let mut in_section = false;
    let mut names = Vec::new();
    for line in manifest.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_section = line == section;
            continue;
        }
        if in_section && !line.is_empty() && !line.starts_with('#') {
            if let Some((name, _)) = line.split_once('=') {
                names.push(name.trim().split('.').next().unwrap_or("").to_owned());
            }
        }
    }
    names
}

#[test]
fn engine_manifest_has_no_http_stack_dependencies() {
    for section in ["[dependencies]", "[dev-dependencies]"] {
        let names = dependency_names(section);
        assert!(!names.is_empty(), "parsed no entries from {section}");
        for forbidden in FORBIDDEN {
            assert!(
                !names.iter().any(|n| n == forbidden),
                "tantra-runtime-engine must not depend on `{forbidden}` ({section}); HTTP belongs in the server crate"
            );
        }
    }
}

#[test]
fn engine_sources_do_not_reference_axum() {
    fn walk(dir: &std::path::Path, hits: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).expect("read_dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, hits);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = std::fs::read_to_string(&path).expect("read");
                if text.contains("axum::") {
                    hits.push(path.display().to_string());
                }
            }
        }
    }
    let mut hits = Vec::new();
    walk(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut hits,
    );
    assert!(
        hits.is_empty(),
        "axum referenced in engine sources: {hits:?}"
    );
}
