//! Plan 0026 Phase 0.4: the transport-agnostic API crate must not depend on agent or HTTP crates.

#[test]
fn runtime_api_dependencies_exclude_agent_and_transport_crates() {
    let manifest = include_str!("../Cargo.toml");
    let deps: String = manifest
        .lines()
        .skip_while(|l| l.trim() != "[dependencies]")
        .skip(1)
        .take_while(|l| !l.trim_start().starts_with('['))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        deps.contains("tantra-core"),
        "failed to parse [dependencies]"
    );
    for banned in ["tantra-agent", "axum", "tower", "tantra-runtime-api-rest"] {
        assert!(
            !deps.contains(banned),
            "[dependencies] must not contain `{banned}`"
        );
    }
}
