use super::*;

#[test]
fn released_surface_parses() {
    let routes = WorkloadRoutes::without_engine();
    assert!(!routes.routes().is_empty());
    assert!(routes.workloads().contains("llm"));
    let keys = RecipeKeys::without_engine();
    assert!(keys.serve.contains("task"));
    assert!(keys.checked.contains("draft"));
    assert!(keys.checked.is_subset(&keys.serve));
    assert!(keys.extra.contains("asr"));
}

#[test]
fn routes_match_prefixes() {
    let routes = WorkloadRoutes::without_engine();
    let chat = "/v1/chat/completions";
    let voices = "/v1/audio/voices";
    let responses = "/v1/responses";
    for (path, expected) in [
        (chat, Some(("llm", chat))),
        ("/v1/responses/abc", Some(("llm", responses))),
        (responses, Some(("llm", responses))),
        ("/v1/audio/voices/alice", Some(("speech", voices))),
        ("/v1/systemone", Some(("decide", "/v1/systemone"))),
        ("/v1/videos", Some(("video", "/v1/videos"))),
        ("/v1/responsesx", None),
        ("/v1/chat/completions/x", None),
        ("/metrics", None),
        ("/version", None),
        ("/tune/x", None),
    ] {
        assert_eq!(routes.matches(path), expected, "{path}");
    }
}

#[test]
fn engine_generation_routes() {
    let routes = WorkloadRoutes::without_engine();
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
fn table_is_engines() {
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
fn old_engines_surfaceless() {
    for json in [
        r#"{"commands":[],"env":["TESSERA_RECIPES"]}"#,
        r#"{"schema":0,"routes":[]}"#,
        r#"{"schema":1}"#,
        "not json",
        "",
    ] {
        let routes = WorkloadRoutes::from_cli_json(json.as_bytes());
        assert_eq!(routes, None, "{json}");
    }
    assert_eq!(
        RecipeKeys::from_cli_json(br#"{"env":[]}"#),
        None,
        "no recipe block"
    );
}
