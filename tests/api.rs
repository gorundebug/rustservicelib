use servicelib::api::{CallSemantics, KubernetesWorkloadType, ProgrammingLanguage, StreamApp};

#[test]
fn framework_api_deserializes_the_canonical_wire_shape() {
    let app: StreamApp = serde_json::from_value(serde_json::json!({
        "settings": {"name": "mixed-language-example"},
        "services": [{
            "id": 1,
            "name": "Rust Service",
            "programmingLanguage": 4,
            "modulePath": "github.com/gorundebug/rustservice",
            "defaultCallSemantics": 2,
            "httpHost": "0.0.0.0",
            "httpPort": 9091,
            "statusHandler": "/status",
            "metricsHandler": "/metrics",
            "startupHandler": "/health/startup",
            "readinessHandler": "/health/ready",
            "livenessHandler": "/health/live",
            "kubernetesWorkloadType": "Deployment",
            "grpcHost": "0.0.0.0",
            "grpcPort": 9201,
            "defaultGrpcTimeout": 5000,
            "color": "#4A90D9",
            "shutdownTimeout": 5000,
            "environment": "local"
        }],
        "streams": [],
        "links": [],
        "types": [],
        "dataConnectors": [{
            "id": 1,
            "name": "HTTP",
            "type": 1,
            "implementations": {"rust": "rust/axum", "external": "custom/http"}
        }],
        "endpoints": [],
        "pools": []
    }))
    .unwrap();

    assert_eq!(
        app.services[0].programming_language,
        ProgrammingLanguage::Rust
    );
    assert_eq!(
        app.services[0].default_call_semantics,
        CallSemantics::FunctionCall
    );
    assert_eq!(
        app.services[0].kubernetes_workload_type,
        KubernetesWorkloadType::Deployment
    );
    assert_eq!(
        app.data_connectors[0]
            .implementations
            .as_ref()
            .unwrap()
            .get("rust")
            .map(String::as_str),
        Some("rust/axum")
    );
    assert_eq!(
        app.data_connectors[0]
            .implementations
            .as_ref()
            .unwrap()
            .get("external")
            .map(String::as_str),
        Some("custom/http")
    );
}
