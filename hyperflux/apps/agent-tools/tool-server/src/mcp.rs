//! The Model Context Protocol, for a server that only has tools and remembers nothing
//! between requests.

use std::sync::Arc;

use axum::Router;
use axum::extract::Request;
use axum::http::{HeaderValue, header::ACCEPT};
use axum::middleware::map_request;
use rmcp::model::{
    CacheScope, CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock,
    Implementation, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig,
};
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::session::never::NeverSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, RoleServer, ServerHandler};
use serde_json::Value;
use tokio::task::spawn_blocking;

use crate::Tool;

/// How long clients may keep the list of tools. It changes only with the program.
const LIST_LIFETIME_MS: u64 = 3_600_000;

const MAX_BODY: usize = 1 << 20;

#[derive(Clone)]
struct Server {
    name: &'static str,
    tools: Arc<[Arc<Tool>]>,
}

/// Answers agents at `/mcp`.
pub fn router(name: &'static str, tools: Vec<Tool>) -> Router {
    let server = Server {
        name,
        tools: tools.into_iter().map(Arc::new).collect(),
    };
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_max_request_body_bytes(MAX_BODY)
        // The VM does not know by which names agents reach it.
        .disable_allowed_hosts()
        // Only browsers send an origin. A web page must not reach a tool through the
        // browser of someone who can.
        .enforce_origin_validation();
    let service = StreamableHttpService::new(
        move || Ok(server.clone()),
        Arc::new(NeverSessionManager::default()),
        config,
    );
    Router::new()
        .route_service("/mcp", service)
        .layer(map_request(accept_what_we_send))
}

/// The protocol wants clients to say that they accept JSON and event streams. All answers
/// are JSON, so clients that do not say it, such as `curl`, can have them too.
async fn accept_what_we_send(mut request: Request) -> Request {
    let both = HeaderValue::from_static("application/json, text/event-stream");
    request.headers_mut().insert(ACCEPT, both);
    request
}

impl ServerHandler for Server {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(self.name, env!("CARGO_PKG_VERSION")))
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let tools = self.tools.iter().map(|tool| tool.definition.clone());
        Ok(ListToolsResult::with_all_items(tools.collect())
            .with_ttl_ms(LIST_LIFETIME_MS)
            .with_cache_scope(CacheScope::Public))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let name = &request.name;
        let Some(tool) = self.tools.iter().find(|tool| tool.definition.name == *name) else {
            let message = format!("there is no tool {name:?}");
            return Err(ErrorData::invalid_params(message, None));
        };
        let tool = Arc::clone(tool);
        let arguments = Value::Object(request.arguments.unwrap_or_default());
        // Tools compute and read files, which would stop the other tasks of this thread.
        let result = spawn_blocking(move || (tool.run)(arguments))
            .await
            .map_err(|error| ErrorData::internal_error(error.to_string(), None))?;
        // The model gets the error as a result, so that it can try again.
        Ok(match result {
            Ok(text) => CallToolResult::success(vec![ContentBlock::text(text)]),
            Err(text) => CallToolResult::error(vec![ContentBlock::text(text)]),
        }
        .into())
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::StatusCode;
    use http_body_util::BodyExt;
    use serde::Deserialize;
    use serde_json::json;
    use tower::ServiceExt;

    use super::*;

    const CURRENT: &str = "2026-07-28";

    #[derive(Deserialize)]
    struct Repeat {
        text: String,
        #[serde(default)]
        times: usize,
    }

    fn router() -> Router {
        let properties = json!({"text": {"type": "string"}, "times": {"type": "integer"}});
        let repeat = |arguments: Repeat| match arguments.times {
            0 => Err("Ask for at least one.".to_owned()),
            times => Ok(arguments.text.repeat(times)),
        };
        let tool = Tool::new("repeat", "Repeats text.", properties, &["text"], repeat);
        super::router("test", vec![tool])
    }

    /// The status, and the answer if it is JSON.
    async fn send(
        method: &str,
        path: &str,
        headers: &[(&str, &str)],
        body: String,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", "10.77.0.11")
            .header("content-type", "application/json");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request.body(Body::from(body)).unwrap();
        let response = router().oneshot(request).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&body).unwrap_or_default())
    }

    async fn request(headers: &[(&str, &str)], method: &str, params: Value) -> Value {
        let request = json!({"jsonrpc": "2.0", "id": "a", "method": method, "params": params});
        let (_, answer) = send("POST", "/mcp", headers, request.to_string()).await;
        assert_eq!(answer["id"], "a", "{answer}");
        answer
    }

    /// As a client with an older version sends it.
    async fn old(method: &str, params: Value) -> Value {
        request(&[("mcp-protocol-version", "2025-06-18")], method, params).await
    }

    /// As a client with the current version sends it.
    async fn current(method: &str, mut params: Value) -> Value {
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": CURRENT,
            "io.modelcontextprotocol/clientCapabilities": {},
        });
        let name = params["name"].as_str().map(str::to_owned);
        let mut headers = vec![("mcp-protocol-version", CURRENT), ("mcp-method", method)];
        headers.extend(name.as_deref().map(|name| ("mcp-name", name)));
        request(&headers, method, params).await
    }

    #[tokio::test]
    async fn clients_of_both_generations_can_call_tools() {
        let call = json!({"name": "repeat", "arguments": {"text": "ab", "times": 2}});

        let found = &current("server/discover", json!({})).await["result"];
        assert!(found["capabilities"]["tools"].is_object(), "{found}");
        let list = &current("tools/list", json!({})).await["result"];
        assert_eq!(list["cacheScope"], "public");
        assert_eq!(list["ttlMs"], LIST_LIFETIME_MS);
        let result = &current("tools/call", call.clone()).await["result"];
        assert_eq!(result["content"][0]["text"], "abab");

        let client = json!({
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "client", "version": "1"},
        });
        let agreed = &old("initialize", client).await["result"];
        assert_eq!(agreed["protocolVersion"], "2025-06-18");
        assert_eq!(agreed["serverInfo"]["name"], "test");
        let started = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
        let (status, _) = send("POST", "/mcp", &[], started.to_string()).await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let tool = &old("tools/list", json!({})).await["result"]["tools"][0];
        assert_eq!(tool["name"], "repeat");
        assert_eq!(tool["inputSchema"]["required"][0], "text");
        assert_eq!(tool["annotations"]["readOnlyHint"], true);
        let result = &old("tools/call", call).await["result"];
        assert_eq!(result["content"][0]["text"], "abab");
    }

    #[tokio::test]
    async fn the_model_learns_what_was_wrong() {
        let repeat = async |arguments: Value| {
            let call = json!({"name": "repeat", "arguments": arguments});
            let result = old("tools/call", call).await["result"].take();
            assert_eq!(result["isError"], true, "{result}");
            result["content"][0]["text"].as_str().unwrap().to_owned()
        };
        for times in [json!(0), Value::Null] {
            let text = repeat(json!({"text": "ab", "times": times})).await;
            assert_eq!(text, "Ask for at least one.");
        }
        let text = repeat(json!({"times": 1})).await;
        assert!(text.starts_with("The arguments are not valid: "), "{text}");

        let unknown = &old("tools/call", json!({"name": "x"})).await["error"];
        assert_eq!(unknown["message"], "there is no tool \"x\"");
    }

    #[tokio::test]
    async fn refuses_web_pages_and_what_is_too_large() {
        let ping = json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}).to_string();
        let post = |headers, body| send("POST", "/mcp", headers, body);
        assert_eq!(post(&[], ping.clone()).await.0, StatusCode::OK);
        let page = &[("origin", "http://10.77.0.11")];
        assert_eq!(post(page, ping.clone()).await.0, StatusCode::FORBIDDEN);
        let long = ping + &" ".repeat(MAX_BODY);
        assert_eq!(post(&[], long).await.0, StatusCode::PAYLOAD_TOO_LARGE);

        let status = async |method, path| send(method, path, &[], String::new()).await.0;
        assert_eq!(status("POST", "/").await, StatusCode::NOT_FOUND);
        assert_eq!(status("GET", "/mcp").await, StatusCode::METHOD_NOT_ALLOWED);
    }
}
