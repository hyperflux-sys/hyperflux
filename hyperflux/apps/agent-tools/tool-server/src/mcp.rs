//! The Model Context Protocol, for a server that only has tools and remembers nothing
//! between requests: <https://modelcontextprotocol.io/specification/2026-07-28>.
//!
//! Since 2026-07-28 every request says which version it follows. Older clients agree on
//! a version with `initialize` first, and get answers without the newer fields.

use serde_json::{Map, Value, json};

use crate::http::{Request, Response};
use crate::limit::Limit;
use crate::{MAX_RUNNING_CALLS, Tool};

/// The newest first. All others have `initialize`.
const VERSIONS: [&str; 3] = ["2026-07-28", "2025-11-25", "2025-06-18"];
const VERSION: &str = VERSIONS[0];
const NEWEST_OLD_VERSION: &str = VERSIONS[1];

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const HEADER_MISMATCH: i64 = -32020;
const UNSUPPORTED_VERSION: i64 = -32022;

/// How long clients may keep the list of tools. It changes only with the program.
const LIST_LIFETIME_MS: u64 = 3_600_000;

pub struct Server {
    name: &'static str,
    tools: Vec<Tool>,
    calls: Limit,
}

struct Error {
    status: u16,
    code: i64,
    message: String,
    data: Value,
}

impl Server {
    pub fn new(name: &'static str, tools: Vec<Tool>) -> Self {
        Self {
            name,
            tools,
            calls: Limit::new(MAX_RUNNING_CALLS),
        }
    }

    pub fn answer(&self, request: &Request) -> Response {
        // Only browsers send it. A web page must not reach a tool through the browser
        // of someone who can.
        if request.header("Origin").is_some() {
            return Response::empty(403);
        }
        if request.path != "/mcp" {
            return Response::empty(404);
        }
        if request.method != "POST" {
            return Response::empty(405);
        }
        let mut message: Map<String, Value> = match serde_json::from_slice(request.body) {
            Ok(message) => message,
            Err(error) => {
                let (code, message) = if error.is_data() {
                    (INVALID_REQUEST, "expected one JSON object".into())
                } else {
                    (PARSE_ERROR, error.to_string())
                };
                return Error::new(code, message).respond(Value::Null);
            }
        };
        let is_answer = message.contains_key("result") || message.contains_key("error");
        if is_answer || !message.contains_key("id") {
            // It asks for nothing.
            return Response::empty(202);
        }
        let id = message["id"].take();
        match self.call(request, message) {
            Ok(result) => {
                let answer = json!({"jsonrpc": "2.0", "id": id, "result": result});
                Response {
                    status: 200,
                    body: answer.to_string(),
                }
            }
            Err(error) => error.respond(id),
        }
    }

    fn call(&self, request: &Request, mut message: Map<String, Value>) -> Result<Value, Error> {
        if message.get("jsonrpc") != Some(&json!("2.0")) {
            return Err(Error::new(INVALID_REQUEST, "expected \"jsonrpc\": \"2.0\""));
        }
        let Some(Value::String(method)) = message.remove("method") else {
            return Err(Error::new(INVALID_REQUEST, "expected a \"method\""));
        };
        let params = message.remove("params").unwrap_or_default();
        if is_current(request, &method, &params)? {
            let mut result = match method.as_str() {
                "server/discover" => json!({
                    "supportedVersions": VERSIONS,
                    "capabilities": {"tools": {}},
                }),
                "tools/list" => self.list(),
                "tools/call" => self.run(params)?,
                _ => return Err(Error::no_method(404, &method)),
            };
            result["resultType"] = json!("complete");
            result["_meta"] = json!({"io.modelcontextprotocol/serverInfo": self.info()});
            if method != "tools/call" {
                result["ttlMs"] = json!(LIST_LIFETIME_MS);
                result["cacheScope"] = json!("public");
            }
            return Ok(result);
        }
        match method.as_str() {
            "initialize" => {
                let asked = params["protocolVersion"].as_str().unwrap_or_default();
                let is_known = VERSIONS[1..].contains(&asked);
                Ok(json!({
                    "protocolVersion": if is_known { asked } else { NEWEST_OLD_VERSION },
                    "capabilities": {"tools": {}},
                    "serverInfo": self.info(),
                }))
            }
            "ping" => Ok(json!({})),
            "tools/list" => Ok(self.list()),
            "tools/call" => self.run(params),
            _ => Err(Error::no_method(200, &method)),
        }
    }

    fn info(&self) -> Value {
        json!({"name": self.name, "version": env!("CARGO_PKG_VERSION")})
    }

    fn list(&self) -> Value {
        let tools: Vec<Value> = self.tools.iter().map(Tool::to_json).collect();
        json!({"tools": tools})
    }

    fn run(&self, mut params: Value) -> Result<Value, Error> {
        let name = params["name"].as_str().unwrap_or_default();
        let Some(tool) = self.tools.iter().find(|tool| tool.name == name) else {
            let message = format!("there is no tool {name:?}");
            return Err(Error {
                status: 200,
                ..Error::new(INVALID_PARAMS, message)
            });
        };
        let arguments = match params.get_mut("arguments").map(Value::take) {
            None | Some(Value::Null) => json!({}),
            Some(arguments) => arguments,
        };
        // The model gets the error as a result, so that it can try again.
        let (text, is_error) = match self.calls.run(1, || (tool.run)(arguments)) {
            Ok(text) => (text, false),
            Err(text) => (text, true),
        };
        Ok(json!({"content": [{"type": "text", "text": text}], "isError": is_error}))
    }
}

/// Whether a request follows the current version, and not one with `initialize`. Fails
/// if it follows a version that this server does not know, or none correctly.
fn is_current(request: &Request, method: &str, params: &Value) -> Result<bool, Error> {
    let header = |name| request.header(name).map(String::from_utf8_lossy);
    let in_header = header("MCP-Protocol-Version");
    let in_header = in_header.as_deref();
    let meta = |name| &params["_meta"][format!("io.modelcontextprotocol/{name}")];

    let in_body = meta("protocolVersion").as_str();
    let version = in_body.or(in_header).unwrap_or(NEWEST_OLD_VERSION);
    if !VERSIONS.contains(&version) {
        return Err(Error {
            data: json!({"supported": VERSIONS, "requested": version}),
            ..Error::new(UNSUPPORTED_VERSION, "unsupported protocol version")
        });
    }
    if version != VERSION {
        return Ok(false);
    }

    if in_body.is_none() || !meta("clientCapabilities").is_object() {
        let message = "expected the version and capabilities of the client in \"_meta\"";
        return Err(Error::new(INVALID_PARAMS, message));
    }
    // Whatever is between the client and this server may decide by the headers.
    let name = (method == "tools/call").then(|| params["name"].as_str().unwrap_or_default());
    if in_header != Some(VERSION)
        || header("Mcp-Method").as_deref() != Some(method)
        || name.is_some_and(|name| header("Mcp-Name").as_deref() != Some(name))
    {
        let message = "the headers MCP-Protocol-Version, Mcp-Method and Mcp-Name must match \
                       the message";
        return Err(Error::new(HEADER_MISMATCH, message));
    }
    Ok(true)
}

impl Tool {
    fn to_json(&self) -> Value {
        json!({
            "name": self.name,
            "description": self.description,
            "inputSchema": self.input_schema,
            // Agents call several tools at a time only if they know that this is safe.
            "annotations": {"readOnlyHint": true, "openWorldHint": false},
        })
    }
}

impl Error {
    fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            status: 400,
            code,
            message: message.into(),
            data: Value::Null,
        }
    }

    fn no_method(status: u16, method: &str) -> Self {
        Self {
            status,
            ..Self::new(METHOD_NOT_FOUND, format!("there is no method {method:?}"))
        }
    }

    fn respond(self, id: Value) -> Response {
        let mut error = json!({"code": self.code, "message": self.message});
        if !self.data.is_null() {
            error["data"] = self.data;
        }
        Response {
            status: self.status,
            body: json!({"jsonrpc": "2.0", "id": id, "error": error}).to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Repeat {
        text: String,
        #[serde(default)]
        times: usize,
    }

    fn server() -> Server {
        let properties = json!({"text": {"type": "string"}, "times": {"type": "integer"}});
        let repeat = |arguments: Repeat| match arguments.times {
            0 => Err("Ask for at least one.".to_owned()),
            times => Ok(arguments.text.repeat(times)),
        };
        let tool = Tool::new("repeat", "Repeats text.", properties, &["text"], repeat);
        Server::new("test", vec![tool])
    }

    fn post(headers: &[(&str, &str)], body: &str) -> (u16, Value) {
        let headers: Vec<_> = headers
            .iter()
            .map(|(name, value)| httparse::Header {
                name,
                value: value.as_bytes(),
            })
            .collect();
        let response = server().answer(&Request::new("POST", "/mcp", &headers, body.as_bytes()));
        let body = match response.body.as_str() {
            "" => Value::Null,
            body => serde_json::from_str(body).unwrap(),
        };
        (response.status, body)
    }

    /// The status, and the result or the error code.
    fn request(
        headers: &[(&str, &str)],
        method: &str,
        params: &Value,
    ) -> (u16, Result<Value, i64>) {
        let request = json!({"jsonrpc": "2.0", "id": "a", "method": method, "params": params});
        let (status, mut answer) = post(headers, &request.to_string());
        assert_eq!(answer["jsonrpc"], "2.0");
        assert_eq!(answer["id"], "a");
        let result = match answer.get("error") {
            Some(error) => Err(error["code"].as_i64().unwrap()),
            None => Ok(answer["result"].take()),
        };
        (status, result)
    }

    /// As a client with an older version sends it.
    fn old(method: &str, params: Value) -> Result<Value, i64> {
        let (status, result) = request(&[("mcp-protocol-version", "2025-06-18")], method, &params);
        assert_eq!(status, 200);
        result
    }

    /// As a client with the current version sends it.
    fn current(method: &str, mut params: Value) -> (u16, Result<Value, i64>) {
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": VERSION,
            "io.modelcontextprotocol/clientCapabilities": {},
        });
        let mut headers = vec![("mcp-protocol-version", VERSION), ("mcp-method", method)];
        headers.extend(params["name"].as_str().map(|name| ("mcp-name", name)));
        request(&headers, method, &params)
    }

    #[test]
    fn needs_no_handshake() {
        let (_, result) = current("server/discover", json!({}));
        let result = result.unwrap();
        assert_eq!(result["supportedVersions"][0], VERSION);
        assert!(result["capabilities"]["tools"].is_object());
        assert_eq!(result["resultType"], "complete");

        let (_, result) = current("tools/list", json!({}));
        let result = result.unwrap();
        assert_eq!(result["tools"][0]["name"], "repeat");
        assert_eq!(result["cacheScope"], "public");
        assert!(result["ttlMs"].is_u64());

        let call = json!({"name": "repeat", "arguments": {"text": "ab", "times": 2}});
        let (_, result) = current("tools/call", call);
        let result = result.unwrap();
        assert_eq!(result["content"][0]["text"], "abab");
        assert_eq!(result["resultType"], "complete");

        let missing = (404, Err(METHOD_NOT_FOUND));
        assert_eq!(current("ping", json!({})), missing);
    }

    #[test]
    fn headers_must_match_the_message() {
        let meta = json!({
            "io.modelcontextprotocol/protocolVersion": VERSION,
            "io.modelcontextprotocol/clientCapabilities": {},
        });
        let call = json!({"name": "repeat", "arguments": {}, "_meta": meta});
        let good = [
            ("mcp-protocol-version", VERSION),
            ("mcp-method", "tools/call"),
            ("mcp-name", "repeat"),
        ];
        assert_eq!(request(&good, "tools/call", &call).0, 200);
        let mismatch = (400, Err(HEADER_MISMATCH));
        for i in 0..good.len() {
            let mut headers = good.to_vec();
            headers[i].1 = "2025-11-25";
            assert_eq!(request(&headers, "tools/call", &call), mismatch);
            headers.remove(i);
            assert_eq!(request(&headers, "tools/call", &call), mismatch);
        }
        let incomplete = json!({"name": "repeat"});
        let expected = (400, Err(INVALID_PARAMS));
        assert_eq!(request(&good, "tools/call", &incomplete), expected);
    }

    #[test]
    fn names_the_versions_that_it_knows() {
        let ping = r#"{"jsonrpc": "2.0", "id": 1, "method": "ping"}"#;
        let (status, answer) = post(&[("mcp-protocol-version", "2024-11-05")], ping);
        assert_eq!(status, 400);
        assert_eq!(answer["error"]["code"], UNSUPPORTED_VERSION);
        assert_eq!(answer["error"]["data"]["supported"][0], VERSION);
        assert_eq!(answer["error"]["data"]["requested"], "2024-11-05");
    }

    #[test]
    fn agrees_on_a_version_with_older_clients() {
        let version = |asked: &str| {
            let result = old("initialize", json!({"protocolVersion": asked})).unwrap();
            assert!(result["capabilities"]["tools"].is_object());
            assert_eq!(result["serverInfo"]["name"], "test");
            result["protocolVersion"].as_str().unwrap().to_owned()
        };
        assert_eq!(version("2025-06-18"), "2025-06-18");
        assert_eq!(version("2025-11-25"), "2025-11-25");
        assert_eq!(version("2024-11-05"), "2025-11-25");
        assert_eq!(version("2026-07-28"), "2025-11-25");
        assert_eq!(old("ping", Value::Null), Ok(json!({})));
        assert_eq!(old("resources/list", Value::Null), Err(METHOD_NOT_FOUND));
        let tools = old("tools/list", Value::Null).unwrap();
        assert_eq!(tools["tools"][0]["inputSchema"]["required"][0], "text");
    }

    #[test]
    fn runs_tools() {
        let repeat = |arguments: Value| {
            let result = old(
                "tools/call",
                json!({"name": "repeat", "arguments": arguments}),
            );
            let mut result = result.unwrap();
            let text = result["content"][0]["text"].take();
            assert_eq!(result["content"][0]["type"], "text");
            (text.as_str().unwrap().to_owned(), result["isError"] == true)
        };
        let good = repeat(json!({"text": "ab\n", "times": 2}));
        assert_eq!(good, ("ab\nab\n".into(), false));
        for times in [json!(0), Value::Null] {
            let refused = repeat(json!({"text": "ab", "times": times}));
            assert_eq!(refused, ("Ask for at least one.".into(), true));
        }
        for arguments in [json!({"times": 1}), Value::Null, json!([])] {
            let (text, is_error) = repeat(arguments);
            assert!(text.starts_with("The arguments are not valid: ") && is_error);
        }
        for params in [json!({"name": "x"}), json!([1]), Value::Null] {
            assert_eq!(old("tools/call", params), Err(INVALID_PARAMS));
        }
    }

    #[test]
    fn answers_only_requests() {
        let accepted = (202, Value::Null);
        let notification = r#"{"jsonrpc": "2.0", "method": "notifications/initialized"}"#;
        assert_eq!(post(&[], notification), accepted);
        assert_eq!(
            post(&[], r#"{"jsonrpc": "2.0", "id": 1, "result": {}}"#),
            accepted
        );

        let refused = |body| {
            let (status, answer) = post(&[], body);
            assert_eq!(status, 400);
            answer["error"]["code"].as_i64().unwrap()
        };
        assert_eq!(refused("{"), PARSE_ERROR);
        assert_eq!(refused(""), PARSE_ERROR);
        assert_eq!(refused("[]"), INVALID_REQUEST);
        assert_eq!(refused(r#"{"id": 1, "method": "ping"}"#), INVALID_REQUEST);
        assert_eq!(refused(r#"{"jsonrpc": "2.0", "id": 1}"#), INVALID_REQUEST);
    }

    #[test]
    fn refuses_web_pages_and_other_paths() {
        let status = |method, path| {
            server()
                .answer(&Request::new(method, path, &[], b""))
                .status
        };
        assert_eq!(status("POST", "/"), 404);
        assert_eq!(status("GET", "/mcp"), 405);
        assert_eq!(status("DELETE", "/mcp"), 405);
        assert_eq!(post(&[("origin", "http://x")], "{}").0, 403);
    }
}
