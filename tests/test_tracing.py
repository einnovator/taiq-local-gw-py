import asyncio
import json

import httpx

from taiq_local_gw.tracing import TraceCapture, export_traces, trace_config


def test_multiple_otlp_destinations_and_redaction(monkeypatch):
    settings = trace_config({"destinations": [
        {"name": "one", "endpoint": "http://one/v1/traces"},
        {"name": "two", "endpoint": "http://two/v1/traces"},
    ]})
    capture = TraceCapture(settings, "POST", "/v1/chat/completions", "", {"authorization": "Bearer secret"}, "example")
    capture.request_body = b'{"model":"test"}'
    capture.response_headers = {"content-type": "application/json"}
    capture.finish(200, b'{"usage":{"prompt_tokens":3,"completion_tokens":2}}')
    spans = capture.payload()["resourceSpans"][0]["scopeSpans"][0]["spans"]
    attrs = {item["key"]: item["value"]["stringValue"] for item in spans[0]["attributes"]}
    assert json.loads(attrs["http.request.headers"])["authorization"] == "[REDACTED]"
    assert attrs["http.request.body_bytes"] == str(len(capture.request_body))
    assert attrs["gen_ai.request.model"] == "test"
    assert attrs["gen_ai.usage.input_tokens"] == "3"
    assert attrs["gen_ai.usage.output_tokens"] == "2"
    capture.headers["x-taiq-transport"] = "grpc"
    grpc_attrs = {item["key"]: item["value"]["stringValue"] for item in
                  capture.payload()["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["attributes"]}
    assert grpc_attrs["taiq.transport"] == "grpc"
    urls = []
    real_client = httpx.AsyncClient

    def client(*args, **kwargs):
        return real_client(transport=httpx.MockTransport(lambda request: (urls.append(str(request.url)), httpx.Response(200))[1]), **kwargs)

    monkeypatch.setattr("taiq_local_gw.tracing.httpx.AsyncClient", client)
    asyncio.run(export_traces(capture))
    assert urls == ["http://one/v1/traces", "http://two/v1/traces"]
