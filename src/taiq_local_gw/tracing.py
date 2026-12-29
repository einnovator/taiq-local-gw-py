"""Opt-in OTLP/HTTP trace export for complete gateway exchanges."""
from __future__ import annotations

import base64
import json
import os
import secrets
import time
from pathlib import Path

import httpx
import yaml

PRIVATE_HEADERS = {"authorization", "x-api-key", "cookie", "set-cookie", "proxy-authorization"}


def trace_config(value):
    if path := os.environ.get("TAIQ_GATEWAY_TRACES_FILE"):
        source = Path(path).read_text(encoding="utf-8")
        value = yaml.safe_load(source) if Path(path).suffix.lower() in {".yaml", ".yml"} else json.loads(source)
    if source := os.environ.get("TAIQ_GATEWAY_TRACES_JSON"):
        value = json.loads(source)
    value = value or {}
    destinations = value.get("destinations", [])
    if not isinstance(destinations, list):
        raise ValueError("traces.destinations must be a list")
    for destination in destinations:
        if not isinstance(destination, dict) or not destination.get("name") or not destination.get("endpoint", "").startswith(("http://", "https://")):
            raise ValueError("Each trace destination needs name and OTLP HTTP endpoint")
    return value


def attrs(items):
    return [{"key": key, "value": {"stringValue": str(value)}} for key, value in items.items()]


class TraceCapture:
    def __init__(self, settings, method, path, query, headers, endpoint_id):
        self.settings = settings
        self.method, self.path, self.query = method, path, query
        self.headers, self.endpoint_id = headers, endpoint_id
        self.started = time.time_ns()
        self.trace_id = secrets.token_hex(16)
        self.span_id = secrets.token_hex(8)
        self.request_body = b""
        self.response_headers = {}
        self.error = ""
        self.status = 0
        self.response_body = b""
        self.ended = self.started
        self.first_byte_ns = None

    def finish(self, status, response_body, error=""):
        self.status, self.response_body, self.error = status, response_body, error or self.error
        self.ended = time.time_ns()

    def payload(self):
        sensitive = self.settings.get("include_sensitive", False)
        max_bytes = int(self.settings.get("max_body_bytes", 10_000_000))
        def header_values(values):
            return json.dumps({key: value if sensitive or key.lower() not in PRIVATE_HEADERS else "[REDACTED]"
                               for key, value in values.items()}, ensure_ascii=False)
        def body_values(prefix, value):
            clipped = value[:max_bytes]
            return {prefix + ".body_base64": base64.b64encode(clipped).decode(),
                    prefix + ".body_bytes": len(value), prefix + ".body_truncated": len(value) > max_bytes}
        details = {"http.request.method": self.method, "url.path": self.path, "url.query": self.query,
                   "http.response.status_code": self.status, "taiq.endpoint_id": self.endpoint_id,
                   "http.request.headers": header_values(self.headers),
                   "http.response.headers": header_values(self.response_headers), "error.message": self.error,
                   "taiq.transport": "grpc" if self.headers.get("x-taiq-transport") == "grpc" else "http"}
        details.update(body_values("http.request", self.request_body))
        details.update(body_values("http.response", self.response_body))
        def parsed(value):
            try:
                return json.loads(value)
            except (ValueError, UnicodeDecodeError):
                for line in reversed(value.decode("utf-8", errors="replace").splitlines()):
                    if line.startswith("data: ") and line != "data: [DONE]":
                        try:
                            return json.loads(line[6:])
                        except ValueError:
                            continue
            return {}
        request, response = parsed(self.request_body), parsed(self.response_body)
        if isinstance(request, dict) and request.get("model"):
            details["gen_ai.request.model"] = request["model"]
        if isinstance(response, dict):
            if response.get("model"):
                details["gen_ai.response.model"] = response["model"]
            usage = response.get("usage") or response
            if isinstance(usage, dict):
                for key, names in {"gen_ai.usage.input_tokens": ("prompt_tokens", "input_tokens", "prompt_eval_count"),
                                   "gen_ai.usage.output_tokens": ("completion_tokens", "output_tokens", "eval_count")}.items():
                    found = next((usage[name] for name in names if isinstance(usage.get(name), int)), None)
                    if found is not None:
                        details[key] = found
        details["taiq.invocation.duration_ms"] = round((self.ended - self.started) / 1_000_000, 3)
        details["taiq.invocation.throttled"] = self.status == 429
        if self.first_byte_ns:
            details["taiq.invocation.time_to_first_byte_ms"] = round((self.first_byte_ns - self.started) / 1_000_000, 3)
        return {"resourceSpans": [{"resource": {"attributes": attrs({"service.name": "taiq-local-gw-py"})},
            "scopeSpans": [{"scope": {"name": "taiq.local.gateway"}, "spans": [{
                "traceId": self.trace_id, "spanId": self.span_id, "name": self.method + " " + self.path,
                "kind": 2, "startTimeUnixNano": str(self.started), "endTimeUnixNano": str(self.ended),
                "attributes": attrs(details), "status": {"code": 2 if self.error or self.status >= 500 else 1}
            }]}]}]}


async def export_traces(capture):
    if not capture.settings.get("destinations"):
        return
    payload = capture.payload()
    async with httpx.AsyncClient(timeout=5, trust_env=False) as client:
        for destination in capture.settings["destinations"]:
            try:
                headers = {"content-type": "application/json", **destination.get("headers", {})}
                await client.post(destination["endpoint"], json=payload, headers=headers)
            except httpx.HTTPError:
                pass  # Telemetry must not interrupt inference.
