"""Per-endpoint token verification and streaming proxy for private services."""
from __future__ import annotations

import hashlib
import asyncio
import hmac
import json
import os
import yaml
from .tracing import TraceCapture, export_traces, trace_config
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from urllib.parse import urlsplit

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

DEFAULT_PATHS = ["v1/chat/completions", "v1/completions", "v1/embeddings",
                 "v1/models", "v1/messages", "api/generate", "api/chat",
                 "api/embed", "api/tags"]
_lock = RLock()
_cached = None
_mtime = None


def config():
    """Reload an atomically replaced config file without restarting the engine."""
    global _cached, _mtime
    path = os.environ.get("TAIQ_GATEWAY_CONFIG_FILE")
    with _lock:
        stamp = Path(path).stat().st_mtime_ns if path else None
        if _cached is not None and (not path or stamp == _mtime):
            return _cached
        if path:
            source = Path(path).read_text(encoding="utf-8")
            value = yaml.safe_load(source) if Path(path).suffix.lower() in {".yaml", ".yml"} else json.loads(source)
        elif os.environ.get("TAIQ_GATEWAY_CONFIG_JSON"):
            value = json.loads(os.environ["TAIQ_GATEWAY_CONFIG_JSON"])
        elif not os.environ.get("TAIQ_BOOTSTRAP_JSON") and Path("config/config.yaml").is_file():
            value = yaml.safe_load(Path("config/config.yaml").read_text(encoding="utf-8"))
        else:
            legacy = json.loads(os.environ["TAIQ_BOOTSTRAP_JSON"])
            endpoint_id, definition = next(iter(legacy.items()))
            value = {**definition, "endpoint_id": endpoint_id,
                     "upstream_url": f"http://127.0.0.1:{int(os.environ['TAIQ_ENGINE_PORT'])}",
                     "upstream_health": os.environ.get("TAIQ_ENGINE_HEALTH", "/health"),
                     "allowed_paths": [*DEFAULT_PATHS, f"endpoints/{endpoint_id}/infer"],
                     "cors_origins": [s.strip() for s in os.environ.get("TAIQ_CORS_ORIGINS", "").split(",") if s.strip()]}
        origin = urlsplit(value.get("upstream_url", ""))
        if origin.scheme != "http" or not origin.hostname or origin.username or origin.password or origin.path not in {"", "/"}:
            raise ValueError("Gateway upstream must be a private HTTP origin")
        hashes = value.get("token_hashes") or []
        if not isinstance(hashes, list) or any(not isinstance(h, str) or len(h) != 64 or
                                               any(c not in "0123456789abcdef" for c in h) for h in hashes):
            raise ValueError("Gateway token hashes must be SHA-256 hex digests")
        paths = value.get("allowed_paths") or DEFAULT_PATHS
        if not isinstance(paths, list) or any(not isinstance(p, str) or not p or p.startswith("/") or
                                               ".." in p or "?" in p for p in paths):
            raise ValueError("Gateway allowed paths must be relative")
        value["token_hashes"] = hashes
        value["token_expires"] = value.get("token_expires") or {}
        value["allowed_paths"] = paths
        value["traces"] = trace_config(value.get("traces"))
        _cached, _mtime = value, stamp
        return value


def authorized(request: Request, definition: dict) -> bool:
    header = request.headers.get("authorization", "")
    token = header[7:] if header.lower().startswith("bearer ") else request.headers.get("x-api-key", "")
    if not token:
        return False
    digest = hashlib.sha256(token.encode()).hexdigest()
    now = datetime.now(timezone.utc)
    for candidate in definition["token_hashes"]:
        if hmac.compare_digest(candidate, digest):
            expiry = definition["token_expires"].get(candidate)
            return not expiry or datetime.fromisoformat(expiry) > now
    return False


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task: asyncio.Task | None = None
    port = os.environ.get("TAIQ_GATEWAY_GRPC_PORT")
    if port:
        from .grpc_bridge import serve
        task = asyncio.create_task(serve(os.environ.get("TAIQ_GATEWAY_HOST", "0.0.0.0"),
                                         int(port), int(os.environ.get("TAIQ_GATEWAY_PORT", "8088"))))
        await asyncio.sleep(.05)
        if task.done():
            await task
    try:
        yield
    finally:
        if task:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
origins = config().get("cors_origins") or []
if origins:
    app.add_middleware(CORSMiddleware, allow_origins=origins, allow_methods=["GET", "POST"],
                       allow_headers=["Authorization", "Content-Type", "x-api-key"])


@app.get("/health/live")
async def live():
    return {"status": "ok"}


@app.get("/health/ready")
async def ready():
    settings = config()
    try:
        async with httpx.AsyncClient(timeout=2, trust_env=False) as client:
            response = await client.get(settings["upstream_url"].rstrip("/") + settings.get("upstream_health", "/health"))
        if response.status_code >= 400:
            raise HTTPException(503, "Engine is not ready")
    except httpx.HTTPError as exc:
        raise HTTPException(503, "Engine is not ready") from exc
    return {"status": "ready"}


@app.api_route("/{path:path}", methods=["GET", "POST"])
async def proxy(path: str, request: Request):
    settings = config()
    capture = TraceCapture(settings["traces"], request.method, "/" + path, request.url.query,
                           dict(request.headers), settings.get("endpoint_id", ""))
    if not authorized(request, settings):
        capture.finish(401, b"", error="Invalid endpoint token")
        asyncio.create_task(export_traces(capture))
        raise HTTPException(401, "Invalid endpoint token")
    if path not in settings["allowed_paths"]:
        capture.finish(404, b"", error="Inference route not found")
        asyncio.create_task(export_traces(capture))
        raise HTTPException(404, "Inference route not found")
    body = await request.body()
    capture.request_body = body
    if len(body) > 10_000_000:
        capture.finish(413, b"", error="Inference request exceeds 10 MB")
        asyncio.create_task(export_traces(capture))
        raise HTTPException(413, "Inference request exceeds 10 MB")
    headers = {"content-type": request.headers.get("content-type", "application/json")}
    if native_key := os.environ.get("TAIQ_ENGINE_API_KEY"):
        headers["authorization"] = f"Bearer {native_key}"
    elif os.environ.get("TAIQ_FORWARD_CLIENT_TOKEN", "").lower() == "true":
        # Bundled TaIQ inference runtimes validate the same revocable token list.
        headers["authorization"] = request.headers["authorization"]
    # Large self-hosted models may spend several minutes evaluating the prompt
    # before emitting response headers. Keep health and catalog routes short.
    inference = path in {"v1/chat/completions", "v1/completions", "v1/responses",
                         "v1/messages", "api/generate", "api/chat"}
    timeout = httpx.Timeout(connect=10, read=900 if inference else 120,
                            write=120, pool=10)
    client = httpx.AsyncClient(timeout=timeout, trust_env=False)
    try:
        upstream = await client.send(client.build_request(
            request.method, settings["upstream_url"].rstrip("/") + "/" + path,
            content=body, headers=headers), stream=True)
    except Exception:
        await client.aclose()
        capture.finish(502, b"", error="Upstream connection failed")
        asyncio.create_task(export_traces(capture))
        raise

    async def stream():
        chunks = []
        try:
            async for chunk in upstream.aiter_bytes():
                if capture.first_byte_ns is None:
                    import time
                    capture.first_byte_ns = time.time_ns()
                chunks.append(chunk)
                yield chunk
        except Exception as exc:
            capture.error = str(exc)
            raise
        finally:
            await upstream.aclose()
            await client.aclose()
            capture.response_headers = dict(upstream.headers)
            capture.finish(upstream.status_code, b"".join(chunks))
            asyncio.create_task(export_traces(capture))

    return StreamingResponse(stream(), status_code=upstream.status_code,
                             media_type=upstream.headers.get("content-type", "application/json"))
