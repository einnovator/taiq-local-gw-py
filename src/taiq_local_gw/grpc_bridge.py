"""gRPC transport for the existing runtime HTTP API.

The protobuf Envelope is wire-compatible with google.protobuf.BytesValue: its
single field contains a JSON request or response. This keeps every runtime
route available through one versioned gRPC service while HTTP remains usable.
"""

from __future__ import annotations

import base64
import json
from collections.abc import AsyncIterator
from urllib.parse import urlsplit

import grpc
import httpx
from google.protobuf.wrappers_pb2 import BytesValue

SERVICE = "taiq.transport.v1.Bridge"
METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE"})
MAX_BODY = 100 * 1024 * 1024
MAX_MESSAGE = MAX_BODY * 2 + 4096


def _request(message: BytesValue) -> tuple[str, str, dict[str, str], bytes]:
    value = json.loads(message.value)
    method = str(value.get("method", "GET")).upper()
    path = str(value.get("path", ""))
    parsed = urlsplit(path)
    if (method not in METHODS or not path.startswith("/") or path.startswith("//")
            or parsed.scheme or parsed.netloc or parsed.fragment or ".." in parsed.path.split("/")):
        raise ValueError("Invalid gRPC bridge request")
    headers = value.get("headers") or {}
    if not isinstance(headers, dict) or any(not isinstance(k, str) or not isinstance(v, str)
                                            for k, v in headers.items()):
        raise ValueError("Invalid request headers")
    body = base64.b64decode(value.get("body_base64", ""), validate=True)
    if len(body) > MAX_BODY:
        raise ValueError("Request exceeds 100 MiB")
    return method, path, headers, body


def _reply(status: int, body: bytes = b"", headers: dict[str, str] | None = None) -> BytesValue:
    return BytesValue(value=json.dumps({"status": status, "body_base64": base64.b64encode(body).decode(),
                                        "headers": headers or {}}, separators=(",", ":")).encode())


async def serve(host: str, port: int, http_port: int) -> None:
    """Serve gRPC on a second port, forwarding to this process's HTTP listener."""
    origin = f"http://127.0.0.1:{http_port}"

    async def call(message: BytesValue, context) -> BytesValue:
        try:
            method, path, headers, body = _request(message)
            headers["x-taiq-transport"] = "grpc"
            async with httpx.AsyncClient(base_url=origin, timeout=120, trust_env=False) as client:
                response = await client.request(method, path, headers=headers, content=body)
            return _reply(response.status_code, response.content,
                          {"content-type": response.headers.get("content-type", "application/octet-stream")})
        except (ValueError, KeyError, json.JSONDecodeError) as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except httpx.HTTPError as exc:
            await context.abort(grpc.StatusCode.UNAVAILABLE, str(exc))

    async def stream(message: BytesValue, context) -> AsyncIterator[BytesValue]:
        try:
            method, path, headers, body = _request(message)
            headers["x-taiq-transport"] = "grpc"
            async with httpx.AsyncClient(base_url=origin, timeout=None, trust_env=False) as client:
                async with client.stream(method, path, headers=headers, content=body) as response:
                    yield _reply(response.status_code, headers={
                        "content-type": response.headers.get("content-type", "application/octet-stream")})
                    async for chunk in response.aiter_bytes():
                        yield _reply(response.status_code, chunk)
        except (ValueError, KeyError, json.JSONDecodeError) as exc:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        except httpx.HTTPError as exc:
            await context.abort(grpc.StatusCode.UNAVAILABLE, str(exc))

    server = grpc.aio.server(options=[("grpc.max_receive_message_length", MAX_MESSAGE),
                                      ("grpc.max_send_message_length", MAX_MESSAGE)])
    server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler(SERVICE, {
        "Call": grpc.unary_unary_rpc_method_handler(call,
            request_deserializer=BytesValue.FromString, response_serializer=BytesValue.SerializeToString),
        "Stream": grpc.unary_stream_rpc_method_handler(stream,
            request_deserializer=BytesValue.FromString, response_serializer=BytesValue.SerializeToString),
    }),))
    if not server.add_insecure_port(f"{host}:{port}"):
        raise RuntimeError(f"Could not bind gRPC to {host}:{port}")
    await server.start()
    try:
        await server.wait_for_termination()
    finally:
        await server.stop(grace=1)
