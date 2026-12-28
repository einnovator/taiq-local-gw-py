from __future__ import annotations

import asyncio
import base64
import json
import socket

import grpc
from fastapi import FastAPI, Header, HTTPException
from google.protobuf.wrappers_pb2 import BytesValue
from uvicorn import Config, Server

from taiq_local_gw.grpc_bridge import _request, serve


def _port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_bridge_rejects_external_paths():
    for path in ("http://outside/", "//outside/", "/../secret"):
        try:
            _request(BytesValue(value=json.dumps({"method": "GET", "path": path}).encode()))
        except ValueError:
            continue
        raise AssertionError(f"Accepted {path}")


def test_grpc_unary_and_stream_preserve_http_auth_and_response():
    async def run():
        app = FastAPI()

        @app.get("/health")
        def health(authorization: str | None = Header(default=None)):
            if authorization != "Bearer valid":
                raise HTTPException(401, "Invalid token")
            return {"ok": True}

        http_port, grpc_port = _port(), _port()
        server = Server(Config(app, host="127.0.0.1", port=http_port, log_level="error"))
        http_task = asyncio.create_task(server.serve())
        grpc_task = asyncio.create_task(serve("127.0.0.1", grpc_port, http_port))
        try:
            async with grpc.aio.insecure_channel(f"127.0.0.1:{grpc_port}") as channel:
                await asyncio.wait_for(channel.channel_ready(), 5)
                call = channel.unary_unary("/taiq.transport.v1.Bridge/Call",
                    request_serializer=BytesValue.SerializeToString,
                    response_deserializer=BytesValue.FromString)
                stream = channel.unary_stream("/taiq.transport.v1.Bridge/Stream",
                    request_serializer=BytesValue.SerializeToString,
                    response_deserializer=BytesValue.FromString)
                request = BytesValue(value=json.dumps({"method": "GET", "path": "/health",
                                                     "headers": {"authorization": "Bearer valid"}}).encode())
                response = json.loads((await call(request)).value)
                assert response["status"] == 200
                assert json.loads(base64.b64decode(response["body_base64"])) == {"ok": True}
                chunks = [json.loads(item.value) async for item in stream(request)]
                assert chunks[0]["status"] == 200
                assert b"".join(base64.b64decode(item["body_base64"]) for item in chunks) == \
                    base64.b64decode(response["body_base64"])
                request.value = json.dumps({"method": "GET", "path": "/health"}).encode()
                assert json.loads((await call(request)).value)["status"] == 401
        finally:
            server.should_exit = True
            grpc_task.cancel()
            await asyncio.gather(http_task, grpc_task, return_exceptions=True)

    asyncio.run(run())
