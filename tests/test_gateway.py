import hashlib
import importlib
import json
from datetime import datetime, timedelta, timezone

import httpx
from fastapi.testclient import TestClient


def gateway(monkeypatch, tmp_path, *, expires=None):
    token = "te_example_secret"
    digest = hashlib.sha256(token.encode()).hexdigest()
    path = tmp_path / "gateway.json"
    path.write_text(json.dumps({
        "endpoint_id": "example", "upstream_url": "http://127.0.0.1:8000",
        "token_hashes": [digest], "token_expires": {digest: expires} if expires else {},
        "allowed_paths": ["v1/chat/completions"],
    }))
    monkeypatch.setenv("TAIQ_GATEWAY_CONFIG_FILE", str(path))
    import taiq_local_gw.app as module
    module = importlib.reload(module)
    return module, token, path


def test_token_and_route_enforcement(monkeypatch, tmp_path):
    module, token, _ = gateway(monkeypatch, tmp_path)
    observed = []
    actual_client = httpx.AsyncClient

    def client(*args, **kwargs):
        assert kwargs["timeout"].read == 900
        def respond(request):
            observed.append((request.url.path, dict(request.headers)))
            return httpx.Response(200, json={"result": "ok"})
        return actual_client(transport=httpx.MockTransport(respond), **kwargs)

    monkeypatch.setattr(module.httpx, "AsyncClient", client)
    with TestClient(module.app) as caller:
        assert caller.post("/v1/chat/completions", json={}).status_code == 401
        assert caller.post("/v1/chat/completions", headers={"Authorization": "Bearer wrong"}, json={}).status_code == 401
        assert caller.post("/not-allowed", headers={"Authorization": f"Bearer {token}"}, json={}).status_code == 404
        response = caller.post("/v1/chat/completions", headers={"Authorization": f"Bearer {token}"}, json={})
        assert response.status_code == 200 and response.json() == {"result": "ok"}
    assert observed[0][0] == "/v1/chat/completions"
    assert "authorization" not in observed[0][1]


def test_expired_and_revoked_token(monkeypatch, tmp_path):
    past = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    module, token, path = gateway(monkeypatch, tmp_path, expires=past)
    with TestClient(module.app) as caller:
        assert caller.post("/v1/chat/completions", headers={"Authorization": f"Bearer {token}"}, json={}).status_code == 401
        path.write_text(json.dumps({"endpoint_id": "example", "upstream_url": "http://127.0.0.1:8000",
                                    "token_hashes": [], "allowed_paths": ["v1/chat/completions"]}))
        assert caller.post("/v1/chat/completions", headers={"Authorization": f"Bearer {token}"}, json={}).status_code == 401
