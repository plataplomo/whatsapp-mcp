"""Bearer auth middleware — no FastMCP needed."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Route
from starlette.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from http_auth import BearerAuthMiddleware  # noqa: E402


def _app(token: str) -> Starlette:
    async def ping(_request):
        return PlainTextResponse("ok")

    app = Starlette(routes=[Route("/mcp", ping, methods=["POST", "OPTIONS"])])
    app.add_middleware(BearerAuthMiddleware, token=token)
    return app


class BearerAuthTests(unittest.TestCase):
    def test_rejects_missing_header(self):
        client = TestClient(_app("secret-token"))
        self.assertEqual(client.post("/mcp").status_code, 401)

    def test_rejects_wrong_token(self):
        client = TestClient(_app("secret-token"))
        r = client.post("/mcp", headers={"Authorization": "Bearer nope"})
        self.assertEqual(r.status_code, 401)

    def test_accepts_matching_bearer(self):
        client = TestClient(_app("secret-token"))
        r = client.post("/mcp", headers={"Authorization": "Bearer secret-token"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.text, "ok")

    def test_options_bypasses_auth(self):
        client = TestClient(_app("secret-token"))
        self.assertEqual(client.options("/mcp").status_code, 200)


if __name__ == "__main__":
    unittest.main()
