"""FastMCP streamable-HTTP: tool results are dicts and bearer auth is required."""
from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import whatsapp  # noqa: E402

SCHEMA_CHATS = """
CREATE TABLE chats (
    jid TEXT PRIMARY KEY,
    name TEXT,
    last_message_time TIMESTAMP
)
"""
SCHEMA_MESSAGES = """
CREATE TABLE messages (
    id TEXT,
    chat_jid TEXT,
    sender TEXT,
    content TEXT,
    timestamp TIMESTAMP,
    is_from_me BOOLEAN,
    media_type TEXT,
    filename TEXT,
    url TEXT,
    media_key BLOB,
    file_sha256 BLOB,
    file_enc_sha256 BLOB,
    file_length INTEGER,
    message_proto BLOB,
    PRIMARY KEY (id, chat_jid)
)
"""


def _rpc(url: str, payload: dict, token: str | None, session: str | None = None):
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if session:
        headers["Mcp-Session-Id"] = session
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers=headers,
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        body = resp.read().decode()
        sess = resp.headers.get("Mcp-Session-Id")
        return resp.status, body, sess


def _parse_sse_json(body: str) -> dict:
    for line in body.splitlines():
        if line.startswith("data: "):
            return json.loads(line[6:])
    return json.loads(body)


class FastMCPHTTPTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.db = Path(cls.tmp.name) / "messages.db"
        conn = sqlite3.connect(cls.db)
        conn.execute(SCHEMA_CHATS)
        conn.execute(SCHEMA_MESSAGES)
        conn.execute(
            "INSERT INTO chats (jid, name, last_message_time) VALUES (?, ?, ?)",
            ("111@s.whatsapp.net", "Alice Test", "2026-08-01T12:00:00"),
        )
        conn.commit()
        conn.close()
        cls._old = whatsapp.MESSAGES_DB_PATH
        whatsapp.MESSAGES_DB_PATH = str(cls.db)

        import os
        import socket

        os.environ["MCP_AUTH_TOKEN"] = "test-token-http"
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        cls.port = sock.getsockname()[1]
        sock.close()
        cls.url = f"http://127.0.0.1:{cls.port}/mcp"

        import uvicorn
        from http_auth import BearerAuthMiddleware
        import main as mcp_main

        mcp_main.mcp.settings.host = "127.0.0.1"
        mcp_main.mcp.settings.port = cls.port
        app = mcp_main.mcp.streamable_http_app()
        app.add_middleware(BearerAuthMiddleware, token="test-token-http")
        config = uvicorn.Config(app, host="127.0.0.1", port=cls.port, log_level="warning")
        cls.server = uvicorn.Server(config)
        cls.thread = threading.Thread(target=cls.server.run, daemon=True)
        cls.thread.start()
        deadline = time.time() + 8
        while time.time() < deadline:
            try:
                _rpc(
                    cls.url,
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "initialize",
                        "params": {
                            "protocolVersion": "2024-11-05",
                            "capabilities": {},
                            "clientInfo": {"name": "test", "version": "0"},
                        },
                    },
                    "test-token-http",
                )
                break
            except Exception:
                time.sleep(0.1)
        else:
            raise RuntimeError("FastMCP HTTP server did not start")

    @classmethod
    def tearDownClass(cls):
        cls.server.should_exit = True
        cls.thread.join(timeout=3)
        whatsapp.MESSAGES_DB_PATH = cls._old
        cls.tmp.cleanup()

    def test_http_rejects_missing_token(self):
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            _rpc(
                self.url,
                {"jsonrpc": "2.0", "id": 1, "method": "ping"},
                token=None,
            )
        self.assertEqual(ctx.exception.code, 401)

    def test_search_contacts_http_returns_dicts(self):
        status, body, session = _rpc(
            self.url,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "test", "version": "0"},
                },
            },
            "test-token-http",
        )
        self.assertEqual(status, 200)
        _rpc(
            self.url,
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            "test-token-http",
            session,
        )
        status, body, _ = _rpc(
            self.url,
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "search_contacts", "arguments": {"query": "Alice"}},
            },
            "test-token-http",
            session,
        )
        self.assertEqual(status, 200)
        msg = _parse_sse_json(body)
        self.assertNotIn("error", msg)
        text = msg["result"]["content"][0]["text"]
        payload = json.loads(text)
        if isinstance(payload, list):
            first = payload[0]
        else:
            first = payload
        self.assertIsInstance(first, dict)
        self.assertEqual(first["name"], "Alice Test")


if __name__ == "__main__":
    unittest.main()
