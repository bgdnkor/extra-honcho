"""Unit tests for the Battle Training MCP -> Honcho ingestion example."""

from __future__ import annotations

import importlib.util
import json
import pathlib
import sys
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

MODULE_PATH = pathlib.Path(__file__).resolve().with_name("honcho_battle_training.py")
SPEC = importlib.util.spec_from_file_location("honcho_battle_training", MODULE_PATH)
assert SPEC and SPEC.loader
mod = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = mod
SPEC.loader.exec_module(mod)


class _FakePeer:
    def __init__(self, peer_id: str) -> None:
        self.peer_id = peer_id

    def message(
        self,
        content: str,
        metadata: dict[str, object] | None = None,
        created_at: datetime | None = None,
    ) -> dict[str, Any]:
        return {
            "peer": self.peer_id,
            "content": content,
            "metadata": metadata,
            "created_at": created_at,
        }


class _FakeSession:
    def __init__(self, session_id: str) -> None:
        self.session_id = session_id
        self.added: list[dict[str, Any]] = []

    def add_messages(self, messages: list[dict[str, Any]]) -> None:
        self.added.extend(messages)


class _FakeHoncho:
    def __init__(self) -> None:
        self.sessions: dict[str, _FakeSession] = {}
        self.peers: dict[str, _FakePeer] = {}

    def session(self, session_id: str) -> _FakeSession:
        self.sessions.setdefault(session_id, _FakeSession(session_id))
        return self.sessions[session_id]

    def peer(self, peer_id: str) -> _FakePeer:
        self.peers.setdefault(peer_id, _FakePeer(peer_id))
        return self.peers[peer_id]


def test_parse_sse_json_extracts_final_event() -> None:
    sse = (
        "event: message\n"
        'data: {"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"get_ladder"}]}}\n\n'
    )
    parsed = mod.parse_sse_json(sse)
    assert parsed["result"]["tools"][0]["name"] == "get_ladder"


def test_ingest_snapshot_persists_sanitized_honcho_session() -> None:
    honcho = _FakeHoncho()
    snap = mod.build_mock_snapshot()
    session_id, count = mod.ingest_snapshot(honcho, snap)

    assert session_id == "battle-training-20261220T120000Z"
    assert count == 1
    stored = honcho.sessions[session_id].added
    assert len(stored) == 1
    assert stored[0]["peer"] == "battle-training-scout"
    assert stored[0]["metadata"]["source"] == "battle.training"
    assert "vanguard-alpha" in stored[0]["content"]


def test_fetch_arena_snapshot_and_read_only_policy() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content.decode("utf-8"))
        method = payload.get("method")
        req_id = payload.get("id")
        if method == "initialize":
            return httpx.Response(
                200,
                headers={"Content-Type": "application/json", "Mcp-Session-Id": "sess-1"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"protocolVersion": "2025-03-26", "capabilities": {}},
                },
            )
        if method == "notifications/initialized":
            return httpx.Response(202)
        if method == "tools/list":
            return httpx.Response(
                200,
                headers={"Content-Type": "text/event-stream"},
                text=(
                    "event: message\n"
                    f'data: {{"jsonrpc":"2.0","id":{req_id},"result":{{"tools":[{{"name":"get_ladder"}},{{"name":"list_matches"}},{{"name":"create_bot"}}]}}}}\n\n'
                ),
            )
        if method == "tools/call":
            tool_name = payload["params"]["name"]
            if tool_name == "get_ladder":
                body = {"entries": [{"bot": "alpha-bot", "rating": 1300}]}
            else:
                body = {"matches": [{"id": "m-42", "winner": "alpha-bot"}]}
            return httpx.Response(
                200,
                headers={"Content-Type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"structuredContent": body},
                },
            )
        raise AssertionError(f"Unexpected MCP method: {method}")

    async def _run() -> None:
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            snap = await mod.fetch_arena_snapshot(
                mcp_url="https://api.battle.training/mcp", limit=3, http_client=client
            )
            assert len(snap.tools_available) == 3
            assert snap.ladder_entries[0]["bot"] == "alpha-bot"
            assert snap.recent_matches[0]["id"] == "m-42"

            async with mod.StreamableHttpMcpClient(
                url="https://api.battle.training/mcp", http_client=client
            ) as mcp:
                with pytest.raises(PermissionError):
                    await mcp.call_read_only_tool("create_bot", {})

    import asyncio

    asyncio.run(_run())


def test_build_messages_chunks_long_content() -> None:
    peer = _FakePeer("scout")
    huge = "A" * (mod.MAX_MESSAGE_LEN + 50)
    msgs = mod.build_messages(
        peer, huge, {"source": "test"}, datetime(2026, 12, 20, tzinfo=UTC)
    )
    assert len(msgs) == 2
    assert msgs[0]["metadata"] == {"source": "test"}
    assert msgs[1]["metadata"] is None
