"""Ingest public Battle Training MCP arena data into Honcho memory.

Connects to the keyless public Streamable HTTP MCP server at
``https://api.battle.training/mcp`` using a strict read-only tool allowlist,
fetches ladder standings and recent tactical matches, and stores each snapshot
as a Honcho session using the official ``honcho-ai`` Python SDK.

Prerequisites:
    pip install honcho-ai httpx

Environment Variables:
    HONCHO_API_KEY   - Required when persisting sessions to Honcho (omitted in --dry-run).
    HONCHO_WORKSPACE - Optional Honcho workspace ID (default: "battle_training").

Usage:
    # Preview fetched MCP snapshots without writing to Honcho
    python honcho_battle_training.py --dry-run

    # Ingest live ladder & match telemetry into Honcho
    python honcho_battle_training.py --limit 5

    # Fully offline smoke run using built-in fixture data
    python honcho_battle_training.py --mock --dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Self

import httpx

DEFAULT_MCP_URL = "https://api.battle.training/mcp"
MCP_PROTOCOL_VERSION = "2025-03-26"

# Strict read-only allowlist — never invokes authenticated or mutating arena tools.
READ_ONLY_TOOLS: frozenset[str] = frozenset(
    {
        "list_ladders",
        "get_ladder",
        "list_matches",
        "get_match",
        "list_bots",
        "get_bot",
    }
)

# Honcho message size limit (25,000 max; leave headroom matching honcho_granola.py).
MAX_MESSAGE_LEN = 24000
MAX_BATCH_SIZE = 100


@dataclass
class ArenaSnapshot:
    """Normalized read-only snapshot fetched from Battle Training MCP."""

    captured_at: datetime
    mcp_url: str
    tools_available: list[str] = field(default_factory=list)
    ladder_entries: list[dict[str, Any]] = field(default_factory=list)
    recent_matches: list[dict[str, Any]] = field(default_factory=list)


def sanitize(text: str) -> str:
    """Strip NUL and unsafe control characters while preserving tabs and newlines."""
    return re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]", "", text)


def peer_id_from(raw: str) -> str:
    """Build a Honcho-safe peer identifier from a bot or arena name."""
    cleaned = re.sub(r"[^a-zA-Z0-9_-]+", "-", raw.strip().lower()).strip("-")
    return (cleaned or "arena-bot")[:64]


def parse_sse_json(body: str) -> dict[str, Any]:
    """Extract the last JSON-RPC payload from a Streamable HTTP SSE response."""
    last_payload: dict[str, Any] | None = None
    data_lines: list[str] = []

    def _flush() -> None:
        nonlocal last_payload
        if not data_lines:
            return
        raw = "\n".join(data_lines).strip()
        data_lines.clear()
        if not raw or raw == "[DONE]":
            return
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return
        if isinstance(parsed, dict):
            last_payload = parsed

    for line in body.splitlines():
        if line.startswith("data:"):
            data_lines.append(line[5:].lstrip())
        elif not line.strip():
            _flush()
    _flush()

    if last_payload is None:
        raise ValueError("No valid JSON-RPC payload found in SSE stream")
    return last_payload


class StreamableHttpMcpClient:
    """Minimal keyless Streamable HTTP MCP client (JSON + SSE)."""

    def __init__(
        self,
        url: str = DEFAULT_MCP_URL,
        http_client: httpx.AsyncClient | None = None,
        timeout: float = 20.0,
    ) -> None:
        self.url = url
        self._external_client = http_client is not None
        self._client = http_client or httpx.AsyncClient(timeout=timeout)
        self.session_id: str | None = None
        self.protocol_version: str = MCP_PROTOCOL_VERSION
        self._req_id = 0

    async def __aenter__(self) -> Self:
        await self.initialize()
        return self

    async def __aexit__(self, *_: object) -> None:
        if not self._external_client:
            await self._client.aclose()

    def _headers(self) -> dict[str, str]:
        headers = {
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
            "MCP-Protocol-Version": self.protocol_version,
        }
        if self.session_id:
            headers["Mcp-Session-Id"] = self.session_id
        return headers

    async def _post(self, payload: dict[str, Any]) -> dict[str, Any] | None:
        response = await self._client.post(self.url, json=payload, headers=self._headers())
        response.raise_for_status()

        sid = response.headers.get("mcp-session-id")
        if sid:
            self.session_id = sid

        if response.status_code == 202 or not response.text.strip():
            return None

        ctype = response.headers.get("content-type", "").lower()
        if "text/event-stream" in ctype:
            parsed = parse_sse_json(response.text)
        else:
            parsed = response.json()

        if parsed is None:
            return None
        if not isinstance(parsed, dict):
            raise TypeError(f"Unexpected MCP JSON-RPC response type: {type(parsed).__name__}")
        if "error" in parsed and parsed["error"] is not None:
            raise RuntimeError(f"MCP error: {parsed['error']}")
        return parsed

    async def _request(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        self._req_id += 1
        body: dict[str, Any] = {
            "jsonrpc": "2.0",
            "id": self._req_id,
            "method": method,
        }
        if params is not None:
            body["params"] = params
        resp = await self._post(body)
        if not resp or "result" not in resp:
            raise RuntimeError(f"Missing result in MCP response for {method}")
        result = resp["result"]
        if not isinstance(result, dict):
            raise TypeError(f"Unexpected non-object MCP result for {method}")
        return result

    async def initialize(self) -> dict[str, Any]:
        result = await self._request(
            "initialize",
            {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {},
                "clientInfo": {"name": "honcho-battle-training", "version": "1.0.0"},
            },
        )
        negotiated = result.get("protocolVersion")
        if isinstance(negotiated, str) and negotiated:
            self.protocol_version = negotiated
        await self._post({"jsonrpc": "2.0", "method": "notifications/initialized"})
        return result

    async def list_tools(self) -> list[str]:
        result = await self._request("tools/list", {})
        tools = result.get("tools", [])
        return [
            str(tool["name"])
            for tool in tools
            if isinstance(tool, dict) and isinstance(tool.get("name"), str)
        ]

    async def call_read_only_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        if name not in READ_ONLY_TOOLS:
            raise PermissionError(
                f"Tool '{name}' is blocked by read-only policy; allowed: {sorted(READ_ONLY_TOOLS)}"
            )
        result = await self._request(
            "tools/call", {"name": name, "arguments": arguments or {}}
        )
        if result.get("isError"):
            raise RuntimeError(f"MCP tool '{name}' returned error: {result}")
        structured = result.get("structuredContent")
        if isinstance(structured, dict):
            return structured
        for item in result.get("content", []):
            if isinstance(item, dict) and item.get("type") == "text":
                text = str(item.get("text", "")).strip()
                try:
                    parsed = json.loads(text)
                    if isinstance(parsed, dict):
                        return parsed
                except json.JSONDecodeError:
                    return {"text": text}
        return result


def build_mock_snapshot(mcp_url: str = DEFAULT_MCP_URL) -> ArenaSnapshot:
    """Return a deterministic offline snapshot for local verification and tests."""
    return ArenaSnapshot(
        captured_at=datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC),
        mcp_url=mcp_url,
        tools_available=sorted(READ_ONLY_TOOLS),
        ladder_entries=[
            {"rank": 1, "bot": "vanguard-alpha", "rating": 1247.0, "sets": 28},
            {"rank": 2, "bot": "house-starter", "rating": 849.0, "sets": 100},
        ],
        recent_matches=[
            {
                "id": "match-demo-001",
                "winner": "vanguard-alpha",
                "loser": "house-starter",
                "turns": 42,
            }
        ],
    )


async def fetch_arena_snapshot(
    mcp_url: str = DEFAULT_MCP_URL,
    limit: int = 5,
    http_client: httpx.AsyncClient | None = None,
) -> ArenaSnapshot:
    """Fetch read-only ladder standings and recent matches from Battle Training MCP."""
    if limit < 1:
        raise ValueError("--limit must be >= 1")

    async with StreamableHttpMcpClient(url=mcp_url, http_client=http_client) as client:
        tools = await client.list_tools()

        ladder_entries: list[dict[str, Any]] = []
        if "get_ladder" in tools:
            ladder_payload = await client.call_read_only_tool("get_ladder", {"limit": limit})
            raw_entries = (
                ladder_payload.get("entries")
                or ladder_payload.get("ladder")
                or ladder_payload.get("bots")
                or []
            )
            if isinstance(raw_entries, list):
                ladder_entries = [e for e in raw_entries if isinstance(e, dict)][:limit]

        recent_matches: list[dict[str, Any]] = []
        if "list_matches" in tools:
            matches_payload = await client.call_read_only_tool("list_matches", {"limit": limit})
            raw_matches = matches_payload.get("matches") or matches_payload.get("items") or []
            if isinstance(raw_matches, list):
                recent_matches = [m for m in raw_matches if isinstance(m, dict)][:limit]

    return ArenaSnapshot(
        captured_at=datetime.now(UTC),
        mcp_url=mcp_url,
        tools_available=tools,
        ladder_entries=ladder_entries,
        recent_matches=recent_matches,
    )


def format_snapshot_summary(snapshot: ArenaSnapshot) -> str:
    """Format an ArenaSnapshot into a clean, readable memory note for Honcho."""
    lines = [
        f"Battle Training Arena Snapshot ({snapshot.captured_at.isoformat()})",
        f"Source MCP: {snapshot.mcp_url}",
        f"Discovered tools: {len(snapshot.tools_available)}",
        "",
        "Top Ladder Standings:",
    ]
    if snapshot.ladder_entries:
        for idx, entry in enumerate(snapshot.ladder_entries, start=1):
            bot_name = entry.get("bot") or entry.get("name") or entry.get("botId") or "unknown"
            rating = entry.get("rating") or entry.get("elo") or entry.get("score") or "n/a"
            lines.append(f"  {idx}. {bot_name} (rating={rating})")
    else:
        lines.append("  (no ladder entries returned)")

    lines.append("")
    lines.append("Recent Matches:")
    if snapshot.recent_matches:
        for match in snapshot.recent_matches:
            match_id = match.get("id") or match.get("matchId") or "unknown"
            winner = (
                match.get("winner")
                or match.get("winnerBot")
                or match.get("winner_bot_name")
                or match.get("status")
                or "n/a"
            )
            lines.append(f"  - {match_id}: winner={winner}")
    else:
        lines.append("  (no recent matches returned)")

    return sanitize("\n".join(lines))


def build_messages(
    peer: Any,
    content: str,
    metadata: dict[str, object] | None,
    created_at: datetime,
) -> list[Any]:
    """Build chunked Honcho messages, attaching metadata to the first chunk."""
    cleaned = sanitize(content)
    if not cleaned:
        cleaned = "(empty snapshot)"
    messages: list[Any] = []
    for start in range(0, len(cleaned), MAX_MESSAGE_LEN):
        chunk = cleaned[start : start + MAX_MESSAGE_LEN]
        msg_meta = metadata if start == 0 else None
        messages.append(peer.message(chunk, metadata=msg_meta, created_at=created_at))
    return messages


def send_messages(session: Any, messages: list[Any]) -> None:
    """Send Honcho messages in batches of 100."""
    for batch_start in range(0, len(messages), MAX_BATCH_SIZE):
        session.add_messages(messages[batch_start : batch_start + MAX_BATCH_SIZE])


def ingest_snapshot(
    honcho: Any,
    snapshot: ArenaSnapshot,
    session_prefix: str = "battle-training",
) -> tuple[str, int]:
    """Store an ArenaSnapshot as a Honcho session and return (session_id, message_count)."""
    stamp = snapshot.captured_at.strftime("%Y%m%dT%H%M%SZ")
    session_id = f"{session_prefix}-{stamp}"
    session = honcho.session(session_id)
    observer_peer = honcho.peer(peer_id_from("battle-training-scout"))

    metadata: dict[str, object] = {
        "source": "battle.training",
        "mcp_url": snapshot.mcp_url,
        "tools_count": len(snapshot.tools_available),
        "ladder_count": len(snapshot.ladder_entries),
        "matches_count": len(snapshot.recent_matches),
    }
    summary_text = format_snapshot_summary(snapshot)
    messages = build_messages(observer_peer, summary_text, metadata, snapshot.captured_at)
    send_messages(session, messages)
    return session_id, len(messages)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest public Battle Training MCP arena data into Honcho memory."
    )
    parser.add_argument(
        "--mcp-url",
        default=DEFAULT_MCP_URL,
        help=f"Streamable HTTP MCP endpoint (default: {DEFAULT_MCP_URL})",
    )
    parser.add_argument(
        "--workspace",
        default=os.environ.get("HONCHO_WORKSPACE", "battle_training"),
        help="Honcho workspace ID (default: HONCHO_WORKSPACE or 'battle_training')",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=5,
        help="Maximum ladder entries and recent matches to fetch (default: 5)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the formatted Honcho memory note without calling the Honcho API",
    )
    parser.add_argument(
        "--mock",
        action="store_true",
        help="Use deterministic offline fixture data instead of calling the live MCP server",
    )
    return parser.parse_args(argv)


async def _async_main(args: argparse.Namespace) -> int:
    if args.mock:
        snapshot = build_mock_snapshot(args.mcp_url)
    else:
        snapshot = await fetch_arena_snapshot(mcp_url=args.mcp_url, limit=args.limit)

    summary = format_snapshot_summary(snapshot)
    if args.dry_run:
        print(summary)
        return 0

    if not os.environ.get("HONCHO_API_KEY"):
        print(
            "Error: HONCHO_API_KEY is not set. Pass --dry-run to preview without Honcho.",
            file=sys.stderr,
        )
        return 1

    from honcho import Honcho

    honcho = Honcho(workspace_id=args.workspace)
    session_id, count = ingest_snapshot(honcho, snapshot)
    print(f"Stored {count} message(s) in Honcho session '{session_id}' (workspace='{args.workspace}').")
    return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    return asyncio.run(_async_main(args))


if __name__ == "__main__":
    raise SystemExit(main())
