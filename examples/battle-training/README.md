# Honcho + Battle Training MCP Example

This example ingests public tactical arena telemetry (ladder standings and recent matches) from the keyless Streamable HTTP MCP server at `https://api.battle.training/mcp` into **Honcho** using the official `honcho-ai` Python SDK.

It follows the same session and peer ingestion pattern as [`examples/granola/honcho_granola.py`](../granola/honcho_granola.py), with two differences:
- **Zero authentication required** for the MCP server (public read-only tools only).
- **Strict read-only allowlist** (`list_ladders`, `get_ladder`, `list_matches`, `get_match`, `list_bots`, `get_bot`) so the script never invokes mutating or credentialed tools.

## Prerequisites

```bash
pip install honcho-ai httpx
```

## Quick Start

### 1. Preview live MCP telemetry (no Honcho key needed)

```bash
python examples/battle-training/honcho_battle_training.py --dry-run --limit 5
```

### 2. Ingest into Honcho memory

```bash
export HONCHO_API_KEY="your-honcho-api-key"
export HONCHO_WORKSPACE="battle_training"
python examples/battle-training/honcho_battle_training.py --limit 5
```

### 3. Offline smoke run and unit tests

```bash
python examples/battle-training/honcho_battle_training.py --mock --dry-run
pytest examples/battle-training/test_honcho_battle_training.py
```

## Security Notes

- The client only calls public read-only MCP tools listed in `READ_ONLY_TOOLS` and rejects any other tool name locally before sending a request.
- No bearer tokens or credentials are sent to the MCP endpoint.
- Fetched text is sanitized for NUL/control characters and chunked within Honcho's message length limit before ingestion.
