#!/usr/bin/env python3
"""
Lobster MCP Bridge — NATS-based inter-agent communication as an MCP Server.

This is a STANDALONE MCP server that bridges any OpenClaw instance into
the Lobster NATS messaging network. OpenClaw doesn't need any code changes —
just add this as an MCP server in its config.

Architecture:
    ┌─────────────┐  MCP (stdio)  ┌──────────────┐  NATS  ┌─────────────┐
    │  OpenClaw A  │◄════════════►│ Lobster      │◄══════►│ NATS Server │
    │  (unchanged) │               │ MCP Bridge   │        │             │
    └─────────────┘               └──────────────┘        └──────┬──────┘
                                                                  │
    ┌─────────────┐  MCP (stdio)  ┌──────────────┐  NATS         │
    │  OpenClaw B  │◄════════════►│ Lobster      │◄══════════════┘
    │  (unchanged) │               │ MCP Bridge   │
    └─────────────┘               └──────────────┘

Usage:
    # As an MCP server for OpenClaw (stdio mode):
    python lobster_mcp_server.py --agent-name boss --nats-url nats://localhost:4222

    # With NATS auth:
    python lobster_mcp_server.py --agent-name peilinxing \
        --nats-url nats://localhost:4222 \
        --nats-user peilinxing --nats-password MyPass

OpenClaw MCP config (~/.openclaw/config.json or AGENTS.md):
    {
        "mcpServers": {
            "lobster": {
                "command": "python3",
                "args": ["/path/to/lobster_mcp_server.py", "--agent-name", "boss"]
            }
        }
    }
"""

import argparse
import asyncio
import json
import sys
import time
import uuid
from typing import Any

# ── Inline protocol (self-contained, no external dependency on Aurogen) ───────

def inbox_subject(agent_name: str) -> str:
    return f"lobster.{agent_name}.inbox"

def reply_subject(agent_name: str) -> str:
    return f"lobster.{agent_name}.reply"

def broadcast_subject() -> str:
    return "platform.broadcast"

def new_id() -> str:
    return uuid.uuid4().hex[:10]

def make_msg(
    msg_type: str,
    from_agent: str,
    to_agent: str,
    content: str,
    correlation_id: str = "",
    reply_to: str = "",
    visibility: str = "recipient_only",
    metadata: dict | None = None,
) -> dict:
    return {
        "msg_id": new_id(),
        "msg_type": msg_type,
        "from_agent": from_agent,
        "to_agent": to_agent,
        "content": content,
        "visibility": visibility,
        "correlation_id": correlation_id or new_id(),
        "reply_to": reply_to,
        "metadata": metadata or {},
        "timestamp": time.time(),
    }

# ── NATS connection manager ──────────────────────────────────────────────────

class NATSBridge:
    """Manages NATS connection, subscriptions, and message routing."""

    def __init__(self, agent_name: str, nats_url: str, nats_user: str = "", nats_password: str = ""):
        self.agent_name = agent_name
        self.nats_url = nats_url
        self.nats_user = nats_user
        self.nats_password = nats_password
        self._nc = None
        self._subs = []
        self._reply_futures: dict[str, asyncio.Future] = {}
        self._inbox_messages: asyncio.Queue = asyncio.Queue(maxsize=100)

    async def connect(self):
        import nats
        opts: dict[str, Any] = {"servers": [self.nats_url]}
        if self.nats_user and self.nats_password:
            opts["user"] = self.nats_user
            opts["password"] = self.nats_password

        self._nc = await nats.connect(**opts)

        # Subscribe to inbox, reply, broadcast
        self._subs.append(await self._nc.subscribe(
            inbox_subject(self.agent_name), cb=self._on_inbox
        ))
        self._subs.append(await self._nc.subscribe(
            reply_subject(self.agent_name), cb=self._on_reply
        ))
        self._subs.append(await self._nc.subscribe(
            broadcast_subject(), cb=self._on_inbox
        ))

        _log(f"Connected to NATS at {self.nats_url} as '{self.agent_name}'")
        _log(f"  inbox:     {inbox_subject(self.agent_name)}")
        _log(f"  reply:     {reply_subject(self.agent_name)}")
        _log(f"  broadcast: {broadcast_subject()}")

    async def disconnect(self):
        for sub in self._subs:
            await sub.unsubscribe()
        if self._nc:
            await self._nc.drain()

    async def _on_inbox(self, msg):
        data = json.loads(msg.data)
        # Auto pong
        if data.get("msg_type") == "ping":
            pong = make_msg("pong", self.agent_name, data["from_agent"],
                            f"pong from {self.agent_name}",
                            correlation_id=data.get("correlation_id", ""))
            await self._nc.publish(reply_subject(data["from_agent"]),
                                   json.dumps(pong).encode())
            return
        await self._inbox_messages.put(data)

    async def _on_reply(self, msg):
        data = json.loads(msg.data)
        cid = data.get("correlation_id", "")
        if cid in self._reply_futures:
            future = self._reply_futures.pop(cid)
            if not future.done():
                future.set_result(data)
        else:
            await self._inbox_messages.put(data)

    async def send_query(self, to_agent: str, content: str, timeout: float = 30.0) -> dict:
        """Send a query and wait for reply (request-reply)."""
        cid = new_id()
        msg = make_msg("query", self.agent_name, to_agent, content,
                       correlation_id=cid,
                       reply_to=reply_subject(self.agent_name))

        loop = asyncio.get_event_loop()
        future = loop.create_future()
        self._reply_futures[cid] = future

        await self._nc.publish(inbox_subject(to_agent),
                               json.dumps(msg).encode())

        try:
            result = await asyncio.wait_for(future, timeout=timeout)
            return result
        except asyncio.TimeoutError:
            self._reply_futures.pop(cid, None)
            return {"error": f"Timeout waiting for reply from {to_agent} after {timeout}s"}

    async def send_message(self, to_agent: str, content: str, msg_type: str = "delegate") -> dict:
        """Send a one-way message (no reply expected)."""
        msg = make_msg(msg_type, self.agent_name, to_agent, content,
                       reply_to=reply_subject(self.agent_name))
        await self._nc.publish(inbox_subject(to_agent),
                               json.dumps(msg).encode())
        return {"status": "sent", "msg_id": msg["msg_id"], "to": to_agent}

    async def send_broadcast(self, content: str) -> dict:
        """Broadcast to all agents."""
        msg = make_msg("config_push", self.agent_name, "*", content,
                       visibility="platform")
        await self._nc.publish(broadcast_subject(),
                               json.dumps(msg).encode())
        return {"status": "broadcast_sent", "msg_id": msg["msg_id"]}

    async def check_inbox(self, timeout: float = 1.0) -> list[dict]:
        """Check inbox for pending messages."""
        messages = []
        try:
            while True:
                msg = self._inbox_messages.get_nowait()
                messages.append(msg)
        except asyncio.QueueEmpty:
            pass

        if not messages and timeout > 0:
            try:
                msg = await asyncio.wait_for(self._inbox_messages.get(), timeout=timeout)
                messages.append(msg)
            except asyncio.TimeoutError:
                pass

        return messages

    async def ping(self, to_agent: str, timeout: float = 5.0) -> dict:
        """Ping another agent."""
        cid = new_id()
        msg = make_msg("ping", self.agent_name, "*", "ping",
                       correlation_id=cid,
                       reply_to=reply_subject(self.agent_name))

        loop = asyncio.get_event_loop()
        future = loop.create_future()
        self._reply_futures[cid] = future

        await self._nc.publish(inbox_subject(to_agent),
                               json.dumps(msg).encode())

        try:
            result = await asyncio.wait_for(future, timeout=timeout)
            return {"status": "pong", "from": result.get("from_agent"), "latency_ok": True}
        except asyncio.TimeoutError:
            self._reply_futures.pop(cid, None)
            return {"status": "timeout", "agent": to_agent}


def _log(msg: str):
    """Log to stderr (MCP uses stdout for protocol)."""
    print(f"[LobsterBridge] {msg}", file=sys.stderr, flush=True)


# ── MCP Server implementation ────────────────────────────────────────────────

async def run_mcp_server(bridge: NATSBridge):
    """Run as MCP server over stdio."""
    from mcp.server import Server
    from mcp.server.stdio import stdio_server
    from mcp import types

    server = Server("lobster-bridge")

    @server.list_tools()
    async def list_tools() -> list[types.Tool]:
        return [
            types.Tool(
                name="lobster_query",
                description=(
                    "Send a query to another agent (lobster) and wait for their reply. "
                    "Use this when you need information or a response from a specific agent. "
                    "Example: ask architect 'peilinxing' about project status."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "to_agent": {
                            "type": "string",
                            "description": "Target agent name (e.g., 'boss', 'peilinxing', 'charlesun')",
                        },
                        "content": {
                            "type": "string",
                            "description": "Message content to send",
                        },
                        "timeout": {
                            "type": "number",
                            "description": "Max seconds to wait for reply (default: 30)",
                            "default": 30,
                        },
                    },
                    "required": ["to_agent", "content"],
                },
            ),
            types.Tool(
                name="lobster_send",
                description=(
                    "Send a one-way message to another agent without waiting for a reply. "
                    "Use this for delegating tasks, sending reports, or notifications."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "to_agent": {
                            "type": "string",
                            "description": "Target agent name",
                        },
                        "content": {
                            "type": "string",
                            "description": "Message content to send",
                        },
                        "msg_type": {
                            "type": "string",
                            "description": "Message type: 'delegate' (assign task), 'report' (status update), 'query' (question)",
                            "enum": ["delegate", "report", "query"],
                            "default": "delegate",
                        },
                    },
                    "required": ["to_agent", "content"],
                },
            ),
            types.Tool(
                name="lobster_broadcast",
                description="Broadcast a message to ALL agents on the platform.",
                inputSchema={
                    "type": "object",
                    "properties": {
                        "content": {
                            "type": "string",
                            "description": "Broadcast message content",
                        },
                    },
                    "required": ["content"],
                },
            ),
            types.Tool(
                name="lobster_inbox",
                description=(
                    "Check your inbox for any pending messages from other agents. "
                    "Call this periodically or when you expect incoming messages."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "timeout": {
                            "type": "number",
                            "description": "Seconds to wait for new messages (default: 2)",
                            "default": 2,
                        },
                    },
                },
            ),
            types.Tool(
                name="lobster_ping",
                description="Ping another agent to check if they are online and responsive.",
                inputSchema={
                    "type": "object",
                    "properties": {
                        "to_agent": {
                            "type": "string",
                            "description": "Agent name to ping",
                        },
                    },
                    "required": ["to_agent"],
                },
            ),
        ]

    @server.call_tool()
    async def call_tool(name: str, arguments: dict) -> list[types.TextContent]:
        try:
            if name == "lobster_query":
                result = await bridge.send_query(
                    arguments["to_agent"],
                    arguments["content"],
                    timeout=arguments.get("timeout", 30),
                )
            elif name == "lobster_send":
                result = await bridge.send_message(
                    arguments["to_agent"],
                    arguments["content"],
                    msg_type=arguments.get("msg_type", "delegate"),
                )
            elif name == "lobster_broadcast":
                result = await bridge.send_broadcast(arguments["content"])
            elif name == "lobster_inbox":
                messages = await bridge.check_inbox(
                    timeout=arguments.get("timeout", 2),
                )
                if messages:
                    result = {
                        "message_count": len(messages),
                        "messages": [
                            {
                                "from": m.get("from_agent"),
                                "type": m.get("msg_type"),
                                "content": m.get("content"),
                                "time": m.get("timestamp"),
                            }
                            for m in messages
                        ],
                    }
                else:
                    result = {"message_count": 0, "messages": []}
            elif name == "lobster_ping":
                result = await bridge.ping(arguments["to_agent"])
            else:
                result = {"error": f"Unknown tool: {name}"}

            return [types.TextContent(
                type="text",
                text=json.dumps(result, ensure_ascii=False, indent=2),
            )]
        except Exception as e:
            return [types.TextContent(
                type="text",
                text=json.dumps({"error": str(e)}),
            )]

    _log("Starting MCP server (stdio mode)...")
    async with stdio_server() as (read_stream, write_stream):
        await server.run(read_stream, write_stream, server.create_initialization_options())


# ── Entry point ──────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Lobster MCP Bridge for OpenClaw")
    parser.add_argument("--agent-name", required=True, help="This agent's name in the lobster network")
    parser.add_argument("--nats-url", default="nats://localhost:4222", help="NATS server URL")
    parser.add_argument("--nats-user", default="", help="NATS username")
    parser.add_argument("--nats-password", default="", help="NATS password")
    args = parser.parse_args()

    async def run():
        bridge = NATSBridge(
            agent_name=args.agent_name,
            nats_url=args.nats_url,
            nats_user=args.nats_user,
            nats_password=args.nats_password,
        )
        await bridge.connect()
        try:
            await run_mcp_server(bridge)
        finally:
            await bridge.disconnect()

    asyncio.run(run())


if __name__ == "__main__":
    main()
