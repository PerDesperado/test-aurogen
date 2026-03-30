"""
LobsterChannel — NATS-based inter-agent communication channel for Aurogen.

Integrates the lobster-comm-poc's NATSLobsterChannel into Aurogen's channel system.
Supports:
  - Inbound: NATS subscription → inbound_queue (standard Aurogen message flow)
  - Outbound: send(chat_id, content) → NATS publish to target agent
  - Request-reply: correlation_id-based async request/response
  - Broadcast: platform.broadcast subject
  - ACL: configurable access control (architects cannot directly communicate by default)
"""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING

from loguru import logger

from channels.base import BaseChannel
from channels.lobster.protocol import (
    LobsterMessage,
    MessageType,
    inbox_subject,
    reply_subject,
    broadcast_subject,
    make_response,
    make_pong,
)
from channels.lobster.acl import LobsterACL, ACLConfig, ACLRule, ACLAction, AgentRole
from message.events import InboundMessage
from message.queue_manager import get_inbound_queue

if TYPE_CHECKING:
    from message.events import AgentEvent

try:
    import nats
    from nats.aio.client import Client as NATSClient
    NATS_AVAILABLE = True
except ImportError:
    NATS_AVAILABLE = False
    NATSClient = None  # type: ignore[assignment,misc]


class LobsterChannel(BaseChannel):
    """
    NATS-based lobster inter-agent communication channel.

    settings:
        nats_url      : NATS server URL (default: nats://localhost:4222)
        nats_token    : NATS authentication token (optional)
        nats_user     : NATS username (optional)
        nats_password : NATS password (optional)
        agent_role    : Role of this agent: "boss" / "architect" / "platform" (default: "architect")
        acl_enabled   : Enable ACL enforcement (default: true)
        acl_rules     : Additional ACL rules as JSON array (optional)
    """

    def __init__(self, channel_key: str, settings: dict):
        self.name = channel_key
        self._nats_url: str = settings.get("nats_url", "nats://localhost:4222")
        self._nats_token: str = settings.get("nats_token", "")
        self._nats_user: str = settings.get("nats_user", "")
        self._nats_password: str = settings.get("nats_password", "")
        self._agent_role: str = settings.get("agent_role", AgentRole.ARCHITECT.value)
        self._acl_enabled: bool = settings.get("acl_enabled", True)
        self._extra_acl_rules: list = settings.get("acl_rules", [])

        self._nc: NATSClient | None = None  # type: ignore[assignment]
        self._subs: list = []
        self._reply_futures: dict[str, asyncio.Future] = {}
        self._running = False
        self._acl: LobsterACL | None = None

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def start(self) -> None:
        if not NATS_AVAILABLE:
            logger.error(
                "[{}] nats-py not installed, run: pip install nats-py",
                self.name,
            )
            return

        # Build NATS connection options
        connect_opts: dict = {"servers": [self._nats_url]}
        if self._nats_token:
            connect_opts["token"] = self._nats_token
        if self._nats_user and self._nats_password:
            connect_opts["user"] = self._nats_user
            connect_opts["password"] = self._nats_password

        try:
            self._nc = await nats.connect(**connect_opts)
        except Exception as e:
            logger.error("[{}] Failed to connect to NATS at {}: {}", self.name, self._nats_url, e)
            return

        self._running = True

        # Derive agent_name from channel_key (e.g., "lobster_boss" → "boss")
        agent_name = self._get_agent_name()

        # Initialize ACL
        self._init_acl(agent_name)

        # Subscribe to inbox, reply, and broadcast
        try:
            sub_inbox = await self._nc.subscribe(
                inbox_subject(agent_name),
                cb=self._handle_inbox,
            )
            self._subs.append(sub_inbox)

            sub_reply = await self._nc.subscribe(
                reply_subject(agent_name),
                cb=self._handle_reply,
            )
            self._subs.append(sub_reply)

            sub_broadcast = await self._nc.subscribe(
                broadcast_subject(),
                cb=self._handle_inbox,
            )
            self._subs.append(sub_broadcast)
        except Exception as e:
            logger.error("[{}] Failed to subscribe to NATS subjects: {}", self.name, e)
            return

        logger.info(
            "[{}] Lobster channel started (agent={}, role={}, acl={})",
            self.name, agent_name, self._agent_role, self._acl_enabled,
        )
        logger.info("[{}]   inbox:     {}", self.name, inbox_subject(agent_name))
        logger.info("[{}]   reply:     {}", self.name, reply_subject(agent_name))
        logger.info("[{}]   broadcast: {}", self.name, broadcast_subject())

    async def stop(self) -> None:
        self._running = False

        # Cancel pending futures
        for cid, future in self._reply_futures.items():
            if not future.done():
                future.cancel()
        self._reply_futures.clear()

        # Unsubscribe
        for sub in self._subs:
            try:
                await sub.unsubscribe()
            except Exception:
                pass
        self._subs.clear()

        # Drain NATS connection
        if self._nc:
            try:
                await self._nc.drain()
            except Exception as e:
                logger.warning("[{}] NATS drain error: {}", self.name, e)
            self._nc = None

        logger.info("[{}] Lobster channel stopped", self.name)

    # ── Outbound: send (BaseChannel interface) ────────────────────────────────

    async def send(self, chat_id: str, content: str) -> None:
        """
        Send the final reply to a lobster agent.

        chat_id format: "{target_agent}" or "{target_agent}:{correlation_id}"
        """
        if not self._nc or not self._running:
            logger.warning("[{}] Channel not running, cannot send", self.name)
            return

        agent_name = self._get_agent_name()

        # Parse chat_id
        parts = chat_id.split(":", 1)
        target_agent = parts[0]
        correlation_id = parts[1] if len(parts) > 1 else ""

        # ACL check on outbound
        if self._acl and not self._acl.check(agent_name, target_agent, MessageType.RESPONSE.value):
            logger.warning("[{}] ACL denied send from {} to {}", self.name, agent_name, target_agent)
            return

        msg = LobsterMessage(
            msg_id=LobsterMessage.new_id(),
            msg_type=MessageType.RESPONSE.value,
            from_agent=agent_name,
            to_agent=target_agent,
            content=content,
            correlation_id=correlation_id,
        )

        target = reply_subject(target_agent)
        try:
            await self._nc.publish(target, msg.to_json())
            logger.debug("[{}] → [response] to {} ({})", self.name, target_agent, target)
        except Exception as e:
            logger.error("[{}] Failed to publish to {}: {}", self.name, target, e)

    async def notify(self, event: "AgentEvent") -> None:
        """Push intermediate events — lobster channel does not push intermediate events."""
        pass

    # ── Inbound handlers ──────────────────────────────────────────────────────

    async def _handle_inbox(self, msg) -> None:
        """Handle messages arriving at the private inbox or broadcast."""
        try:
            lobster_msg = LobsterMessage.from_json(msg.data)
            agent_name = self._get_agent_name()

            logger.debug(
                "[{}] ← [{}] from {}: {}",
                self.name, lobster_msg.msg_type, lobster_msg.from_agent,
                lobster_msg.content[:80],
            )

            # Auto-reply to PING
            if lobster_msg.msg_type == MessageType.PING.value:
                pong = make_pong(agent_name, lobster_msg)
                await self._publish_message(pong)
                return

            # ACL check on inbound
            if self._acl and not self._acl.check(
                lobster_msg.from_agent, agent_name, lobster_msg.msg_type
            ):
                logger.warning(
                    "[{}] ACL denied inbound from {} (type={})",
                    self.name, lobster_msg.from_agent, lobster_msg.msg_type,
                )
                return

            # Convert to Aurogen InboundMessage and enqueue
            # session_id format: "{channel_key}@{from_agent}:{correlation_id}"
            chat_id = lobster_msg.from_agent
            if lobster_msg.correlation_id:
                chat_id = f"{lobster_msg.from_agent}:{lobster_msg.correlation_id}"

            session_id = f"{self.name}@{chat_id}"

            await get_inbound_queue().put(InboundMessage(
                session_id=session_id,
                content=lobster_msg.content,
                metadata={
                    "lobster_msg_id": lobster_msg.msg_id,
                    "msg_type": lobster_msg.msg_type,
                    "from_agent": lobster_msg.from_agent,
                    "to_agent": lobster_msg.to_agent,
                    "correlation_id": lobster_msg.correlation_id,
                    "visibility": lobster_msg.visibility,
                    "reply_to": lobster_msg.reply_to,
                    "timestamp": lobster_msg.timestamp,
                },
            ))

        except Exception as e:
            logger.error("[{}] Error handling inbox message: {}", self.name, e)

    async def _handle_reply(self, msg) -> None:
        """Handle reply messages (for request-reply correlation)."""
        try:
            lobster_msg = LobsterMessage.from_json(msg.data)
            logger.debug(
                "[{}] ← [reply] from {}: {}",
                self.name, lobster_msg.from_agent, lobster_msg.content[:80],
            )

            # Check if there's a waiting Future
            cid = lobster_msg.correlation_id
            if cid in self._reply_futures:
                future = self._reply_futures.pop(cid)
                if not future.done():
                    future.set_result(lobster_msg)
            else:
                # No waiting Future — treat as regular inbound
                await self._handle_inbox(msg)

        except Exception as e:
            logger.error("[{}] Error handling reply: {}", self.name, e)

    # ── Extended messaging APIs (beyond BaseChannel) ──────────────────────────

    async def request(self, msg: LobsterMessage, timeout: float = 30.0) -> LobsterMessage:
        """Send a request and wait for a correlated reply (request-reply pattern)."""
        if not self._nc:
            raise RuntimeError("Channel not started")

        loop = asyncio.get_event_loop()
        future: asyncio.Future[LobsterMessage] = loop.create_future()
        self._reply_futures[msg.correlation_id] = future

        await self._nc.publish(inbox_subject(msg.to_agent), msg.to_json())
        logger.debug("[{}] → [request] to {}: {}", self.name, msg.to_agent, msg.content[:80])

        try:
            return await asyncio.wait_for(future, timeout=timeout)
        except asyncio.TimeoutError:
            self._reply_futures.pop(msg.correlation_id, None)
            raise TimeoutError(
                f"Request to {msg.to_agent} timed out after {timeout}s "
                f"(correlation_id={msg.correlation_id})"
            )

    async def broadcast(self, msg: LobsterMessage) -> None:
        """Broadcast a message to all agents on the platform."""
        if not self._nc:
            raise RuntimeError("Channel not started")
        await self._nc.publish(broadcast_subject(), msg.to_json())
        logger.debug("[{}] → [broadcast]: {}", self.name, msg.content[:80])

    async def send_lobster_message(self, msg: LobsterMessage) -> None:
        """Send a LobsterMessage directly (for advanced use cases)."""
        await self._publish_message(msg)

    # ── Internal helpers ──────────────────────────────────────────────────────

    def _get_agent_name(self) -> str:
        """
        Derive the agent name used for NATS subjects.
        Uses the channel_key, stripping 'lobster_' prefix if present.
        E.g., "lobster_boss" → "boss", "peilinxing" → "peilinxing"
        """
        name = self.name
        if name.startswith("lobster_"):
            name = name[len("lobster_"):]
        return name

    def _init_acl(self, agent_name: str) -> None:
        """Initialize ACL with the configured role and extra rules."""
        if not self._acl_enabled:
            self._acl = None
            return

        self._acl = LobsterACL()
        self._acl.set_agent_role(agent_name, self._agent_role)

        # Parse and add extra rules from settings
        for rule_dict in self._extra_acl_rules:
            try:
                self._acl.add_rule(ACLRule(
                    from_role=rule_dict.get("from_role"),
                    to_role=rule_dict.get("to_role"),
                    from_agent=rule_dict.get("from_agent"),
                    to_agent=rule_dict.get("to_agent"),
                    msg_type=rule_dict.get("msg_type"),
                    action=ACLAction(rule_dict.get("action", "allow")),
                    description=rule_dict.get("description", ""),
                ))
            except Exception as e:
                logger.warning("[{}] Invalid ACL rule: {}, error: {}", self.name, rule_dict, e)

    async def _publish_message(self, msg: LobsterMessage) -> None:
        """Publish a LobsterMessage to the appropriate NATS subject."""
        if not self._nc:
            raise RuntimeError("Channel not started")

        if msg.msg_type in (MessageType.RESPONSE.value, MessageType.PONG.value):
            target = reply_subject(msg.to_agent)
        else:
            target = msg.reply_to or inbox_subject(msg.to_agent)

        await self._nc.publish(target, msg.to_json())
        logger.debug(
            "[{}] → [{}] to {} ({})",
            self.name, msg.msg_type, msg.to_agent, target,
        )

    # ── ACL query API ─────────────────────────────────────────────────────────

    def get_acl(self) -> LobsterACL | None:
        return self._acl

    def get_acl_status(self) -> dict:
        if self._acl:
            return self._acl.to_dict()
        return {"enabled": False}
