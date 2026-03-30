"""
Lobster inter-agent communication protocol.

Subject routing, message types, and serialization for NATS-based
agent-to-agent messaging.
"""

import json
import time
import uuid
from dataclasses import asdict, dataclass, field
from enum import Enum


# ── Subject routing conventions ───────────────────────────────────────────────

def inbox_subject(agent_name: str) -> str:
    """Private inbox for an agent."""
    return f"lobster.{agent_name}.inbox"


def reply_subject(agent_name: str) -> str:
    """Private reply box for request-reply correlation."""
    return f"lobster.{agent_name}.reply"


def broadcast_subject() -> str:
    """Platform-wide broadcast (all agents receive)."""
    return "platform.broadcast"


def group_subject(run_id: str) -> str:
    """Group run event stream."""
    return f"group.{run_id}.events"


# ── Message types ─────────────────────────────────────────────────────────────

class MessageType(str, Enum):
    # Point-to-point
    QUERY = "query"
    RESPONSE = "response"
    DELEGATE = "delegate"
    REPORT = "report"

    # Group collaboration
    GROUP_START = "group_start"
    GROUP_DELEGATE = "group_delegate"
    GROUP_REPLY = "group_reply"
    GROUP_FINAL = "group_final"

    # Platform management
    HEARTBEAT = "heartbeat"
    CONFIG_PUSH = "config_push"
    PING = "ping"
    PONG = "pong"


class Visibility(str, Enum):
    RECIPIENT_ONLY = "recipient_only"
    GROUP_SHARED = "group_shared"
    PLATFORM = "platform"


# ── Message dataclass ─────────────────────────────────────────────────────────

@dataclass
class LobsterMessage:
    """Standard message format for lobster inter-agent communication."""
    msg_id: str
    msg_type: str
    from_agent: str
    to_agent: str
    content: str
    visibility: str = "recipient_only"
    correlation_id: str = ""
    reply_to: str = ""
    metadata: dict = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)

    def to_json(self) -> bytes:
        return json.dumps(asdict(self), ensure_ascii=False).encode("utf-8")

    @classmethod
    def from_json(cls, data: bytes) -> "LobsterMessage":
        d = json.loads(data)
        return cls(**d)

    @staticmethod
    def new_id() -> str:
        return uuid.uuid4().hex[:10]


# ── Factory helpers ───────────────────────────────────────────────────────────

def make_query(from_agent: str, to_agent: str, content: str, **kwargs) -> LobsterMessage:
    cid = LobsterMessage.new_id()
    return LobsterMessage(
        msg_id=LobsterMessage.new_id(),
        msg_type=MessageType.QUERY.value,
        from_agent=from_agent,
        to_agent=to_agent,
        content=content,
        correlation_id=cid,
        reply_to=reply_subject(from_agent),
        **kwargs,
    )


def make_response(from_agent: str, original: LobsterMessage, content: str, **kwargs) -> LobsterMessage:
    return LobsterMessage(
        msg_id=LobsterMessage.new_id(),
        msg_type=MessageType.RESPONSE.value,
        from_agent=from_agent,
        to_agent=original.from_agent,
        content=content,
        correlation_id=original.correlation_id,
        reply_to="",
        **kwargs,
    )


def make_ping(from_agent: str) -> LobsterMessage:
    cid = LobsterMessage.new_id()
    return LobsterMessage(
        msg_id=LobsterMessage.new_id(),
        msg_type=MessageType.PING.value,
        from_agent=from_agent,
        to_agent="*",
        content="ping",
        correlation_id=cid,
        reply_to=reply_subject(from_agent),
    )


def make_pong(from_agent: str, original: LobsterMessage) -> LobsterMessage:
    return LobsterMessage(
        msg_id=LobsterMessage.new_id(),
        msg_type=MessageType.PONG.value,
        from_agent=from_agent,
        to_agent=original.from_agent,
        content=f"pong from {from_agent}",
        correlation_id=original.correlation_id,
    )
