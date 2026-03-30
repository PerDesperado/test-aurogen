"""🦞 Lobster inter-agent communication channel via NATS."""

from channels.lobster.channel import LobsterChannel
from channels.lobster.protocol import LobsterMessage, MessageType, Visibility

__all__ = ["LobsterChannel", "LobsterMessage", "MessageType", "Visibility"]
