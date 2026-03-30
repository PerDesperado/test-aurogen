"""
Lobster ACL (Access Control Layer).

Enforces communication policies between agents at the application level.
Default policy: architects CANNOT directly communicate with each other;
all inter-architect messages must go through the boss/platform.

ACL rules are checked BEFORE dispatching inbound messages to the agent loop.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

from loguru import logger


class AgentRole(str, Enum):
    """Agent roles for ACL decisions."""
    BOSS = "boss"
    ARCHITECT = "architect"
    PLATFORM = "platform"


class ACLAction(str, Enum):
    ALLOW = "allow"
    DENY = "deny"


@dataclass
class ACLRule:
    """A single ACL rule."""
    from_role: Optional[str] = None   # None = any
    to_role: Optional[str] = None     # None = any
    from_agent: Optional[str] = None  # None = any
    to_agent: Optional[str] = None    # None = any
    msg_type: Optional[str] = None    # None = any
    action: ACLAction = ACLAction.ALLOW
    description: str = ""


@dataclass
class ACLConfig:
    """ACL configuration."""
    enabled: bool = True
    default_action: ACLAction = ACLAction.ALLOW
    # Agent name → role mapping
    agent_roles: dict[str, str] = field(default_factory=dict)
    # Ordered rules (first match wins)
    rules: list[ACLRule] = field(default_factory=list)


# ── Default policy: architects cannot directly message each other ─────────

DEFAULT_ACL_CONFIG = ACLConfig(
    enabled=True,
    default_action=ACLAction.ALLOW,
    agent_roles={},  # populated from settings
    rules=[
        ACLRule(
            from_role=AgentRole.ARCHITECT.value,
            to_role=AgentRole.ARCHITECT.value,
            action=ACLAction.DENY,
            description="Architects cannot directly communicate with each other",
        ),
        # Platform/Boss can talk to anyone
        ACLRule(
            from_role=AgentRole.BOSS.value,
            to_role=None,
            action=ACLAction.ALLOW,
            description="Boss can communicate with any agent",
        ),
        ACLRule(
            from_role=AgentRole.PLATFORM.value,
            to_role=None,
            action=ACLAction.ALLOW,
            description="Platform can communicate with any agent",
        ),
        # Pong/heartbeat always allowed
        ACLRule(
            msg_type="pong",
            action=ACLAction.ALLOW,
            description="Pong responses always allowed",
        ),
        ACLRule(
            msg_type="ping",
            action=ACLAction.ALLOW,
            description="Ping always allowed",
        ),
        ACLRule(
            msg_type="heartbeat",
            action=ACLAction.ALLOW,
            description="Heartbeat always allowed",
        ),
    ],
)


class LobsterACL:
    """
    Evaluates ACL rules against incoming lobster messages.

    Usage:
        acl = LobsterACL(config)
        if acl.check(from_agent, to_agent, msg_type):
            # deliver message
        else:
            # drop / reject
    """

    def __init__(self, config: ACLConfig | None = None):
        self._config = config or DEFAULT_ACL_CONFIG

    @property
    def enabled(self) -> bool:
        return self._config.enabled

    def set_agent_role(self, agent_name: str, role: str) -> None:
        """Register an agent's role for ACL evaluation."""
        self._config.agent_roles[agent_name] = role

    def get_agent_role(self, agent_name: str) -> str | None:
        return self._config.agent_roles.get(agent_name)

    def add_rule(self, rule: ACLRule, priority: int = -1) -> None:
        """Add a rule. priority=-1 appends to end."""
        if priority < 0:
            self._config.rules.append(rule)
        else:
            self._config.rules.insert(priority, rule)

    def check(self, from_agent: str, to_agent: str, msg_type: str = "") -> bool:
        """
        Check if a message from `from_agent` to `to_agent` is allowed.

        Returns True if allowed, False if denied.
        First matching rule wins; if no rule matches, falls back to default_action.
        """
        if not self._config.enabled:
            return True

        from_role = self._config.agent_roles.get(from_agent)
        to_role = self._config.agent_roles.get(to_agent)

        for rule in self._config.rules:
            if self._rule_matches(rule, from_agent, to_agent, from_role, to_role, msg_type):
                if rule.action == ACLAction.DENY:
                    logger.warning(
                        "[LobsterACL] DENIED: {} → {} (type={}), rule: {}",
                        from_agent, to_agent, msg_type, rule.description,
                    )
                    return False
                return True

        # No rule matched → use default
        return self._config.default_action == ACLAction.ALLOW

    @staticmethod
    def _rule_matches(
        rule: ACLRule,
        from_agent: str,
        to_agent: str,
        from_role: str | None,
        to_role: str | None,
        msg_type: str,
    ) -> bool:
        """Check if a rule matches the given parameters."""
        # msg_type filter (if rule specifies msg_type, check it first)
        if rule.msg_type is not None and rule.msg_type != msg_type:
            return False

        # from_agent / from_role filter
        if rule.from_agent is not None and rule.from_agent != from_agent:
            return False
        if rule.from_role is not None and rule.from_role != from_role:
            return False

        # to_agent / to_role filter
        if rule.to_agent is not None and rule.to_agent != to_agent:
            return False
        if rule.to_role is not None and rule.to_role != to_role:
            return False

        return True

    def to_dict(self) -> dict:
        """Serialize ACL config for API/debug."""
        return {
            "enabled": self._config.enabled,
            "default_action": self._config.default_action.value,
            "agent_roles": dict(self._config.agent_roles),
            "rules_count": len(self._config.rules),
            "rules": [
                {
                    "from_role": r.from_role,
                    "to_role": r.to_role,
                    "from_agent": r.from_agent,
                    "to_agent": r.to_agent,
                    "msg_type": r.msg_type,
                    "action": r.action.value,
                    "description": r.description,
                }
                for r in self._config.rules
            ],
        }
