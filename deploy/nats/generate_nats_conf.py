#!/usr/bin/env python3
"""
Generate NATS server config with per-architect ACL.

Usage:
    python generate_nats_conf.py --boss-password SECRET \
        --architects peilinxing:pass1,charlesun:pass2 \
        --output nats-server.conf

The generated config enforces:
  - Boss has full pub/sub access
  - Each architect can only pub to boss + own reply + broadcast
  - Architects CANNOT publish to each other's inbox
"""

import argparse
import textwrap


def generate_architect_block(name: str, password: str) -> str:
    return textwrap.dedent(f"""\
        {{
            user: "{name}"
            password: "{password}"
            permissions: {{
                publish: {{
                    allow: [
                        "lobster.boss.inbox",
                        "lobster.boss.reply",
                        "lobster.{name}.reply",
                        "platform.broadcast"
                    ]
                    deny: [
                        "lobster.*.inbox"
                    ]
                }}
                subscribe: {{
                    allow: [
                        "lobster.{name}.inbox",
                        "lobster.{name}.reply",
                        "platform.broadcast"
                    ]
                }}
            }}
        }}""")


def generate_config(
    boss_password: str,
    architects: list[tuple[str, str]],
    cluster_peer: str = "",
) -> str:
    architect_blocks = []
    for name, pwd in architects:
        architect_blocks.append(generate_architect_block(name, pwd))

    architects_str = "\n\n        ".join(architect_blocks)

    cluster_section = ""
    if cluster_peer:
        cluster_section = textwrap.dedent(f"""
        cluster {{
            name: lobster-cluster
            listen: 0.0.0.0:6222
            routes: [
                nats-route://{cluster_peer}:6222
            ]
        }}
        """)

    return textwrap.dedent(f"""\
        # Auto-generated NATS config for Lobster inter-agent communication
        listen: 0.0.0.0:4222
        http_port: 8222
        max_payload: 1048576
        max_connections: 256

        authorization {{
            users = [
                {{
                    user: "boss"
                    password: "{boss_password}"
                    permissions: {{
                        publish: ">"
                        subscribe: ">"
                    }}
                }}

                {architects_str}
            ]
        }}
        {cluster_section}""")


def main():
    parser = argparse.ArgumentParser(description="Generate NATS ACL config")
    parser.add_argument("--boss-password", required=True, help="Boss user password")
    parser.add_argument(
        "--architects", required=True,
        help="Comma-separated architect:password pairs (e.g., peilinxing:pass1,charlesun:pass2)",
    )
    parser.add_argument("--cluster-peer", default="", help="Cluster peer address for multi-CVM")
    parser.add_argument("--output", default="nats-server.conf", help="Output file path")

    args = parser.parse_args()

    architects = []
    for pair in args.architects.split(","):
        parts = pair.strip().split(":", 1)
        if len(parts) != 2:
            parser.error(f"Invalid architect format: {pair}. Use name:password")
        architects.append((parts[0], parts[1]))

    config = generate_config(args.boss_password, architects, args.cluster_peer)

    with open(args.output, "w") as f:
        f.write(config)
    print(f"Generated NATS config: {args.output} ({len(architects)} architects)")


if __name__ == "__main__":
    main()
