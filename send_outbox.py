#!/usr/bin/env python3
"""Queue a directed message in the persistent bot's local SQLite outbox."""
import argparse
from contextlib import closing

import newton_bot
import newton_db


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=f"{newton_bot.BASE}/config.json")
    parser.add_argument("server")
    parser.add_argument("channel")
    parser.add_argument("message", nargs="+")
    args = parser.parse_args()
    try:
        config = newton_bot.load_config(args.config)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    server = config["servers"].get(args.server)
    if not server or args.channel not in server["channels"]:
        parser.error("server and channel must match the bot configuration")
    text = newton_bot.clean_privmsg(args.channel, " ".join(args.message))
    if not text:
        parser.error("message is empty after normalization")
    with closing(newton_db.connect()) as conn:
        queued = newton_db.enqueue_outbox(conn, args.server, args.channel, text)
    print(f"{'Queued' if queued else 'Already queued'} for {args.server} {args.channel}")


if __name__ == "__main__":
    main()
