"""Entry point: python -m src --id N [--config cluster.toml] [options]."""
import argparse
import asyncio
import logging
import sys

from .commands import Commands
from .config import load_node
from .election import Election
from .history import HistoryStore
from .log_setup import setup_logging
from .node import Node
from .replication import Replication
from .terminal import erase_typed_line
from .transport import Transport

log = logging.getLogger("main")


async def run(node: Node, history: HistoryStore) -> None:
    transport = Transport(node)
    election = Election(node)
    replication = Replication(node, history=history)
    commands = Commands(node, transport, election)

    election.register()
    replication.register()
    replication.restore()
    await transport.start()
    await election.start()
    log.info("started; type a message and press Enter, or /help for commands")

    loop = asyncio.get_running_loop()
    while not commands.quit_requested:
        line = await loop.run_in_executor(None, sys.stdin.readline)
        if not line:            # EOF (Ctrl-D)
            break
        text = line.strip()
        if not text:
            erase_typed_line()  # an empty Enter leaves no blank line
            continue
        if Commands.is_command(text):
            commands.run(text)  # the typed command stays visible above its output
        else:
            erase_typed_line()  # it is printed again once the leader has numbered it
            await replication.submit(text)
    await election.stop()
    await transport.stop()


def main() -> None:
    p = argparse.ArgumentParser(description="Peer-to-peer group chat node.")
    p.add_argument("--config", default="cluster.toml",
                   help="cluster configuration file (default: cluster.toml)")
    p.add_argument("--id", type=int, required=True, help="this node's ID in the config")
    p.add_argument("--quiet", action="store_true",
                   help="only show chat messages, key events, warnings and errors "
                        "in the terminal (the log file still gets everything)")
    p.add_argument("--history-dir", default="history",
                   help="directory for the chat history files, one per node (default: history)")
    p.add_argument("--fresh", action="store_true",
                   help="delete this node's saved history and start with an empty one")
    args = p.parse_args()

    node = load_node(args.config, args.id)
    setup_logging(node.node_id, quiet=args.quiet)
    history = HistoryStore.for_node(args.history_dir, node.node_id, fresh=args.fresh)
    try:
        asyncio.run(run(node, history))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
