"""Chat commands: lines starting with '/' run locally and are never sent as chat.

    /nodes   show the leader and which nodes are connected
    /help    list the commands
    /quit    exit this node

/nodes answers from this node's own point of view:

* connected / disconnected: whether this node has an open connection to each
  node in cluster.toml. A crashed node shows as disconnected right away.
* not responding (leader only): connected nodes that stopped replying to
  heartbeats (see liveness.py), such as a frozen node whose connection is still
  open. Disconnected nodes are not repeated here.
"""
import logging
from collections.abc import Callable
from dataclasses import dataclass

from .election import Election
from .node import Node
from .terminal import print_info
from .transport import Transport

log = logging.getLogger(__name__)

PREFIX = "/"


@dataclass(frozen=True)
class Command:
    name: str                  # including the prefix, e.g. "/nodes"
    description: str           # one line, shown by /help
    run: Callable[[], None]


class Commands:
    def __init__(self, node: Node, transport: Transport, election: Election):
        self.node = node
        self.transport = transport
        self.election = election
        self.quit_requested = False   # set by /quit; the input loop checks it

        commands = [
            Command("/nodes", "show the leader and which nodes are connected", self._nodes),
            Command("/help", "list the commands", self._help),
            Command("/quit", "exit this node", self._quit),
        ]
        self._commands = {c.name: c for c in commands}

    @staticmethod
    def is_command(text: str) -> bool:
        return text.startswith(PREFIX)

    def run(self, text: str) -> None:
        """Run the command in text. Anything after the command name is ignored."""
        name = text.split()[0].lower()
        command = self._commands.get(name)
        if command is None:
            print_info(f"unknown command {name}, type /help for the list")
            return
        log.debug("running %s", name)
        command.run()

    # --- the commands --- #
    def _nodes(self) -> None:
        print_info(f"leader: {self._describe_leader()}")

        connected = self.transport.connected_peers()
        print_info(f"connected: {_id_list(connected) or 'none'}")

        disconnected = set(self.node.peers) - connected
        if disconnected:
            print_info(f"disconnected: {_id_list(disconnected)}")

        # Only the leader collects heartbeat replies, so only it can tell.
        if self.node.is_leader:
            silent = self.election.liveness.failed & connected
            if silent:
                print_info(f"not responding: {_id_list(silent)}")

    def _help(self) -> None:
        width = max(len(name) for name in self._commands)
        print_info("commands:")
        for command in self._commands.values():
            print_info(f"  {command.name:<{width}}  {command.description}")

    def _quit(self) -> None:
        log.info("quitting")
        self.quit_requested = True

    # --- helpers --- #
    def _describe_leader(self) -> str:
        leader = self.node.leader_id
        if leader is None:
            return "unknown (an election may be running)"
        you = "you, " if leader == self.node.node_id else ""
        return f"node {leader} ({you}term {self.node.term})"


def _id_list(ids: set[int]) -> str:
    """'1, 2, 3' in ascending order."""
    return ", ".join(str(i) for i in sorted(ids))
