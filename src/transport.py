"""TCP connections between nodes.

Each node listens for inbound connections (read-only) and keeps one outbound
connection to every peer (write-only), reconnecting with backoff when it drops.

Terminal output is kept to one line per event: a lost connection is reported
once, and failed sends to a peer that is already known to be unreachable are
logged only at DEBUG level, so heartbeats don't flood the terminal.
"""
import asyncio
import logging

from .log_setup import notice
from .messages import decode, encode
from .node import Address, Node

log = logging.getLogger(__name__)

# Retry delays for a lost outbound connection. They are short because the
# nodes share a LAN: a restarted node must hear the current leader's heartbeat
# before its leader timeout (3s), or it starts an unnecessary election.
RECONNECT_DELAY_MIN = 0.5
RECONNECT_DELAY_MAX = 1.0


class Transport:
    def __init__(self, node: Node):
        self.node = node
        self._writers: dict[int, asyncio.StreamWriter] = {}
        self._tasks: list[asyncio.Task[None]] = []
        self._server: asyncio.Server | None = None
        self._ever_connected: set[int] = set()   # peers we have reached at least once
        self._reported_down: set[int] = set()    # unreachable peers we already warned about

    async def start(self) -> None:
        a = self.node.address
        self._server = await asyncio.start_server(self._on_inbound, a.host, a.port)
        log.info("listening on %s:%s", a.host, a.port)
        for pid, addr in self.node.peers.items():
            self._tasks.append(asyncio.create_task(self._dial_loop(pid, addr)))
        self.node.attach_sender(self.send)   # modules use node.send, never import transport

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        if self._server:
            self._server.close()
        for w in self._writers.values():
            w.close()

    # --- inbound: read-only --- #
    async def _on_inbound(self, reader: asyncio.StreamReader,
                          writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        log.debug("inbound connection from %s", peer)
        try:
            while line := await reader.readline():
                try:
                    msg = decode(line)
                except (ValueError, TypeError) as e:   # JSONDecodeError is a ValueError
                    log.warning("bad message from %s: %s", peer, e)
                    continue
                await self.node.dispatch(msg)
        except ConnectionError:
            pass
        finally:
            writer.close()
            log.debug("inbound connection from %s closed", peer)

    # --- outbound: write-only, with reconnect --- #
    async def _dial_loop(self, pid: int, addr: Address) -> None:
        delay = RECONNECT_DELAY_MIN
        while True:
            try:
                reader, writer = await asyncio.open_connection(addr.host, addr.port)
            except OSError:
                await asyncio.sleep(delay)
                delay = min(delay * 2, RECONNECT_DELAY_MAX)
                continue
            delay = RECONNECT_DELAY_MIN
            self._writers[pid] = writer
            self._on_connected(pid)
            try:
                await reader.read()   # peer never writes back, so this returns only on close
            except ConnectionError:
                pass
            finally:
                self._writers.pop(pid, None)
                writer.close()
                self._reported_down.add(pid)
                log.warning("lost connection to peer %s, retrying...", pid)

    def _on_connected(self, pid: int) -> None:
        if pid in self._ever_connected:
            notice(log, "node %s reconnected", pid)
        else:
            log.info("connected to peer %s", pid)
            self._ever_connected.add(pid)
        self._reported_down.discard(pid)

    def connected_peers(self) -> set[int]:
        """Peers this node currently has an open connection to."""
        return set(self._writers)

    # --- sending --- #
    async def send(self, peer_id: int, msg: object) -> bool:
        """Send msg to one peer. Returns False if it could not be sent."""
        writer = self._writers.get(peer_id)
        if writer is None:
            self._report_unreachable(peer_id, msg)
            return False
        try:
            writer.write(encode(msg))
            await writer.drain()
            return True
        except ConnectionError:
            log.warning("send to peer %s failed", peer_id)
            return False

    def _report_unreachable(self, peer_id: int, msg: object) -> None:
        """Warn the first time a send fails, then log quietly until it reconnects."""
        if peer_id in self._reported_down:
            log.debug("no connection to peer %s, dropping %s", peer_id, type(msg).__name__)
            return
        self._reported_down.add(peer_id)
        log.warning("no connection to peer %s, dropping messages until it connects", peer_id)

    async def broadcast(self, msg: object) -> None:
        await asyncio.gather(*(self.send(pid, msg) for pid in self.node.peers))
