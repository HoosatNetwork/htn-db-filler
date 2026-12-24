# encoding: utf-8
"""A minimal client of the node's P2P port, for the one request the RPC port has no call for:
the list of all unspent outputs (the pruning point UTXO set that a node sends to a syncing peer).

The client connects like a peer, does the handshake, asks for the set and leaves. It relays
nothing and answers nothing but pings and the handshake."""
import asyncio
import logging
import os
import time

import grpc

from . import messages_pb2_grpc
from .messages_pb2 import KaspadMessage

MAX_MESSAGE_LENGTH = 1024 * 1024 * 1024  # 1GB

_logger = logging.getLogger(__name__)


class HtndP2PError(Exception):
    pass


class _Stream(object):
    """The message stream of one connection. A read that times out is kept and awaited again
    by the next call: cancelling a read of a grpc.aio stream cancels the whole call."""

    def __init__(self, call):
        self._call = call
        self._pending = None

    async def read(self, timeout):
        """Next message, or asyncio.TimeoutError when none arrives within timeout seconds."""
        if self._pending is None:
            self._pending = asyncio.ensure_future(self._call.read())
        done, _ = await asyncio.wait({self._pending}, timeout=timeout)
        if not done:
            raise asyncio.TimeoutError()
        pending, self._pending = self._pending, None
        message = pending.result()
        if message is grpc.aio.EOF:
            raise HtndP2PError("the node closed the connection")
        return message

    async def write(self, message):
        await self._call.write(message)

    def close(self):
        if self._pending is not None:
            self._pending.cancel()
        self._call.cancel()


class HtndP2PClient(object):
    def __init__(self, host, port, message_timeout=60, stall_seconds=1.0):
        self.host = host
        self.port = int(port)
        # Seconds to wait for the node's next message before giving up.
        self.message_timeout = message_timeout
        # The node sends the set in batches of chunks and waits for a "next" request after each
        # batch. The batch size is a constant of the node's version, so it is not counted here:
        # the next batch is requested when the chunks stop coming for this many seconds.
        self.stall_seconds = stall_seconds
        self.network = None

    async def pruning_point_utxos(self, pruning_point_hash):
        """Yield the UTXO set of the node's pruning point, one chunk (a list of
        OutpointAndUtxoEntryPair) at a time. Sets self.network to the node's network name
        before the first chunk. Raises HtndP2PError when the node does not send the set."""
        channel = grpc.aio.insecure_channel(
            f"{self.host}:{self.port}",
            options=[
                ('grpc.max_send_message_length', MAX_MESSAGE_LENGTH),
                ('grpc.max_receive_message_length', MAX_MESSAGE_LENGTH),
            ])
        try:
            stream = _Stream(messages_pb2_grpc.P2PStub(channel).MessageStream())
            try:
                await self._handshake(stream)

                request = KaspadMessage()
                request.requestPruningPointUTXOSet.pruningPointHash.bytes = bytes.fromhex(pruning_point_hash)
                await stream.write(request)

                chunks_since_request = 0
                last_chunk = time.monotonic()
                while True:
                    # Other messages (block announcements) keep arriving while the node waits,
                    # so the stall is measured from the last chunk, not from the last message.
                    stalled_for = time.monotonic() - last_chunk
                    if stalled_for >= self.message_timeout:
                        raise HtndP2PError(f"no UTXO set chunk from the node for {self.message_timeout}s")
                    if stalled_for >= self.stall_seconds and chunks_since_request > 0:
                        next_request = KaspadMessage()
                        next_request.requestNextPruningPointUtxoSetChunk.SetInParent()
                        await stream.write(next_request)
                        chunks_since_request = 0
                    try:
                        message = await stream.read(self.stall_seconds)
                    except asyncio.TimeoutError:
                        continue

                    payload = message.WhichOneof("payload")
                    _logger.debug("P2P message: %s", payload)
                    if payload == "pruningPointUtxoSetChunk":
                        chunks_since_request += 1
                        last_chunk = time.monotonic()
                        yield message.pruningPointUtxoSetChunk.outpointAndUtxoEntryPairs
                    elif payload == "donePruningPointUtxoSetChunks":
                        return
                    elif payload == "unexpectedPruningPoint":
                        raise HtndP2PError("the node does not serve the UTXO set of this pruning point "
                                           "(the pruning point has moved, or the node's set is not verified)")
                    elif payload == "reject":
                        raise HtndP2PError(f"the node rejected the connection: {message.reject.reason}")
                    else:
                        await self._answer_ping(stream, message)
            finally:
                stream.close()
        except grpc.aio.AioRpcError as e:
            raise HtndP2PError(f"{e.code().name}: {e.details()}")
        finally:
            await channel.close()

    async def _answer_ping(self, stream, message):
        if message.WhichOneof("payload") == "ping":
            pong = KaspadMessage()
            pong.pong.nonce = message.ping.nonce
            await stream.write(pong)

    async def _wait_for(self, stream, payload):
        """Next message of the given kind. Pings are answered, anything else is skipped."""
        deadline = time.monotonic() + self.message_timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise HtndP2PError(f"no {payload} message from the node within {self.message_timeout}s")
            try:
                message = await stream.read(remaining)
            except asyncio.TimeoutError:
                continue
            got = message.WhichOneof("payload")
            _logger.debug("P2P message during handshake: %s", got)
            if got == payload:
                return message
            if got == "reject":
                raise HtndP2PError(f"the node rejected the connection: {message.reject.reason}")
            await self._answer_ping(stream, message)

    async def _handshake(self, stream):
        """The handshake of a connecting peer, in the order the node's own minimal client
        (netadapter/standalone) does it. The node's flows are registered once it is through,
        so the request that follows is not sent too early."""
        ready = KaspadMessage()
        ready.ready.SetInParent()
        await stream.write(ready)

        theirs = (await self._wait_for(stream, "version")).version
        self.network = theirs.network

        ours = KaspadMessage()
        ours.version.protocolVersion = theirs.protocolVersion
        ours.version.network = theirs.network
        ours.version.services = theirs.services
        ours.version.timestamp = int(time.time() * 1000)
        ours.version.id = os.urandom(16)
        ours.version.userAgent = "/htn-db-filler/"
        ours.version.disableRelayTx = True
        await stream.write(ours)

        await self._wait_for(stream, "verack")
        verack = KaspadMessage()
        verack.verack.SetInParent()
        await stream.write(verack)

        await self._wait_for(stream, "requestAddresses")
        addresses = KaspadMessage()
        addresses.addresses.SetInParent()
        await stream.write(addresses)

        request_addresses = KaspadMessage()
        request_addresses.requestAddresses.includeAllSubnetworks = True
        await stream.write(request_addresses)
        await self._wait_for(stream, "addresses")
