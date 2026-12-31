# encoding: utf-8
"""Add the addresses that hold coins but have no row in `balances`.

The filler only learns of an address from a transaction it processes, so an address whose coins
have not moved since before the database's first block never gets a balance, and the sum of
`balances` stays below the circulating supply. The node knows every unspent output. No RPC call
lists them, but the node sends the whole list to a peer that syncs from it, so the filler asks
for it once over the P2P port, takes the addresses and reads the balance of each missing one
over RPC like any other balance. From then on the transactions keep them current.

The list is the UTXO set of the node's pruning point, hours behind the tip. The balances do
not depend on that: the list is only used to find addresses, the balances come from the node
as of now. An address that has spent everything since the pruning point gets a row with
balance 0.

An address that first received coins after the pruning point is not in the list. It is in
the database, but only if the database holds the blocks since the pruning point. So the list
is taken once the database holds the pruning point block and the block processing is at the
tip, and the addresses paid in the stored transactions since the pruning point are added to
it. A database that starts at the node's tip gets there when the pruning point has moved
past its first block, some hours after the first start (8 to 12 on mainnet)."""
import asyncio
import logging
import os
import time

from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError

from dbsession import session_maker
from helper import KeyValueStore
from htnd.address import prefix_of_network, script_to_address
from htnd.HtndP2PClient import HtndP2PClient, HtndP2PError
from htnd.HtndThread import HtndCommunicationError
from models.Balance import Balance
from models.Block import Block

_logger = logging.getLogger(__name__)

# Set to the pruning point hash of the list once every address of it has a balance row. A
# database that does not hold that block was seeded before it reached back to the list, by a
# version that did not wait for that, and is seeded again.
SEEDED_KEY = "balances_seeded_from_utxo_set"

# Block times are not strictly in the order of the blocks: transactions up to this many
# milliseconds before the pruning point block count as paid since then.
PAID_SINCE_MARGIN_MS = 600_000

# Seconds before the list is asked for again after the node did not send it, and before the
# seeding starts again after a database error.
FETCH_RETRY_SECONDS = float(os.getenv("BALANCE_SEED_RETRY_SECONDS", "600"))


def _is_true(value):
    return value.lower() in ['true', '1', 't', 'y', 'yes']


def p2p_address_of(rpc_host, rpc_port):
    """Where the node's P2P port is: HTND_P2P_ADDRESS, or the host of the RPC address with the
    port after the RPC port (42421 for 42420, 42423 for the testnet's 42422)."""
    configured = os.getenv("HTND_P2P_ADDRESS", "").strip()
    if configured:
        host, _, port = configured.rpartition(":")
        return host, int(port)
    return rpc_host, int(rpc_port) + 1


class BalanceSeeder(object):
    def __init__(self, client, balance_processor):
        self.client = client
        self.balance = balance_processor
        self.poll_seconds = float(os.getenv("BALANCE_SEED_POLL_SECONDS", "30"))

    async def run(self):
        """Seed once per database. Never raises: the filler runs as before whatever happens
        here. After a database error it starts again; anything else is left to the next start."""
        try:
            if not _is_true(os.getenv("SEED_BALANCES_FROM_UTXO_SET", "True")):
                return
            while True:
                try:
                    seeded = await asyncio.to_thread(KeyValueStore.get, SEEDED_KEY)
                    if seeded and await asyncio.to_thread(self._stored, [seeded]):
                        return
                    if seeded:
                        _logger.info("Balance seeding: this database does not hold pruning point %s, whose "
                                     "UTXO set it was seeded from, so addresses first paid between the two "
                                     "can be missing. Seeding again.", seeded)
                    await self._seed()
                    return
                except SQLAlchemyError as e:
                    # The wait can take hours, long enough to meet a restart of the database.
                    _logger.warning("Balance seeding: database error (%s); starting again in %.0fs.",
                                    e, FETCH_RETRY_SECONDS)
                    await asyncio.sleep(FETCH_RETRY_SECONDS)
        except asyncio.CancelledError:
            raise
        except Exception:
            _logger.exception("Balance seeding failed; the next start tries again.")

    async def _seed(self):
        node = self.client.htnds[0]
        host, port = p2p_address_of(node.htnd_host, node.htnd_port)

        failures = 0
        while True:
            await self._wait_until_covered()
            try:
                pruning_point, addresses = await self._fetch_addresses(host, port)
            except (HtndP2PError, HtndCommunicationError) as e:
                # Also right after the pruning point has moved: the node does not send its
                # UTXO set while it is still updating it.
                failures += 1
                log = _logger.warning if failures == 1 else _logger.info
                log("Balance seeding: could not fetch the UTXO set from the node's P2P port %s:%s (%s). "
                    "Balances of addresses without a transaction in this database stay missing; asking "
                    "again in %.0fs. Set HTND_P2P_ADDRESS if the port is elsewhere, or "
                    "SEED_BALANCES_FROM_UTXO_SET=false to turn this off.", host, port, e, FETCH_RETRY_SECONDS)
                await asyncio.sleep(FETCH_RETRY_SECONDS)
                continue
            # The fetch asks for the pruning point itself; it can be a later one than the one
            # the wait has checked.
            if await asyncio.to_thread(self._stored, [pruning_point]):
                break

        # An address first paid after the pruning point is not in the list. Its transaction is
        # in the database, but its balance row is not when the filler was stopped before the
        # balance was read (that queue is in memory), or ran without BALANCE_ENABLED then.
        paid_since = await asyncio.to_thread(self._paid_since, pruning_point)
        _logger.info("Balance seeding: %s addresses were paid in the transactions stored since the "
                     "pruning point.", len(paid_since))
        addresses |= paid_since

        missing = await asyncio.to_thread(self._without_balance_row, addresses)
        _logger.info("Balance seeding: %s of the %s addresses have no balance row.", len(missing), len(addresses))

        if missing:
            if self.balance.has_worker():
                self.balance.enqueue_balance_updates(sorted(missing))
                missing = await self._wait_for_rows(missing)
            else:
                await self.balance.update_balance_from_rpc(sorted(missing))
                missing = self._without_balance_row(missing)
        if missing:
            _logger.warning("Balance seeding: %s addresses still have no balance row (for example %s); "
                            "the next start tries again.", len(missing), sorted(missing)[0])
            return

        KeyValueStore.set(SEEDED_KEY, pruning_point)
        _logger.info("Balance seeding: done, every address of the UTXO set has a balance row.")

    @staticmethod
    def _stored(block_hashes):
        """Whether the database holds every one of these blocks."""
        with session_maker() as session:
            found = session.execute(select(Block.hash).where(Block.hash.in_(block_hashes))).scalars().all()
        return len(found) == len(set(block_hashes))

    @staticmethod
    def _paid_since(block_hash):
        """The addresses paid by the stored transactions since this block."""
        with session_maker() as session:
            since = session.execute(text("SELECT min(block_time) FROM transactions "
                                         "WHERE block_hash @> ARRAY[:hash]::varchar[]"),
                                    {"hash": block_hash}).scalar()
            if since is None:
                return set()
            return set(session.execute(
                text("SELECT DISTINCT o.script_public_key_address "
                     "FROM transactions t JOIN transactions_outputs o ON o.transaction_id = t.transaction_id "
                     "WHERE t.block_time >= :since AND o.script_public_key_address IS NOT NULL"),
                {"since": since - PAID_SINCE_MARGIN_MS}).scalars())

    async def _wait_until_covered(self):
        """Wait until the database holds the node's pruning point block and the block
        processing is at the tip. The list is the UTXO set of that block, so only then has the
        filler seen every address that was paid after it. At the tip, because a pruned node
        deletes the blocks below a new pruning point: a filler that is still catching up
        below it gets them without their transactions."""
        tip = None
        told = False
        while True:
            try:
                daginfo = await self.client.request("getBlockDagInfoRequest", {})
            except HtndCommunicationError:
                daginfo = None
            info = (daginfo or {}).get("getBlockDagInfoResponse", {})
            pruning_point = info.get("pruningPointHash")
            # The tip of the previous round: stored by now unless the filler is catching up.
            if pruning_point and tip:
                if await asyncio.to_thread(self._stored, [pruning_point, tip]):
                    return
                if not told:
                    _logger.info("Balance seeding: waiting until the database holds the blocks from the node's "
                                 "pruning point %s to the tip. On a database that started at the tip that "
                                 "takes some hours.", pruning_point)
                    told = True
            tip = (info.get("virtualParentHashes") or [None])[0]
            await asyncio.sleep(self.poll_seconds)

    async def _fetch_addresses(self, host, port):
        """(pruning point hash, addresses that hold an unspent output at it)."""
        p2p = HtndP2PClient(host, port)
        # The pruning point can move between the question and the request; ask once more then.
        for attempt in (1, 2):
            daginfo = await self.client.request("getBlockDagInfoRequest", {})
            if not daginfo or "getBlockDagInfoResponse" not in daginfo:
                raise HtndP2PError("the node did not answer getBlockDagInfoRequest")
            pruning_point = daginfo["getBlockDagInfoResponse"]["pruningPointHash"]

            _logger.info("Balance seeding: fetching the UTXO set of pruning point %s from %s:%s.",
                         pruning_point, host, port)
            started = time.monotonic()
            scripts = set()
            outputs = 0
            amount = 0
            try:
                async for chunk in p2p.pruning_point_utxos(pruning_point):
                    for pair in chunk:
                        entry = pair.utxoEntry
                        scripts.add((entry.scriptPublicKey.script, entry.scriptPublicKey.version))
                        amount += entry.amount
                    outputs += len(chunk)
                    # Let the block processing run between two chunks.
                    await asyncio.sleep(0)
            except HtndP2PError:
                if attempt == 2:
                    raise
                _logger.info("Balance seeding: the fetch stopped after %s outputs; trying once more.", outputs)
                continue
            break

        prefix = prefix_of_network(p2p.network)
        if prefix is None:
            raise HtndP2PError(f"unknown network {p2p.network!r}: cannot derive addresses")

        addresses = set()
        without_address = 0
        for script, version in scripts:
            address = script_to_address(script, version, prefix)
            if address is None:
                without_address += 1
            else:
                addresses.add(address)
        _logger.info("Balance seeding: %s unspent outputs holding %s sompi on %s addresses in %.0fs "
                     "(%s scripts without an address skipped).",
                     outputs, amount, len(addresses), time.monotonic() - started, without_address)
        return pruning_point, addresses

    @staticmethod
    def _without_balance_row(addresses):
        with session_maker() as session:
            known = set(session.execute(select(Balance.script_public_key_address)).scalars())
        return addresses - known

    async def _wait_for_rows(self, missing):
        """Wait until the balance worker has written a row for every address, or has given up
        on the rest. Returns the addresses that still have no row."""
        idle_polls = 0
        while missing:
            await asyncio.sleep(self.poll_seconds)
            still_missing = await asyncio.to_thread(self._without_balance_row, missing)
            # The worker is through when it holds none of them any more, neither queued nor
            # waiting for a retry. Two idle polls in a row, so that a batch in flight is not missed.
            queued = self.balance.count_queued(still_missing)
            if len(still_missing) < len(missing) or queued:
                idle_polls = 0
            else:
                idle_polls += 1
            missing = still_missing
            if missing:
                _logger.info("Balance seeding: %s addresses to go.", len(missing))
            if idle_polls >= 2:
                break
        return missing
