# encoding: utf-8
"""Add the addresses that hold coins but have no row in `balances`.

The filler only learns of an address from a transaction it processes, so an address whose coins
have not moved since before the database's first block never gets a balance, and the sum of
`balances` stays below the circulating supply. The node knows every unspent output. No RPC call
lists them, but the node sends the whole list to a peer that syncs from it, so the filler asks
for it once over the P2P port, takes the addresses and reads the balance of each missing one
over RPC like any other balance. From then on the transactions keep them current.

The list is the UTXO set of the node's pruning point, hours behind the tip. That does not
matter here: it is only used to find addresses, the balances come from the node as of now. An
address that has spent everything since the pruning point gets a row with balance 0; an address
that first received coins after the pruning point is found by the filler itself."""
import asyncio
import logging
import os
import time

from sqlalchemy import select

from dbsession import session_maker
from helper import KeyValueStore
from htnd.address import prefix_of_network, script_to_address
from htnd.HtndP2PClient import HtndP2PClient, HtndP2PError
from models.Balance import Balance

_logger = logging.getLogger(__name__)

# Set to the pruning point hash of the list once every address of it has a balance row.
SEEDED_KEY = "balances_seeded_from_utxo_set"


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
        """Seed once per database. Never raises: when the list cannot be fetched the filler
        runs as before and the next start tries again."""
        try:
            if not _is_true(os.getenv("SEED_BALANCES_FROM_UTXO_SET", "True")):
                return
            if KeyValueStore.get(SEEDED_KEY):
                return
            await self._seed()
        except asyncio.CancelledError:
            raise
        except HtndP2PError as e:
            _logger.warning("Balance seeding: could not fetch the UTXO set from the node's P2P port (%s). "
                            "Balances of addresses without a transaction in this database stay missing; "
                            "the next start tries again. Set HTND_P2P_ADDRESS if the port is elsewhere, or "
                            "SEED_BALANCES_FROM_UTXO_SET=false to turn this off.", e)
        except Exception:
            _logger.exception("Balance seeding failed; the next start tries again.")

    async def _seed(self):
        node = self.client.htnds[0]
        host, port = p2p_address_of(node.htnd_host, node.htnd_port)

        pruning_point, addresses = await self._fetch_addresses(host, port)

        missing = self._without_balance_row(addresses)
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
