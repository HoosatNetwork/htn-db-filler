import asyncio
import logging
import os
import threading
import sys
import time
import cProfile

from BlocksProcessor import BlocksProcessor
from TxAddrMappingUpdater import TxAddrMappingUpdater
from VirtualChainProcessor import VirtualChainProcessor
from BalanceProcessor import BalanceProcessor
import AddressTagsUpdater as address_tags
import BalancesYesterdayUpdater as balances_yesterday
from models.AddressTag import AddressTag  # so that create_all() below makes its table
from models.BalanceYesterday import BalanceYesterday, BalanceChange  # so that create_all() below makes their tables
from dbsession import create_all
from helper import KeyValueStore
from htnd.HtndMultiClient import HtndMultiClient
from BalanceSeeder import BalanceSeeder

# DEBUG and INFO go to stdout, WARNING and above to stderr, so that a supervisor which
# records the two streams with different priorities (journald, Docker) does not file every
# progress line as an error.
_stdout_handler = logging.StreamHandler(sys.stdout)
_stdout_handler.addFilter(lambda record: record.levelno < logging.WARNING)
_stderr_handler = logging.StreamHandler(sys.stderr)
_stderr_handler.setLevel(logging.WARNING)

logging.basicConfig(format="%(asctime)s::%(levelname)s::%(name)s::%(message)s",
                    level=logging.DEBUG if os.getenv("DEBUG", False) else logging.INFO,
                    handlers=[
                        _stdout_handler,
                        _stderr_handler
                    ]
                    )

# disable sqlalchemy notifications
logging.getLogger('sqlalchemy').setLevel(logging.ERROR)

# get file logger
_logger = logging.getLogger(__name__)

# create tables in database
_logger.info('Creating DBs if not exist.')
create_all(drop=False)

htnd_hosts = []

for i in range(100):
    try:
        htnd_hosts.append(os.environ[f"HTND_HOSTS_{i + 1}"].strip())
    except KeyError:
        break

if not htnd_hosts:
    raise Exception('Please set at least HTND_HOSTS_1 environment variable.')


# create Htnd client
client = HtndMultiClient(htnd_hosts)

# A saved start point more than this many blue-score behind the newest block we already hold is stale.
RESUME_MARGIN_BLUE_SCORE = int(os.getenv("RESUME_MARGIN_BLUE_SCORE", "1000"))

# Seconds between two pings while waiting at start for a node that answers and is synced.
START_WAIT_SECONDS = int(os.getenv("START_WAIT_SECONDS", "10"))


async def resume_hash_if_bookmark_is_stale(bookmark_hash):
    """Return a block hash to resume from when the saved bookmark is far behind blocks already in the
    database (e.g. a re-walk was interrupted), otherwise None. Never moves forward past data we do not hold."""
    from dbsession import session_maker
    from models.Block import Block

    with session_maker() as session:
        top = session.query(Block.blue_score).order_by(Block.blue_score.desc()).first()
        mark = session.query(Block.blue_score).filter(Block.hash == bookmark_hash).first()
        if top is None or mark is None or mark[0] + RESUME_MARGIN_BLUE_SCORE >= top[0]:
            return None
        cand = session.query(Block.hash, Block.blue_score) \
            .filter(Block.blue_score <= top[0] - RESUME_MARGIN_BLUE_SCORE) \
            .order_by(Block.blue_score.desc()).first()
    if cand is None:
        return None
    resp = await client.request("getBlockRequest",
                                params={"hash": cand[0], "includeTransactions": False},
                                timeout=60)
    if resp is None:
        # client.request() also returns None on a gRPC timeout, not only when the node has
        # genuinely never seen the hash -- don't report a timeout as "unknown to the node".
        _logger.warning("Resume candidate %s: no response from node (timed out?); keeping saved bookmark.", cand[0])
        return None
    if "getBlockResponse" not in resp or not resp["getBlockResponse"].get("block"):
        _logger.warning("Resume candidate %s is unknown to the node; keeping saved bookmark.", cand[0])
        return None
    _logger.warning("Saved bookmark %s (blue score %s) is far behind newest stored block (blue score %s); "
                    "resuming from %s (blue score %s) instead.",
                    bookmark_hash, mark[0], top[0], cand[0], cand[1])
    return cand[0]


def _is_true(name, default):
    return os.getenv(name, default).lower() in ['true', '1', 't', 'y', 'yes']


def seeds_balances():
    """Whether this filler seeds the balances from the node's UTXO set (see BalanceSeeder)."""
    return _is_true('BALANCE_ENABLED', 'False') and _is_true('SEED_BALANCES_FROM_UTXO_SET', 'True') \
        and not _is_true('UPDATE_BALANCE_ONLY', 'False')


def database_has_no_blocks():
    from dbsession import session_maker
    from models.Block import Block

    with session_maker() as session:
        return session.query(Block.hash).first() is None


async def main():
    # initialize htnds
    await client.initialize_all()

    # Wait until the first node reports that it is synced, and ask it again each round:
    # is_synced only changes when the node is pinged. Also wait while no node has answered
    # at all, for example because the node is still opening its database after a reboot.
    while client.htnds[0].is_synced == False or all(k.is_synced is None for k in client.htnds):
        if client.htnds[0].is_synced == False:
            _logger.info('Node %s:%s is not synced yet. Asking again in %ss.',
                         client.htnds[0].htnd_host, client.htnds[0].htnd_port, START_WAIT_SECONDS)
        else:
            _logger.info('No node has answered yet. Asking again in %ss.', START_WAIT_SECONDS)
        await asyncio.sleep(START_WAIT_SECONDS)
        await client.initialize_all()

    # find last acceptedTx's block hash, when restarting this tool
    start_hash = KeyValueStore.get("vspc_last_start_hash")
    start_block = None

    # if there is nothing in the db, just get the first block after genesis.
    daginfo = await client.request("getBlockDagInfoRequest", {})
    if daginfo is None:
        _logger.debug("Failed first BlockDagInfoRequest")
    if not start_hash:
        virtualParentHash = daginfo["getBlockDagInfoResponse"]["virtualParentHashes"][0]
        start_hash = virtualParentHash
        # An empty database whose balances will be seeded starts at the node's pruning point
        # instead: the seeding list is the UTXO set of that block, and only a database that
        # holds the blocks since then knows every address paid after it (see BalanceSeeder).
        # Saved at once, so that a restart before the first acceptance round does not start
        # again at the tip and leave a hole.
        pruning_point = daginfo["getBlockDagInfoResponse"].get("pruningPointHash")
        if pruning_point and seeds_balances() and os.getenv('START_HASH') is None \
                and not _is_true('FIND_START_BLOCK', 'False') and database_has_no_blocks():
            _logger.info("New database: starting at the node's pruning point %s instead of its tip, "
                         "so that the balance seeding is complete.", pruning_point)
            start_hash = pruning_point
            KeyValueStore.set("vspc_last_start_hash", start_hash)

    # if there is argument start_hash start with that instead of last acceptedTx or latest block.
    env_start_hash = os.getenv('START_HASH', None) # Default to None if not set
    if env_start_hash != None:
        start_hash = env_start_hash

    find_start_block_str = os.getenv('FIND_START_BLOCK', 'False')  # Default to 'False' if not set
    find_start_block = find_start_block_str.lower() in ['true', '1', 't', 'y', 'yes']

    # The blocks-walk may resume from a point ahead of the saved bookmark (see below), but the VCP
    # must stay anchored to the bookmark itself -- otherwise the acceptance-walk skips the window
    # between the old bookmark and the newer resume point, and transactions in that window never
    # get marked Accepted. blocks_resume_hash tracks where BlocksProcessor.loop() should start;
    # start_hash stays the VCP's anchor.
    blocks_resume_hash = start_hash
    if env_start_hash is None and not find_start_block and start_hash:
        fresher = await resume_hash_if_bookmark_is_stale(start_hash)
        if fresher:
            blocks_resume_hash = fresher

    _logger.info(f"Find start block: {find_start_block}")
    _logger.info(f"Start hash: {start_hash}")
    if blocks_resume_hash:
        resp = await client.request("getBlockRequest",
                                             params={
                                                 "hash": blocks_resume_hash,
                                                 "includeTransactions": True,
                                             },
                                             timeout=60)
        if resp is not None and "getBlockResponse" in resp:
            start_block = resp["getBlockResponse"].get("block", [])

    if find_start_block:
        _logger.info("Finding start block from database (highest processed block)...")

        from dbsession import session_maker
        from models.Block import Block

        with session_maker() as session:
            # Get the block with the highest blue score / timestamp / height
            highest_block = session.query(Block).order_by(
                Block.blue_score.desc(),
                Block.timestamp.desc()
            ).first()

            if highest_block:
                # Explicit override: both the VCP anchor and the blocks-walk start from the
                # same requested point here, there is no bookmark to preserve.
                start_hash = highest_block.hash
                blocks_resume_hash = highest_block.hash
                _logger.info(f"✅ Found highest block in DB: {start_hash} (blueScore={highest_block.blue_score})")
            else:
                _logger.warning("No blocks found in database. Falling back to genesis/nearest virtual parent.")
                # fallback to original logic
                daginfo = await client.request("getBlockDagInfoRequest", {})
                if daginfo and "getBlockDagInfoResponse" in daginfo:
                    virtualParentHash = daginfo["getBlockDagInfoResponse"]["virtualParentHashes"][0]
                    start_hash = virtualParentHash
                    blocks_resume_hash = virtualParentHash

    batch_processing_str = os.getenv('BATCH_PROCESSING', 'False')  # Default to 'False' if not set
    batch_processing = batch_processing_str.lower() in ['true', '1', 't', 'y', 'yes']

    env_enable_balance_str = os.getenv('BALANCE_ENABLED', 'False')
    env_enable_balance = env_enable_balance_str.lower() in ['true', '1', 't', 'y', 'yes']
    env_update_balance_on_boot_str = os.getenv('UPDATE_BALANCE_ON_BOOT', 'False')
    env_update_balance_on_boot = env_update_balance_on_boot_str.lower() in ['true', '1', 't', 'y', 'yes']
    bap = BalanceProcessor(client)
    if env_update_balance_on_boot:
        await bap.update_all_balances()

    env_update_balance_only_str = os.getenv('UPDATE_BALANCE_ONLY', 'False')
    env_update_balance_only = env_update_balance_only_str.lower() in ['true', '1', 't', 'y', 'yes']
    if env_update_balance_only:
        refresh_every_seconds = int(os.getenv('BALANCE_ONLY_REFRESH_SECONDS', '1800'))
        _logger.info(
            'UPDATE_BALANCE_ONLY enabled: running periodic full balance refresh every %ss.',
            refresh_every_seconds,
        )
        while True:
            started = time.time()
            await bap.update_all_balances()
            duration = time.time() - started
            _logger.info(
                'UPDATE_BALANCE_ONLY: refresh cycle queued in %.2fs; sleeping %ss.',
                duration,
                refresh_every_seconds,
            )
            await asyncio.sleep(refresh_every_seconds)

    # Once per database, add the addresses whose coins have not moved since before its first
    # block. Runs beside the block processing and never stops it; see BalanceSeeder.
    balance_seeding = None
    if env_enable_balance:
        balance_seeding = asyncio.create_task(BalanceSeeder(client, bap).run())

    # create instances of blocksprocessor and virtualchainprocessor.
    # When the guard above moved blocks_resume_hash ahead of start_hash, the VCP is anchored to
    # start_hash (the bookmark) here, but BlocksProcessor.loop() would otherwise call
    # vcp.set_start_block() on the first block it sees -- which is at blocks_resume_hash, not the
    # bookmark -- undoing this anchor immediately. Passing vcp_positioned=True in that case stops
    # that first-block call from firing.
    vcp = VirtualChainProcessor(client, start_hash=start_hash, start_block=start_block)
    bp = BlocksProcessor(client, vcp, bap, batch_processing, env_enable_balance,
                          vcp_positioned=(blocks_resume_hash != start_hash))

    # start blocks processor working concurrent
    restart_attempts = 0
    resume_hash = blocks_resume_hash
    while True:
        try:
            await bp.loop(resume_hash)
            # If the loop returns without exception, restart gracefully
            _logger.error('BlocksProcessor.loop exited unexpectedly without exception. Restarting in 5s.')
            await asyncio.sleep(5)
            resume_hash = bp.last_committed_hash or resume_hash
            bp = BlocksProcessor(client, vcp, bap, batch_processing, env_enable_balance, vcp_positioned=True,
                                 recent_blocks=bp.recent_blocks)
            restart_attempts = 0
            continue
        except Exception:
            restart_attempts += 1
            backoff = min(60, 2 ** min(restart_attempts, 6))
            _logger.exception('BlocksProcessor.loop crashed; restarting after %ss (attempt %s).', backoff, restart_attempts)
            await asyncio.sleep(backoff)
            # Resume from the newest fully committed block, not from the container's boot-time start point.
            resume_hash = bp.last_committed_hash or resume_hash
            _logger.info('Restarting block processing from %s', resume_hash)
            # recreate the processor to ensure a clean state. It keeps the old one's memory of
            # committed blocks, so the blocks the node serves again from the restart point
            # are not queued and committed a second time.
            bp = BlocksProcessor(client, vcp, bap, batch_processing, env_enable_balance, vcp_positioned=True,
                                 recent_blocks=bp.recent_blocks)
            continue


if __name__ == '__main__':
    update_balance_only_str = os.getenv('UPDATE_BALANCE_ONLY', 'False')
    update_balance_only = update_balance_only_str.lower() in ['true', '1', 't', 'y', 'yes']

    # Optionally start legacy TxAddrMappingUpdater thread. Disabled by default.
    start_updater_str = os.getenv('START_TX_ADDR_MAPPING_UPDATER', 'False')
    start_updater = start_updater_str.lower() in ['true', '1', 't', 'y', 'yes']

    tx_addr_mapping_updater = None

    # custom exception hook for thread
    def custom_hook(args):
        global tx_addr_mapping_updater
        # report the failure
        _logger.error(f'Thread failed: {args.exc_value}')
        thread = args.thread

        # check if TxAddrMappingUpdater
        if thread.name == 'TxAddrMappingUpdater':
            if tx_addr_mapping_updater is not None:
                p = threading.Thread(target=tx_addr_mapping_updater.loop, daemon=True, name="TxAddrMappingUpdater")
                p.start()
                raise Exception("TxAddrMappingUpdater thread crashed.")
            else:
                _logger.error('TxAddrMappingUpdater thread crashed but updater is disabled.')
                raise Exception('TxAddrMappingUpdater thread crashed but updater is disabled.')


    # set the exception hook
    threading.excepthook = custom_hook

    if not update_balance_only and start_updater:
        # run TxAddrMappingUpdater (legacy), only when explicitly enabled
        tx_addr_mapping_updater = TxAddrMappingUpdater()
        _logger.info('Starting updater thread now (legacy behavior).')
        threading.Thread(target=tx_addr_mapping_updater.loop, daemon=True, name="TxAddrMappingUpdater").start()
    else:
        if not start_updater:
            _logger.info('START_TX_ADDR_MAPPING_UPDATER not enabled: skipping legacy TxAddrMappingUpdater thread.')
        else:
            _logger.info('UPDATE_BALANCE_ONLY enabled: skipping TxAddrMappingUpdater thread.')

    # Keep the address labels equal to the shared list. A balance-only instance runs next
    # to a full one, which does it already.
    if address_tags.URL and not update_balance_only:
        threading.Thread(target=address_tags.AddressTagsUpdater().loop, daemon=True, name="AddressTagsUpdater").start()
    else:
        _logger.info('Address tags are not copied (%s).',
                     'UPDATE_BALANCE_ONLY enabled' if address_tags.URL else 'ADDRESS_TAGS_URL is empty')

    # Keep balances_yesterday 24 hours behind the balances. A balance-only instance runs next
    # to a full one, which does it already.
    if balances_yesterday.ENABLED and not update_balance_only:
        threading.Thread(target=balances_yesterday.BalancesYesterdayUpdater().loop, daemon=True,
                         name="BalancesYesterdayUpdater").start()
    else:
        _logger.info('balances_yesterday is not filled (%s).',
                     'UPDATE_BALANCE_ONLY enabled' if balances_yesterday.ENABLED
                     else 'BALANCES_YESTERDAY_COPY is false')

    _logger.info('Starting main thread now.')

    profile_str = os.getenv('PROFILE', 'False')
    profile = profile_str.lower() in ['true', '1', 't', 'y', 'yes']
    if profile:
        profiler = cProfile.Profile()
        profiler.enable()
        try:
            asyncio.run(main())
        finally:
            profiler.disable()
            profiler.dump_stats("profile_output.prof")
    else:
        asyncio.run(main())
