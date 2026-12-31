import asyncio
import importlib
import sys
import types
import unittest
from unittest.mock import AsyncMock, patch


def _load_modules_with_stubs():
    """Import VirtualChainProcessor and BlocksProcessor without requiring PostgreSQL/SQLAlchemy."""
    saved = {}
    stub_names = [
        "sqlalchemy",
        "sqlalchemy.exc",
        "dbsession",
        "helper",
        "helper.KeyValueStore",
        "models",
        "models.Block",
        "models.Transaction",
        "utils",
        "utils.Event",
        "VirtualChainProcessor",
        "BlocksProcessor",
    ]
    for name in stub_names:
        if name in sys.modules:
            saved[name] = sys.modules[name]

    sqlalchemy_mod = types.ModuleType("sqlalchemy")
    sqlalchemy_mod.select = lambda *a, **kw: None
    sqlalchemy_mod.text = lambda *a, **kw: None
    sqlalchemy_mod.bindparam = lambda *a, **kw: None

    sqlalchemy_exc_mod = types.ModuleType("sqlalchemy.exc")
    for exc_name in ("IntegrityError", "SQLAlchemyError", "OperationalError", "InterfaceError"):
        setattr(sqlalchemy_exc_mod, exc_name, type(exc_name, (Exception,), {}))
    sqlalchemy_mod.exc = sqlalchemy_exc_mod

    dbsession_mod = types.ModuleType("dbsession")
    dbsession_mod.session_maker = lambda: None
    dbsession_mod.engine = None

    kv_store = {}
    kv_mod = types.ModuleType("helper.KeyValueStore")
    kv_mod._store = kv_store
    kv_mod.get = lambda key: kv_store.get(key)
    kv_mod.set = lambda key, value: kv_store.__setitem__(key, value) or True

    helper_mod = types.ModuleType("helper")
    helper_mod.KeyValueStore = kv_mod

    models_mod = types.ModuleType("models")
    block_mod = types.ModuleType("models.Block")

    class _DummyCol:
        def __eq__(self, other):
            return self

        def __ne__(self, other):
            return self

        def __le__(self, other):
            return self

        def desc(self):
            return self

    class _DummyBlock:
        hash = _DummyCol()
        blue_score = _DummyCol()

    block_mod.Block = _DummyBlock

    tx_mod = types.ModuleType("models.Transaction")
    tx_mod.Transaction = type("Transaction", (), {})
    tx_mod.TransactionOutput = type("TransactionOutput", (), {})
    tx_mod.TransactionInput = type("TransactionInput", (), {})

    utils_mod = types.ModuleType("utils")
    event_mod = types.ModuleType("utils.Event")
    event_mod.Event = type("Event", (), {})

    stubs = {
        "sqlalchemy": sqlalchemy_mod,
        "sqlalchemy.exc": sqlalchemy_exc_mod,
        "dbsession": dbsession_mod,
        "helper": helper_mod,
        "helper.KeyValueStore": kv_mod,
        "models": models_mod,
        "models.Block": block_mod,
        "models.Transaction": tx_mod,
        "utils": utils_mod,
        "utils.Event": event_mod,
    }
    sys.modules.update(stubs)
    for mod_name in ("VirtualChainProcessor", "BlocksProcessor"):
        sys.modules.pop(mod_name, None)

    vcp_mod = importlib.import_module("VirtualChainProcessor")
    bp_mod = importlib.import_module("BlocksProcessor")

    return saved, stub_names, vcp_mod, bp_mod, kv_store


class FakeChainNode:
    """Simulated HTND serving bounded GetVirtualSelectedParentChainFromBlock responses."""

    def __init__(self, chain, page_limit, side_chain=None):
        # chain: ordered list of (block_hash, blue_score, [tx_ids])
        self.chain = chain
        self.page_limit = page_limit
        self.index = {h: i for i, (h, _, _) in enumerate(chain)}
        self.blue_scores = {h: bs for h, bs, _ in chain}
        # side_chain: {block_hash: (blue_score, selected_parent_hash)} of blocks off the chain
        self.side_chain = side_chain or {}
        self.blue_scores.update({h: bs for h, (bs, _) in self.side_chain.items()})
        self.vspc_requests = []
        self.fail_get_block = False

    async def request(self, command, params=None, timeout=10):
        params = params or {}
        if command == "getVirtualSelectedParentChainFromBlockRequest":
            start_hash = params["startHash"]
            self.vspc_requests.append(start_hash)
            if start_hash in self.side_chain:
                return {
                    "getVirtualSelectedParentChainFromBlockResponse": {
                        "error": {
                            "message": (
                                f"Could not build virtual selected parent chain from {start_hash}: "
                                f"block {start_hash} is more than {self.page_limit} blocks "
                                f"off the selected parent chain, start from a block on it"
                            )
                        }
                    }
                }
            idx = self.index[start_hash]
            page = self.chain[idx + 1:idx + 1 + self.page_limit]
            return {
                "getVirtualSelectedParentChainFromBlockResponse": {
                    "removedChainBlockHashes": [],
                    "addedChainBlockHashes": [h for h, _, _ in page],
                    "acceptedTransactionIds": [
                        {"acceptingBlockHash": h, "acceptedTransactionIds": txs}
                        for h, _, txs in page
                    ],
                }
            }
        if command == "getBlockRequest":
            if self.fail_get_block:
                return None
            h = params["hash"]
            if h not in self.blue_scores:
                return {"getBlockResponse": {"error": {"message": f"block {h} not found"}}}
            return {
                "getBlockResponse": {
                    "block": {
                        "header": {"blueScore": str(self.blue_scores[h])},
                        "verboseData": {
                            "hash": h,
                            "isHeaderOnly": False,
                            "isChainBlock": h not in self.side_chain,
                            "selectedParentHash": self.side_chain[h][1] if h in self.side_chain else None,
                        },
                    }
                }
            }
        if command == "getBlockDagInfoRequest":
            return {
                "getBlockDagInfoResponse": {
                    "pruningPointHash": self.chain[0][0],
                    "virtualParentHashes": [self.chain[-1][0]],
                }
            }
        raise AssertionError(f"Unexpected command: {command}")


class VirtualChainProcessorBoundedTest(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls._saved, cls._stub_names, cls.vcp_mod, cls.bp_mod, cls.kv_store = _load_modules_with_stubs()

    @classmethod
    def tearDownClass(cls):
        for name in cls._stub_names:
            sys.modules.pop(name, None)
        sys.modules.update(cls._saved)

    def setUp(self):
        self.kv_store.clear()

    def _make_vcp(self, client, start_hash, blocks_in_db):
        vcp = self.vcp_mod.VirtualChainProcessor(client, start_hash=start_hash)
        accepted = []

        def fake_blocks_in_db(block_hashes, chunk_size=500):
            return {h for h in block_hashes if h in blocks_in_db}

        def fake_accept_batch(batch, new_start_hash, chunk_size=500):
            for h, txs in batch:
                accepted.append((h, list(txs)))
            self.kv_store["vspc_last_start_hash"] = new_start_hash
            return sum(len(txs) for _, txs in batch)

        vcp._blocks_in_db = fake_blocks_in_db
        vcp._accept_batch = fake_accept_batch
        vcp._reject_blocks = lambda rejected, chunk_size=500: 0
        return vcp, accepted

    async def test_advances_across_missing_gap_larger_than_rpc_cap(self):
        # Chain b0..b30, RPC cap = 10. Gap of 25 missing chain blocks (b1..b25); DB holds b0 and b26..b30.
        chain = [(f"b{i}", i * 10, [f"tx{i}"]) for i in range(31)]
        node = FakeChainNode(chain, page_limit=10)
        blocks_in_db = {"b0"} | {f"b{i}" for i in range(26, 31)}
        vcp, accepted = self._make_vcp(node, "b0", blocks_in_db)
        vcp.committed_chain_block = "b30"

        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()) as mock_sleep:
            # Page 1: b1..b10 all missing, blue_score 100 < 300 -> advances & persists b10, no retry sleep.
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b10")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b10")
            self.assertEqual(accepted, [])
            mock_sleep.assert_not_awaited()

            # Page 2: b11..b20 all missing, blue_score 200 < 300 -> advances & persists b20, no retry sleep.
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b20")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b20")
            self.assertEqual(accepted, [])
            mock_sleep.assert_not_awaited()

            # Page 3: b21..b30 contains stored blocks b26..b30 -> accepts them and persists b30.
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b30")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b30")
            self.assertEqual([h for h, _ in accepted], [f"b{i}" for i in range(26, 31)])
            self.assertEqual(node.vspc_requests, ["b0", "b10", "b20"])

    async def test_refill_does_not_skip_ahead_of_blocks_processor(self):
        # Fresh refill: DB holds b0..b5, BlocksProcessor committed up to b5 (blue_score 50).
        chain = [(f"b{i}", i * 10, [f"tx{i}"]) for i in range(21)]
        node = FakeChainNode(chain, page_limit=10)
        blocks_in_db = {f"b{i}" for i in range(0, 6)}
        vcp, accepted = self._make_vcp(node, "b5", blocks_in_db)
        vcp.committed_chain_block = "b5"
        self.kv_store["vspc_last_start_hash"] = "b5"

        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()) as mock_sleep:
            # Node returns b6..b15 (last blue_score 150 >= committed 50): must NOT skip!
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b5")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b5")
            self.assertEqual(accepted, [])
            mock_sleep.assert_awaited_once_with(self.vcp_mod.VCP_RETRY_DELAY_SECONDS)

            # Now BlocksProcessor stores b6..b10 and has committed up to b10.
            blocks_in_db.update(f"b{i}" for i in range(6, 11))
            vcp.committed_chain_block = "b10"

            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b10")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b10")
            self.assertEqual([h for h, _ in accepted], [f"b{i}" for i in range(6, 11)])

    async def test_gap_refill_on_populated_db_waits_for_blocks_processor(self):
        # DB already holds tip blocks b50..b60, but operator started START_HASH=b5 refill.
        # BlocksProcessor has committed up to b5 (not the tip b60), so VCP must wait for b6..b15.
        chain = [(f"b{i}", i * 10, [f"tx{i}"]) for i in range(61)]
        node = FakeChainNode(chain, page_limit=10)
        blocks_in_db = {"b5"} | {f"b{i}" for i in range(50, 61)}
        vcp, accepted = self._make_vcp(node, "b5", blocks_in_db)
        vcp.committed_chain_block = "b5"
        self.kv_store["vspc_last_start_hash"] = "b5"

        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()):
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b5")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b5")
            self.assertEqual(accepted, [])

    async def test_no_advance_when_nothing_is_committed_or_at_tip(self):
        chain = [(f"b{i}", i * 10, [f"tx{i}"]) for i in range(13)]
        node = FakeChainNode(chain, page_limit=10)
        blocks_in_db = {f"b{i}" for i in range(11)}
        vcp, _ = self._make_vcp(node, "b10", blocks_in_db)
        self.kv_store["vspc_last_start_hash"] = "b10"

        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()):
            # Nothing committed yet -> must not skip b11, b12
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b10")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b10")

            # Tip race: committed at b10 (100), node returns b11..b12 (120 >= 100) -> must not skip
            vcp.committed_chain_block = "b10"
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b10")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b10")

    async def test_no_advance_when_the_blocks_are_committed_during_the_lookup(self):
        chain = [(f"b{i}", i * 10, [f"tx{i}"]) for i in range(4)]
        node = FakeChainNode(chain, page_limit=2)
        vcp, _ = self._make_vcp(node, "b0", {"b0"})
        vcp.committed_chain_block = "b0"

        def lookup_then_commit(block_hashes, chunk_size=500):
            vcp.committed_chain_block = "b3"
            return set()

        vcp._blocks_in_db = lookup_then_commit
        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()):
            await vcp.yield_to_database()
        self.assertEqual(vcp.start_hash, "b0")

    async def test_no_advance_when_the_committed_block_left_the_chain(self):
        chain = [(f"b{i}", i * 10, [f"tx{i}"]) for i in range(4)]
        node = FakeChainNode(chain, page_limit=2, side_chain={"s9": (90, "b0")})
        vcp, _ = self._make_vcp(node, "b0", {"b0"})
        vcp.committed_chain_block = "s9"
        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()):
            await vcp.yield_to_database()
        self.assertEqual(vcp.start_hash, "b0")

    async def test_partial_page_followed_by_missing_gap_unsticks(self):
        # b1..b3 in DB, b4..b15 missing (12 missing > cap 10), b16..b20 in DB.
        chain = [(f"b{i}", i * 10, [f"tx{i}"]) for i in range(21)]
        node = FakeChainNode(chain, page_limit=10)
        blocks_in_db = {f"b{i}" for i in (0, 1, 2, 3, 16, 17, 18, 19, 20)}
        vcp, accepted = self._make_vcp(node, "b0", blocks_in_db)
        vcp.committed_chain_block = "b20"

        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()):
            # Page 1 (b1..b10): processes b1..b3, advances cursor to b3.
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b3")
            # Page 2 (b4..b13): 0 in DB, blue_score 130 < 200 -> advances cursor to b13.
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b13")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b13")
            # Page 3 (b14..b20): processes b16..b20, advances cursor to b20.
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b20")
            self.assertEqual([h for h, _ in accepted], ["b1", "b2", "b3", "b16", "b17", "b18", "b19", "b20"])

    async def test_get_block_failure_fails_safe(self):
        chain = [(f"b{i}", i * 10, [f"tx{i}"]) for i in range(15)]
        node = FakeChainNode(chain, page_limit=10)
        node.fail_get_block = True
        vcp, _ = self._make_vcp(node, "b0", {"b0"})
        vcp.committed_chain_block = "b14"
        self.kv_store["vspc_last_start_hash"] = "b0"

        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()) as mock_sleep:
            await vcp.yield_to_database()
            self.assertEqual(vcp.start_hash, "b0")
            self.assertEqual(self.kv_store["vspc_last_start_hash"], "b0")
            mock_sleep.assert_awaited_once_with(self.vcp_mod.VCP_RETRY_DELAY_SECONDS)

    async def test_refused_start_goes_back_to_where_the_abandoned_chain_left(self):
        # c2 is a chain block with a blue score below the refused block, but the abandoned chain left at c1.
        node = FakeChainNode([("c1", 10, []), ("c2", 20, ["tx2"]), ("c3", 30, ["tx3"])], page_limit=10,
                             side_chain={"s1": (15, "c1"), "s2": (25, "s1")})
        vcp, accepted = self._make_vcp(node, "s2", {"c1", "c2", "c3"})
        rejected = []
        vcp._reject_blocks = lambda blocks, chunk_size=500: rejected.extend(blocks) or 0

        await vcp.yield_to_database()
        self.assertEqual(sorted(rejected), ["s1", "s2"])
        self.assertEqual(vcp.start_hash, "c1")
        self.assertEqual(self.kv_store["vspc_last_start_hash"], "c1")

        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()):
            await vcp.yield_to_database()
        self.assertEqual([h for h, _ in accepted], ["c2", "c3"])

    async def test_refused_start_stays_when_the_abandoned_chain_cannot_be_read(self):
        node = FakeChainNode([("c1", 10, [])], page_limit=10, side_chain={"s1": (15, "c1")})
        node.fail_get_block = True
        vcp, _ = self._make_vcp(node, "s1", {"c1"})
        rejected = []
        vcp._reject_blocks = lambda blocks, chunk_size=500: rejected.extend(blocks) or 0
        with patch.object(self.vcp_mod.asyncio, "sleep", new=AsyncMock()):
            await vcp.yield_to_database()
        self.assertEqual((rejected, vcp.start_hash), ([], "s1"))

    async def test_blocks_processor_reports_the_committed_chain_block(self):
        vcp = self.vcp_mod.VirtualChainProcessor(None, start_hash="b0")

        # 1. Verify blockiter tells whether low_hash is a chain block.
        class _WindowClient:
            def __init__(self, low_is_chain):
                self.low_is_chain = low_is_chain

            async def request(self, command, params=None, timeout=10):
                if command == "getBlockDagInfoRequest":
                    return {"getBlockDagInfoResponse": {"virtualParentHashes": ["b10"]}}
                if command == "getBlocksRequest":
                    return {
                        "getBlocksResponse": {
                            "blockHashes": ["b10"],
                            "blocks": [{
                                "header": {"blueScore": "250", "blueWork": "10", "timestamp": "1000"},
                                "verboseData": {
                                    "hash": "b10",
                                    "isHeaderOnly": False,
                                    "isChainBlock": self.low_is_chain,
                                },
                            }],
                        }
                    }
                raise AssertionError(f"Unexpected command: {command}")

        bp_chain = self.bp_mod.BlocksProcessor(_WindowClient(True), vcp, None, vcp_positioned=True)
        it_chain = bp_chain.blockiter("b10")
        h, _ = await anext(it_chain)
        await it_chain.aclose()
        self.assertEqual(h, "b10")
        self.assertTrue(bp_chain.current_low_is_chain_block)

        bp_non_chain = self.bp_mod.BlocksProcessor(_WindowClient(False), vcp, None, vcp_positioned=True)
        it_non_chain = bp_non_chain.blockiter("b10")
        await anext(it_non_chain)
        await it_non_chain.aclose()
        self.assertFalse(bp_non_chain.current_low_is_chain_block)

        # 2. Verify BlocksProcessor.loop reports it to vcp after commit_blocks.
        bp_loop = self.bp_mod.BlocksProcessor(None, vcp, None, vcp_positioned=True)
        bp_loop.synced = True

        async def _fake_blockiter(start_point):
            bp_loop.current_low_hash = "b10"
            bp_loop.current_low_is_chain_block = True
            for i in range(self.bp_mod.CLUSTER_SIZE):
                yield f"b{10 + i}", {
                    "header": {"blueScore": str(250 + i), "timestamp": "1000"},
                    "verboseData": {"hash": f"b{10 + i}", "isHeaderOnly": False},
                }

        async def _fake_add_block(bh, blk):
            bp_loop.blocks_to_add.append(types.SimpleNamespace(hash=bh))

        async def _fake_add_tx(bh, blk):
            return None

        async def _fake_commit_txs():
            return None

        async def _fake_commit_blocks():
            bp_loop.blocks_to_add.clear()

        bp_loop.blockiter = _fake_blockiter
        bp_loop._BlocksProcessor__add_block_to_queue = _fake_add_block
        bp_loop._BlocksProcessor__add_tx_to_queue = _fake_add_tx
        bp_loop.commit_txs = _fake_commit_txs
        bp_loop.commit_blocks = _fake_commit_blocks
        bp_loop.handle_blocks_committed = AsyncMock()

        await bp_loop.loop("b10")
        await asyncio.sleep(0)
        self.assertEqual(bp_loop.last_committed_hash, "b10")
        self.assertEqual(vcp.committed_chain_block, "b10")


if __name__ == "__main__":
    unittest.main()
