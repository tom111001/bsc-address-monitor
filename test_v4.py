"""运行: python3 -m unittest test_v4 -v   （不访问外网）"""
import unittest
from decimal import Decimal

import monitor as v4
from monitor import HistoryPruned, word

UNISWAP = {"kind": "uniswap", "manager": "0x28e2Ea090877bF75740558f6BFB36A5ffeE9e9dF",
           "positions": "0x7A4a5c919aE2541AeD11041A1AEeE68f1287f95b",
           "state": "0xd13Dd3D6E93f276FAFc9Db9E6BB47C1180aeE0c4"}
BASE = {"kind": "uniswap", "manager": "0x498581fF718922c3f8e6A244956aF099B2652b2b",
        "positions": "0x7C5f5A4bBd8fD63184577525326123B519429bDc",
        "state": "0xA3c0c9b65baD0b08107Aa264b0f3dB444b867A71"}
INFINITY = {"kind": "infinity", "manager": "0xa0FfB9c1CE1Fe56963B0321B32E7A0302114058b",
            "positions": "0x55f4c8abA71A1e923edC303eb4fEfF14608cC226"}
MANAGERS = [UNISWAP, BASE, INFINITY]

# 真实交易里与 V4 有关的日志，以及解析时查询到的合约返回值：(合约, 数据, 是否查历史) -> 结果
REAL = {
    # bsc 0x6d3bad10ebdd04edb17a804bb5c92429fad19f5fb8b89948489b7a677a2f4059
    "zap": {"block": 142513130, "logs": [
        (427, "0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b", [
            "0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237",
            "0xba2eab70102e8e1ca982dce825328cadf1cd33ca4e0d1bb4e7408fe9bcdecec4",
            "0x000000000000000000000000d9c500dff816a1da21a48a732d3498bf09dc9aeb"],
         "0xfffffffffffffffffffffffffffffffffffffffffffffffd057c259c70298000"
         "00000000000000000000000000000000000000000000029c7038131e2fff63a3"
         "000000000000000000000000000000000000000efaa7b5fd1f370e731b08396d"
         "000000000000000000000000000000000000000000026653ab7556e524a057a7"
         "000000000000000000000000000000000000000000000000000000000000d377"
         "0000000000000000000000000000000000000000000000000000000000000063"
         "0000000000000000000000000000000000000000000000000000000000000020"),
        (442, "0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b", [
            "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec",
            "0xba2eab70102e8e1ca982dce825328cadf1cd33ca4e0d1bb4e7408fe9bcdecec4",
            "0x00000000000000000000000055f4c8aba71a1e923edc303eb4feff14608cc226"],
         "0xfffffffffffffffffffffffffffffffffffffffffffffffffffffffffff276d8"
         "00000000000000000000000000000000000000000000000000000000000d8928"
         "00000000000000000000000000000000000000000000002c9fea5e488bd8d59d"
         "000000000000000000000000000000000000000000000000000000000019bc92"),
    ], "read": {
        ("0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b",
         "0x0e2d484aba2eab70102e8e1ca982dce825328cadf1cd33ca4e0d1bb4e7408fe9bcdecec4", False):
            "0x00000000000000000000000055d398326f99059ff775485246999027b3197955"
            "000000000000000000000000b0ad9c2313b9719ea0ccd43d7e7e1fd07e7cbd90"
            "00000000000000000000000026f251a46d15f396d2095738ad19869a13d4c9fd"
            "000000000000000000000000a0ffb9c1ce1fe56963b0321b32e7a0302114058b"
            "0000000000000000000000000000000000000000000000000000000000000043"
            "0000000000000000000000000000000000000000000000000000000000010cc0",
    }},
    # bsc 0x0c200f5b93d02c83a9c224e9c87bd0d1f28f378598076722668d607b8f3a670f
    "remove": {"block": 142515962, "logs": [
        (321, "0x28e2ea090877bf75740558f6bfb36a5ffee9e9df", [
            "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec",
            "0xcfdb3812495e8fac869d6deaccbc89e029cc1b0a3c1042bf9835673dcc10c978",
            "0x0000000000000000000000007a4a5c919ae2541aed11041a1aeee68f1287f95b"],
         "0x000000000000000000000000000000000000000000000000000000000000aff0"
         "000000000000000000000000000000000000000000000000000000000000aff8"
         "fffffffffffffffffffffffffffffffffffffffffffe05bc5eced169e3a847ea"
         "00000000000000000000000000000000000000000000000000000000001de75b"),
    ], "read": {
        ("0x7a4a5c919ae2541aed11041a1aeee68f1287f95b",
         "0x86b6be7dcfdb3812495e8fac869d6deaccbc89e029cc1b0a3c1042bf9800000000000000", False):
            "0x00000000000000000000000026e32dab9f844d7256db4195b3a43750272a51e9"
            "00000000000000000000000055d398326f99059ff775485246999027b3197955"
            "00000000000000000000000000000000000000000000000000000000000001f4"
            "0000000000000000000000000000000000000000000000000000000000000008"
            "0000000000000000000000000000000000000000000000000000000000000000",
        ("0xd13dd3d6e93f276fafc9db9e6bb47c1180aee0c4",
         "0xc815641ccfdb3812495e8fac869d6deaccbc89e029cc1b0a3c1042bf9835673dcc10c978", True):
            "0x00000000000000000000000000000000000000098172ef16b25669d955c66e0a"
            "000000000000000000000000000000000000000000000000000000000000aff0"
            "000000000000000000000000000000000000000000000000000000000007d07d"
            "00000000000000000000000000000000000000000000000000000000000001f4",
    }},
    # bsc 0x2ec86d92b9f64b69ad546a10cf6a49d3c95795fe61bda29f77a81ad918610db6
    "infinity": {"block": 142512888, "logs": [
        (982, "0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b", [
            "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec",
            "0xd0949ad5874cee7991ccd4cc2c5f7f80a7be4a220689cf5947ccb12a946fa50d",
            "0x00000000000000000000000055f4c8aba71a1e923edc303eb4feff14608cc226"],
         "0x0000000000000000000000000000000000000000000000000000000000004b50"
         "0000000000000000000000000000000000000000000000000000000000004b5a"
         "fffffffffffffffffffffffffffffffffffffffffffba8ca79d6d4d400cedd38"
         "000000000000000000000000000000000000000000000000000000000019bc86"),
    ], "read": {
        ("0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b",
         "0x0e2d484ad0949ad5874cee7991ccd4cc2c5f7f80a7be4a220689cf5947ccb12a946fa50d", False):
            "0x00000000000000000000000055d398326f99059ff775485246999027b3197955"
            "000000000000000000000000a991f61940095aea0724ef54077223b048c5cf7b"
            "000000000000000000000000b0baa371b899950b4ef6a27c21baf5ef7c434d0f"
            "000000000000000000000000a0ffb9c1ce1fe56963b0321b32e7a0302114058b"
            "0000000000000000000000000000000000000000000000000000000000000043"
            "00000000000000000000000000000000000000000000000000000000000a0045",
        ("0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b",
         "0xc815641cd0949ad5874cee7991ccd4cc2c5f7f80a7be4a220689cf5947ccb12a946fa50d", True):
            "0x00000000000000000000000000000000000000029edbed78b26d1480db70febb"
            "0000000000000000000000000000000000000000000000000000000000004b44"
            "0000000000000000000000000000000000000000000000000000000000020020"
            "0000000000000000000000000000000000000000000000000000000000000043",
    }},
    # base 0x4047803e35199199c6527d0d70d855809e2057918bbae00728e0da3e22d2bb47
    "hook": {"block": 77550449, "logs": [
        (43, "0x498581ff718922c3f8e6a244956af099b2652b2b", [
            "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec",
            "0x1a1ffee3b45d81abb93a5d6061950a0a92ef2e5816c99e1e63a5d309898fa60f",
            "0x0000000000000000000000007c5f5a4bbd8fd63184577525326123b519429bdc"],
         "0x000000000000000000000000000000000000000000000000000000000001d4c0"
         "0000000000000000000000000000000000000000000000000000000000038400"
         "0000000000000000000000000000000000000000000000000000000000000000"
         "00000000000000000000000000000000000000000000000000000000000f6602"),
        (45, "0x498581ff718922c3f8e6a244956af099b2652b2b", [
            "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f",
            "0x1a1ffee3b45d81abb93a5d6061950a0a92ef2e5816c99e1e63a5d309898fa60f",
            "0x0000000000000000000000005cdc0f0fa28e0bb05893a4558c988e2bdce438e1"],
         "0x000000000000000000000000000000000000000000000000000041c38b1531df"
         "ffffffffffffffffffffffffffffffffffffffffffff71d3ceef1ba0890c38ad"
         "0000000000000000000000000000000000017684c7bb1be815fb0302c547c778"
         "00000000000000000000000000000000000000000000d33ba41bd56be383bbda"
         "0000000000000000000000000000000000000000000000000000000000038033"
         "0000000000000000000000000000000000000000000000000000000000002710"),
    ], "read": {
    }},
}


def topic(value):
    return "0x" + word(value)


def signed(value):
    return word(value % (1 << 256))


class RealTransactionTest(unittest.TestCase):
    """数量与交易里真实的代币进出逐位核对过。"""

    def read(self, name):
        real = REAL[name]
        self.asked = []

        def read(calls, block="latest"):
            self.asked.append((len(calls), block))
            self.assertIn(block, ("latest", hex(real["block"] - 1)))
            return [real["read"][contract.lower(), data, block != "latest"] for contract, data in calls]

        receipt = {"blockNumber": hex(real["block"]), "logs": [
            {"logIndex": hex(index), "address": address, "topics": topics, "data": data}
            for index, address, topics, data in real["logs"]]}
        return v4.read_v4(receipt, MANAGERS, read, lambda contract: 18)

    def test_remove(self):
        found, = self.read("remove")
        self.assertEqual((found.action, found.version, found.fee), ("remove", "V4", Decimal("0.05")))
        # 实际收到 100581951768673657797 和 442045688234049954，多出来的是手续费
        self.assertEqual((found.amount0, found.amount1), (100577836636607062114, 78427860086677547))
        self.assertEqual((round(found.low, 4), round(found.high, 4)), (Decimal("90.3576"), Decimal("90.4299")))
        self.assertEqual(self.asked, [(1, "latest"), (1, hex(REAL["remove"]["block"] - 1))])

    def test_infinity_remove_out_of_range(self):
        found, = self.read("infinity")
        self.assertEqual((found.action, found.fee), ("remove", Decimal("0.0067")))
        self.assertEqual((found.amount0, found.amount1), (1000359835705857767020, 0))

    def test_swap_earlier_in_the_same_transaction_gives_the_price(self):
        found, = self.read("zap")
        # 一共付出 109900149534318304310，其中 54945000000000000000 先换成了另一种代币
        self.assertEqual((found.action, found.amount0, found.amount1),
                         ("add", 109900149534318304310 - 54945000000000000000, 12330511275389299418015))
        self.assertEqual((found.low, found.high), (None, None))
        self.assertEqual(self.asked, [(1, "latest")])  # 不用查历史价格

    def test_fees_collected_by_a_hook_during_a_swap_are_not_the_wallets(self):
        self.assertEqual(self.read("hook"), [])
        self.assertEqual(self.asked, [])


class SyntheticTest(unittest.TestCase):
    POOL = "0x" + "ab" * 32
    TOKEN = "0x" + "cd" * 20

    def setUp(self):
        self.key = "0x" + word(0) + word(self.TOKEN) + word(3000) + word(60) + word(0)
        self.price, self.asked = 1 << 96, []

    def read(self, calls, block="latest"):
        self.asked.append(block)
        if block != "latest" and self.price is None:
            raise HistoryPruned("missing trie node")
        return [self.key if data.startswith(v4.POOL_KEYS) else "0x" + word(self.price) for _, data in calls]

    def modify(self, delta, low=-600, high=600, index=5, sender=UNISWAP["positions"], manager=UNISWAP):
        return {"address": manager["manager"], "logIndex": hex(index),
                "topics": [v4.MODIFY_LIQUIDITY, self.POOL, topic(sender)],
                "data": "0x" + signed(low) + signed(high) + signed(delta) + word(7)}

    def swap(self, price, index):
        return {"address": UNISWAP["manager"], "logIndex": hex(index),
                "topics": [v4.V4_SWAP["uniswap"], self.POOL, topic(self.TOKEN)],
                "data": "0x" + word(1) * 2 + word(price) + word(1) * 3}

    def decode(self, *logs, decimals=lambda contract: 18, **changes):
        return v4.read_v4({"blockNumber": "0x64", "logs": list(logs)}, MANAGERS, self.read, decimals, **changes)

    def test_tick_math_matches_the_contract(self):
        self.assertEqual(v4.sqrt_ratio(0), 1 << 96)
        self.assertEqual(v4.sqrt_ratio(v4.MAX_TICK), 1461446703485210103287273052203988822378723970342)
        self.assertEqual(v4.sqrt_ratio(-v4.MAX_TICK), 4295128739)

    def test_actions_native_coin_and_rounding(self):
        add, remove, collect = self.decode(self.modify(10**18, index=1), self.modify(-10**18, index=2),
                                           self.modify(0, index=3))
        self.assertEqual([p.action for p in (add, remove, collect)], ["add", "remove", "collect"])
        self.assertEqual((add.token0, add.token1, add.fee), ("", self.TOKEN, Decimal("0.3")))
        # 付出时向上取整，收回时向下取整
        self.assertEqual((add.amount0 - remove.amount0, add.amount1 - remove.amount1), (1, 1))
        self.assertEqual((collect.amount0, collect.amount1), (0, 0))

    def test_price_bounds_use_decimals_and_full_range_is_open(self):
        places = {"": 18, self.TOKEN: 6}
        found, = self.decode(self.modify(10**18, 0, 887220), decimals=places.get)
        self.assertEqual((found.low, found.high), (Decimal(10**12), None))
        found, = self.decode(self.modify(10**18, -887220, 887220))
        self.assertEqual((found.low, found.high), (None, None))
        found, = self.decode(self.modify(10**18), decimals=lambda contract: None)
        self.assertEqual((found.low, found.high), (None, None))
        self.assertGreater(found.amount0, 0)

    def test_dynamic_fee(self):
        self.key = "0x" + word(0) + word(self.TOKEN) + word(0x800000) + word(60) + word(0)
        self.assertIsNone(self.decode(self.modify(10**18))[0].fee)

    def test_pruned_history_keeps_the_action_without_amounts(self):
        self.price = None
        found, = self.decode(self.modify(-10**18))
        self.assertEqual((found.action, found.amount0, found.amount1), ("remove", 0, 0))

    def test_earlier_swap_in_the_block_gives_the_exact_price(self):
        low, high = v4.sqrt_ratio(-600), v4.sqrt_ratio(600)
        asked = []

        def logs(contract, topics, block):
            asked.append((contract, topics, block))
            return [self.swap(low, 1), self.swap(high, 3), self.swap(low, 9), {"logIndex": "x"}]

        found, = self.decode(self.modify(-10**18), logs=logs)
        self.assertEqual(found.amount0, 0)  # 以第 3 条日志的价格为准，此时全部是 token1
        self.assertGreater(found.amount1, 0)
        self.assertEqual(asked, [(UNISWAP["manager"].lower(), [v4.V4_SWAP["uniswap"], self.POOL], 100)])
        self.assertEqual(self.asked, ["latest"])

    def test_only_official_contracts_are_trusted(self):
        fake = {**UNISWAP, "manager": "0x" + "99" * 20}
        self.assertEqual(self.decode(self.modify(1, manager=fake), self.modify(1, sender="0x" + "88" * 20)), [])
        self.assertEqual(self.asked, [])

    def test_malformed_data_never_raises(self):
        good = self.modify(10**18)
        for change in ({"data": "0x"}, {"data": "0xzz"}, {"data": None}, {"data": good["data"][:100]},
                       {"topics": []}, {"topics": [v4.MODIFY_LIQUIDITY]}, {"topics": [v4.MODIFY_LIQUIDITY, "0x1", "zz"]},
                       {"address": None}, {"logIndex": None}, {"data": "0x" + "ff" * 128},
                       {"data": "0x" + signed(600) + signed(-600) + word(1) * 2},
                       {"data": "0x" + signed(-10**9) + signed(10**9) + word(1) * 2}):
            with self.subTest(change):
                self.assertEqual(self.decode({**good, **change}), [])
        for key in ("0x", None, "0x" + word(0) * 5, "0x" + "ff" * 160, "0x12"):
            self.key = key
            self.assertEqual(self.decode(good), [])
        self.assertEqual(v4.read_v4({"blockNumber": "0x1"}, MANAGERS, self.read, lambda c: 18), [])

    def test_pool_created_in_the_same_transaction(self):
        created = {"address": UNISWAP["manager"], "logIndex": "0x1",
                   "topics": [v4.V4_INITIALIZE["uniswap"], self.POOL, topic(0), topic(self.TOKEN)],
                   "data": "0x" + word(500) + word(10) + word(0) + word(1 << 96) + word(0)}
        found, = self.decode(created, self.modify(10**18))
        self.assertEqual((found.fee, found.token0), (Decimal("0.05"), ""))
        self.assertGreater(found.amount0, 0)
        self.assertEqual(self.asked, [])  # 需要的都在回执里


if __name__ == "__main__":
    unittest.main()
