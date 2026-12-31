"""运行: python3 -m unittest -v   （不访问外网）"""
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import monitor as m

ME, OTHER, ROUTER = ("0x" + c * 40 for c in "12c")
USDT = "0x" + "aa" * 20
FREE1, FREE2, PAID = "http://free1", "http://free2", "http://paid"
BNB = 10**18
GAS = 21000 * 10**9
EXAMPLE = Path(__file__).with_name("config.example.toml")


WBNB, MEME, SPAM, POOL = ("0x" + c * 20 for c in ("bb", "ee", "5a", "99"))
V2, V3 = "0x" + "f2" * 20, "0x" + "f3" * 20


def text_result(text):
    raw = text.encode()
    return "0x" + m.word(32) + m.word(len(raw)) + raw.hex().ljust(-(-len(raw) // 32) * 64, "0")


class FakeChain:
    """模拟 BSC：余额、交易序号和日志都由交易推算得出，所以能验证账目是否对得上。"""

    def __init__(self, head=100):
        self.head, self.txs = head, {}
        self.down, self.calls, self.hidden = set(), [], False
        self.max_range, self.history = 10**9, {FREE1: 10**9, FREE2: 10**9, PAID: 10**9}
        self.age = 0
        self.symbols = {USDT: ("USDT", 18), WBNB: ("WBNB", 18), MEME: ("MEME", 9),
                        SPAM: ("Claim https://bad.site", 18)}
        self.liquid = {MEME}
        self.raw_logs = {}   # 交易哈希 -> 附加的原始日志

    def tx(self, block, sender, to, value=0, ok=True, internal=(), tokens=(), topics=(),
           call="0xabcdef01"):
        """internal: [(地址, BNB 变化)]，模拟合约内部转账。
        tokens: [(代币, 转出方, 转入方, 数量)]。"""
        h = f"0x{block}-{len(self.txs.get(block, []))}"
        self.txs.setdefault(block, []).append(dict(
            hash=h, sender=sender, to=to, value=int(Decimal(str(value)) * BNB), ok=ok,
            internal=internal, tokens=tokens, topics=topics, call=call))
        return h

    def token(self, block, sender, recipient, amount, token=USDT, origin=None):
        return self.tx(block, origin or sender, token, tokens=[(token, sender, recipient, amount)])

    def logs(self, block):
        """返回 [(交易位置, 日志)]，日志序号在整个区块内递增。"""
        found = []
        for position, t in enumerate(self.txs.get(block, []) if not self.hidden else ()):
            entries = [{"topics": [topic], "data": "0x", "address": ROUTER} for topic in t["topics"]]
            for token, sender, recipient, amount in t["tokens"]:
                raw = int(Decimal(str(amount)) * 10 ** (self.symbols[token][1] or 0))
                entries.append({"address": token, "data": "0x" + m.word(raw), "topics": [
                    m.TRANSFER_TOPIC, "0x" + m.word(sender), "0x" + m.word(recipient)]})
            for entry in (entries + self.raw_logs.get(t["hash"], [])) if t["ok"] else ():
                found.append((position, {
                    **entry, "blockNumber": hex(block), "logIndex": hex(len(found)),
                    "transactionIndex": hex(position), "transactionHash": t["hash"],
                    "blockTimestamp": hex(1_700_000_000 + block), "removed": False}))
        return found

    def balance(self, address, block):
        total = 1000 * BNB
        for number, txs in self.txs.items():
            for t in txs if number <= block else ():
                value = t["value"] if t["ok"] else 0
                total += value * ((t["to"] == address) - (t["sender"] == address))
                total -= GAS * (t["sender"] == address)
                total += sum(int(d * BNB) for a, d in t["internal"] if a == address)
        return total

    def call(self, to, data):
        selector, args = data[:10], [data[10:][i:i + 64] for i in range(0, len(data) - 10, 64)]
        if to in (V2, V3):
            hit = to == V2 and "0x" + args[0][-40:] in self.liquid
            return "0x" + m.word(POOL if hit else 0)
        if selector == m.BALANCE_OF:
            return "0x" + m.word(10**6 * BNB)
        symbol, decimals = self.symbols[to]
        if decimals is None:
            raise m.RpcError("execution reverted")
        return "0x" + m.word(decimals) if selector == m.DECIMALS_CALL else text_result(symbol)

    def answer(self, url, method, params):
        number = lambda x: self.head if x == "latest" else int(x, 16)
        view = lambda t: {"hash": t["hash"], "from": t["sender"], "to": t["to"],
                          "value": hex(t["value"]), "input": t["call"]}
        if method == "eth_getLogs":
            q = params[0]
            first, last = int(q["fromBlock"], 16), int(q["toBlock"], 16)
            if last - first + 1 > self.max_range:
                raise m.RpcError("range too large")
            return [e for b in sorted(self.txs) if first <= b <= last for _, e in self.logs(b)
                    if len(e["topics"]) >= len(q["topics"])
                    and all(want is None or have in ([want] if isinstance(want, str) else want)
                            for want, have in zip(q["topics"], e["topics"]))]
        if method == "eth_call":
            return self.call(params[0]["to"], params[0]["data"])
        if method == "eth_getTransactionByBlockNumberAndIndex":
            return view(self.txs[int(params[0], 16)][int(params[1], 16)])
        if method == "eth_getBlockByNumber":
            n = number(params[0])
            stamp = time.time() - self.age if params[0] == "latest" else 1_700_000_000 + n
            return {"number": hex(n), "timestamp": hex(int(stamp)),
                    "transactions": [view(t) for t in self.txs.get(n, [])]}
        if method == "eth_getTransactionReceipt":
            block, position, t = next((b, i, t) for b, txs in self.txs.items()
                                      for i, t in enumerate(txs) if t["hash"] == params[0])
            return {"status": hex(t["ok"]), "gasUsed": hex(21000), "effectiveGasPrice": hex(10**9),
                    "logs": [e for i, e in self.logs(block) if i == position]}
        n = number(params[1])
        if self.head - n > self.history[url]:
            raise m.RpcError("missing trie node")
        if method == "eth_getBalance":
            return hex(self.balance(params[0], n))
        if method == "eth_getTransactionCount":
            return hex(sum(t["sender"] == params[0] for b, txs in self.txs.items()
                           for t in txs if b <= n))
        raise AssertionError(method)

    def json(self, url, body, before=None):
        if before:
            before()
        batch = body if isinstance(body, list) else [body]
        self.calls += [(url, c["method"]) for c in batch]
        if url in self.down:
            raise m.SourceError("down")
        replies = []
        for c in batch:
            try:
                replies.append({"id": c["id"], "result": self.answer(url, c["method"], c["params"])})
            except m.RpcError as e:
                replies.append({"id": c["id"], "error": {"message": str(e)}})
        # 批量请求允许乱序返回
        return replies[::-1] if isinstance(body, list) else replies[0]


class Recorder(m.Notifier):
    def __init__(self, name="rec"):
        self.name, self.messages, self.broken = name, [], False

    def send(self, text):
        if self.broken:
            raise m.SourceError("notifier down")
        self.messages.append(text)


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        m.log.setLevel("CRITICAL")
        self.fake, self.rec = FakeChain(), Recorder()

    def build(self, **changes):
        settings = dict(
            database=Path(self.dir.name) / "t.db", poll_interval=30, utc_offset_hours=8,
            alert_after_seconds=600, chain_name="BSC", chain_id=56, confirmations=10,
            max_block_range=20, rescan_blocks=15, start_block=1, tx_url="https://t/{tx}",
            address_url="https://a/{address}", free=[FREE1, FREE2], free_logs=[FREE2], paid=PAID,
            paid_price=Decimal("0.00002"), paid_daily_limit=10000,
            native=m.Token("BNB", "", 18, Decimal("0.001"), True),
            tokens=[m.Token("USDT", USDT, 18, Decimal(1), True, Decimal(5000)),
                    m.Token("WBNB", WBNB, 18, Decimal("0.001"), True, Decimal(10))],
            v2_factory=V2, v3_factory=V3, v3_fees=[500], watched={ME: "我的钱包"},
            notifiers=[self.rec])
        monitor = m.Monitor(m.Config(**{**settings, **changes}), self.fake)
        self.addCleanup(monitor.store.db.close)
        return monitor

    @property
    def text(self):
        return "\n".join(self.rec.messages)


class LogTest(Base):
    """由别人发起、只能从日志里发现的代币转账。"""

    def test_in_out_and_self(self):
        cold = "0x" + "3" * 40
        self.fake.token(5, OTHER, ME, 2.5)
        self.fake.token(6, ME, OTHER, 1234.56789)
        self.fake.token(7, ME, cold, 3)
        self.assertTrue(self.build(watched={ME: "我的钱包", cold: "冷钱包"}).tick())
        self.assertIn(f"📥 转入 2.5 USDT（BSC）\n从: {OTHER}\n到: {ME}（我的钱包）", self.text)
        self.assertIn("📤 转出 1,234.5679 USDT", self.text)
        self.assertEqual(self.text.count("🔁 内部互转 3 USDT"), 1)

    def test_unrelated_zero_and_dust_ignored(self):
        self.fake.token(5, OTHER, ROUTER, 9)
        self.fake.token(5, ME, OTHER, 0, origin=OTHER)
        self.fake.token(5, OTHER, ME, 0.99)
        self.build().tick()
        self.assertEqual(self.rec.messages, [])

    def test_waits_for_confirmations(self):
        self.fake.token(91, OTHER, ME, 5)
        monitor = self.build()
        monitor.tick()
        self.assertEqual(self.rec.messages, [])
        self.fake.head = 101
        monitor.tick()
        self.assertEqual(self.text.count("转入"), 1)

    def test_first_run_skips_history_and_restart_resumes(self):
        self.fake.token(5, OTHER, ME, 5)
        self.build(start_block=None).tick()
        self.assertEqual(self.rec.messages, [])
        self.fake.token(150, OTHER, ME, 6)
        self.fake.head = 300
        self.build(start_block=None).tick()  # 新进程，同一个数据库
        self.assertEqual(self.text.count("转入"), 1)
        self.assertIn("转入 6 USDT", self.text)

    def test_same_tx_with_two_transfers_both_reported(self):
        self.fake.tx(5, OTHER, ROUTER, tokens=[(USDT, OTHER, ME, 5)] * 2)
        self.build().tick()
        self.assertEqual(self.text.count("转入 5 USDT"), 2)

    def test_silently_empty_logs_are_healed_by_rescan(self):
        self.fake.token(88, OTHER, ME, 5)
        self.fake.hidden = True  # 节点不报错，但漏返回数据
        monitor = self.build()
        self.assertTrue(monitor.tick())
        self.assertEqual(self.rec.messages, [])
        self.fake.hidden = False
        for self.fake.head in (102, 104):
            monitor.tick()
        self.assertEqual(self.text.count("转入"), 1)

    def test_range_too_large_is_split_and_many_addresses(self):
        self.fake.max_range = 3
        watched = {f"0x{i:040x}": str(i) for i in range(1, 251)}
        for i, address in enumerate(watched):
            self.fake.token(5 + i % 80, OTHER, address, 5)
        self.assertTrue(self.build(watched=watched).tick())
        self.assertEqual(self.text.count("转入"), 250)

    def test_more_pending_than_one_page(self):
        self.addCleanup(setattr, m, "PENDING_LIMIT", m.PENDING_LIMIT)
        m.PENDING_LIMIT = 4
        for b in range(5, 15):
            self.fake.tx(b, OTHER, ROUTER, tokens=[(USDT, ME, ROUTER, 10), (MEME, ROUTER, ME, 5),
                                                   (USDT, ROUTER, ME, 1)])
        self.build().tick()
        self.assertEqual(self.text.count("🟢 买入 5 MEME"), 10)
        self.assertEqual(self.text.count("花费: 9 USDT"), 10)


class TradeTest(Base):
    def run_after_baseline(self, **changes):
        monitor = self.build(start_block=None, **changes)
        monitor.tick()
        self.fake.head = 160
        self.assertTrue(monitor.tick())
        return monitor

    def test_buy_unknown_token_with_bnb(self):
        h = self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 1_000_000)])
        self.run_after_baseline()
        self.assertEqual(len(self.rec.messages), 1)
        self.assertEqual(self.text.count("\n\n"), 0)  # 只有一条，BNB 和代币合并在一起
        for part in ("🟢 买入 1,000,000 MEME（BSC）", f"钱包: {ME}（我的钱包）", "花费: 0.5 BNB",
                     "均价: 0.0000005 BNB", f"合约: {MEME}", f"https://t/{h}"):
            self.assertIn(part, self.text)

    def test_sell_for_bnb_after_approve_in_same_block(self):
        self.fake.tx(110, ME, MEME, call="0x095ea7b3")
        self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
        self.run_after_baseline()
        self.assertIn("🔴 卖出 200 MEME", self.text)
        self.assertIn("收到: 4 BNB\n均价: 0.02 BNB", self.text)
        self.assertNotIn("转入", self.text)

    def test_sell_for_usdt_and_swap_between_tokens(self):
        self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 200), (USDT, POOL, ME, 50)])
        self.fake.tx(120, ME, ROUTER, tokens=[(MEME, ME, POOL, 7), (SPAM, POOL, ME, 8)])
        self.fake.tx(130, ME, ROUTER, tokens=[(USDT, ME, POOL, 100), (WBNB, POOL, ME, 0.2)])
        self.run_after_baseline()
        self.assertIn("🔴 卖出 200 MEME", self.text)
        self.assertIn("收到: 50 USDT\n均价: 0.25 USDT", self.text)
        self.assertEqual(self.text.count("🔁 兑换"), 2)
        self.assertIn("付出: 100 USDT\n收到: 0.2 WBNB", self.text)

    def test_refund_is_netted(self):
        self.fake.tx(110, ME, ROUTER, 1, tokens=[(MEME, POOL, ME, 10)], internal=[(ME, 0.25)])
        self.run_after_baseline()
        self.assertIn("花费: 0.75 BNB", self.text)

    def test_own_trades_found_even_when_every_log_node_is_down(self):
        self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 10)])
        monitor = self.build(start_block=None, paid="", free_logs=["http://logs"])
        monitor.tick()
        self.fake.down, self.fake.head = {"http://logs"}, 160
        self.assertFalse(monitor.tick())
        self.assertIn("🟢 买入 10 MEME", self.text)
        self.fake.down, self.fake.head = set(), 170
        self.assertTrue(monitor.tick())
        self.assertEqual(self.text.count("买入"), 1)  # 日志补扫不会重复提醒

    def test_fresh_trades_wait_when_one_side_failed(self):
        self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
        monitor = self.build(start_block=None)
        monitor.tick()
        real, stamp = self.fake.answer, time.time() - 1_700_000_110
        self.fake.head = 160

        def broken(url, method, params):
            if method == "eth_getTransactionReceipt":
                raise m.SourceError("timeout")
            return real(url, method, params)

        self.fake.answer = broken
        self.addCleanup(setattr, m, "HOLD_SECONDS", m.HOLD_SECONDS)
        m.HOLD_SECONDS = stamp + 60  # 相当于这笔交易刚刚发生
        self.assertFalse(monitor.tick())
        self.assertEqual(self.rec.messages, [])
        self.fake.answer = real
        self.assertTrue(monitor.tick())
        self.assertIn("🔴 卖出 200 MEME", self.text)
        self.assertIn("收到: 4 BNB", self.text)


class SpamTest(Base):
    def test_airdrop_and_forged_outgoing_are_hidden_but_recorded(self):
        self.fake.token(5, OTHER, ME, 1000, token=SPAM)
        self.fake.token(6, ME, OTHER, 1000, token=SPAM, origin=OTHER)
        monitor = self.build()
        monitor.tick()
        self.assertEqual(self.rec.messages, [])
        rows = monitor.store.db.execute("SELECT symbol, visible FROM transfers").fetchall()
        self.assertEqual(rows, [("Claim·https·bad·site", 0)] * 2)
        self.assertEqual([row[:3] for row in monitor.store.hidden(0)],
                         [(SPAM, "Claim·https·bad·site", 2)])

    def test_trusted_token_without_liquidity_is_always_shown(self):
        monitor = self.build(tokens=[m.Token("STOCK", SPAM, 18)])
        self.fake.token(5, OTHER, ME, 3, token=SPAM)
        monitor.tick()
        self.assertIn("📥 转入 3 STOCK", self.text)

    def test_real_token_sent_by_others_is_shown(self):
        self.fake.token(5, OTHER, ME, 1000, token=MEME)
        self.build().tick()
        self.assertIn("📥 转入 1,000 MEME", self.text)
        self.assertIn(f"合约: {MEME}", self.text)

    def test_spam_cannot_disguise_a_real_transfer_as_a_trade(self):
        self.fake.tx(5, OTHER, ROUTER, tokens=[(USDT, OTHER, ME, 5), (SPAM, ME, OTHER, 9)])
        self.build().tick()
        self.assertIn("📥 转入 5 USDT", self.text)
        self.assertNotIn("SPAM", self.text)
        self.assertNotIn("卖出", self.text)

    def test_lookalike_symbol_is_flagged(self):
        self.fake.symbols[SPAM] = ("USDT", 18)
        self.fake.token(5, ME, OTHER, 7, token=SPAM)
        self.build().tick()
        self.assertIn("⚠️ 与 USDT 同名", self.text)

    def test_malformed_logs_and_broken_tokens_do_not_stop_scanning(self):
        h = self.fake.tx(5, ME, ROUTER, tokens=[(USDT, ME, OTHER, 5)])
        topic = lambda a: "0x" + m.word(a)
        self.fake.raw_logs[h] = [
            {"address": SPAM, "data": "0x", "topics": [m.TRANSFER_TOPIC, topic(ME), topic(OTHER)]},
            {"address": SPAM, "data": "0x" + "ff" * 32,
             "topics": [m.TRANSFER_TOPIC, topic(ME), topic(OTHER)]},
            {"address": SPAM, "data": "0x", "topics": [m.TRANSFER_TOPIC, topic(ME), topic(OTHER),
                                                      "0x" + m.word(1)]},
            {"address": SPAM, "data": "0x", "topics": []}]
        self.fake.symbols[SPAM] = ("X", None)
        self.assertTrue(self.build().tick())
        self.assertIn("📤 转出 5 USDT", self.text)
        self.assertIn("读不到精度", self.text)

    def test_odd_symbols(self):
        for raw, want in ((text_result("PEPE"), "PEPE"), ("0x" + b"MKR".hex().ljust(64, "0"), "MKR"),
                          (text_result("t.me/x\u202e\n"), "t·me·x"), ("0x", ""),
                          ("0x" + "ff" * 96, None)):
            got = m.decode_symbol(raw)
            self.assertLessEqual(len(got), 20)
            if want is not None:
                self.assertEqual(got, want)


class NativeTest(Base):
    def run_after_baseline(self, head=160, **changes):
        monitor = self.build(start_block=None, **changes)
        monitor.tick()
        self.assertEqual(self.rec.messages, [])
        self.fake.head = head
        self.assertTrue(monitor.tick())
        return monitor

    def test_plain_in_and_out(self):
        self.fake.tx(50, OTHER, ME, 9)  # 首次运行之前的历史，不提醒
        a = self.fake.tx(100, OTHER, ME, 2)
        b = self.fake.tx(133, ME, OTHER, 1.5)
        monitor = self.run_after_baseline()
        self.assertIn(f"转入 2 BNB（BSC）\n从: {OTHER}\n到: {ME}（我的钱包）", self.text)
        self.assertIn(f"https://t/{a}", self.text)
        self.assertIn("转出 1.5 BNB", self.text)
        self.assertIn(f"https://t/{b}", self.text)
        self.assertNotIn("合约内部转账", self.text)
        before = len(self.rec.messages)
        monitor.tick()
        self.assertEqual(len(self.rec.messages), before)

    def test_in_and_out_that_cancel_exactly_are_not_missed(self):
        self.fake.tx(110, OTHER, ME, 3)
        self.fake.tx(120, ME, OTHER, Decimal(3) - Decimal(GAS) / BNB)
        self.run_after_baseline()
        self.assertEqual((self.text.count("转入"), self.text.count("转出")), (1, 1))

    def test_swap_to_bnb_is_internal_and_linked_to_own_tx(self):
        h = self.fake.tx(110, ME, ROUTER, 0, internal=[(ME, 4)])
        self.run_after_baseline()
        self.assertIn(f"转入 4 BNB（BSC）\n从: 合约内部转账", self.text)
        self.assertIn(f"https://t/{h}", self.text)

    def test_two_calls_in_same_block_links_to_the_one_unwrapping_bnb(self):
        self.fake.tx(110, ME, ROUTER, topics=["0xother"])
        h = self.fake.tx(110, ME, ROUTER, internal=[(ME, 4)],
                         topics=[m.WITHDRAWAL_TOPIC])
        self.run_after_baseline()
        self.assertEqual(self.text.count("转入 4 BNB"), 1)
        self.assertIn(f"https://t/{h}", self.text)

    def test_internal_from_strangers_tx_links_to_address(self):
        self.fake.tx(110, OTHER, ROUTER, 0, internal=[(ME, 4)])
        self.run_after_baseline()
        self.assertIn("转入 4 BNB", self.text)
        self.assertIn(f"https://a/{ME}", self.text)

    def test_gas_only_failed_and_dust_are_silent(self):
        self.fake.tx(110, ME, ROUTER)
        self.fake.tx(111, ME, OTHER, 5, ok=False)
        self.fake.tx(112, OTHER, ME, 5, ok=False)
        self.fake.tx(113, OTHER, ME, 0.0001)
        self.run_after_baseline()
        self.assertEqual(self.rec.messages, [])

    def test_transfer_between_watched_reported_once(self):
        cold = "0x" + "3" * 40
        self.fake.tx(110, ME, cold, 2)
        self.run_after_baseline(watched={ME: "我的钱包", cold: "冷钱包"})
        self.assertEqual(self.text.count("🔁 内部互转 2 BNB"), 1)
        self.assertEqual(self.text.count("BNB"), 1)

    def test_pruned_history_uses_paid_node_then_falls_back_to_summary(self):
        self.fake.history.update({FREE1: 100, FREE2: 100})
        self.fake.tx(500, OTHER, ME, 2)
        self.run_after_baseline(head=5000)
        self.assertIn(f"从: {OTHER}", self.text)
        self.rec.messages.clear()
        self.fake.tx(6000, OTHER, ME, 7)
        self.fake.head, self.fake.history[PAID] = 9000, 100
        monitor = self.build(start_block=None)
        self.assertTrue(monitor.tick())
        self.assertIn("净变动", self.text)
        self.assertIn("7 BNB", self.text)

    def test_locating_many_addresses_shares_requests(self):
        watched = {f"0x{i:040x}": str(i) for i in range(1, 21)}
        for i, address in enumerate(watched):
            self.fake.tx(110 + i, OTHER, address, 2)
        monitor = self.build(start_block=None, watched=watched)
        monitor.tick()
        sent, real = [], self.fake.json
        self.fake.json = lambda *a: sent.append(1) or real(*a)
        self.fake.head = 160
        self.assertTrue(monitor.tick())
        self.assertEqual(self.text.count("转入 2 BNB"), 20)
        self.assertLess(len(sent), 60)  # 区块和回执各 20 次，其余不超过 20 次

    def test_too_many_changes_reports_summary_for_that_address_only(self):
        cold = "0x" + "3" * 40
        for n in range(100, 150):
            self.fake.tx(n, OTHER, ME, 1)
        self.fake.tx(120, OTHER, cold, 3)
        self.addCleanup(setattr, m, "MAX_LOCATE_STEPS", m.MAX_LOCATE_STEPS)
        m.MAX_LOCATE_STEPS = 20
        self.run_after_baseline(watched={ME: "我的钱包", cold: "冷钱包"})
        self.assertRegex(self.text, r"净变动.* 50 BNB")
        self.assertIn("转入 3 BNB", self.text)

    def test_one_bad_address_does_not_block_others_or_advance(self):
        cold = "0x" + "3" * 40
        monitor = self.build(start_block=None, watched={ME: "我的钱包", cold: "冷钱包"})
        monitor.tick()
        self.fake.tx(110, OTHER, ME, 2)
        self.fake.tx(115, OTHER, cold, 3)
        self.fake.head = 160
        real = self.fake.answer

        def broken(url, method, params):
            if method == "eth_getBlockByNumber" and params[0] == hex(110):
                raise m.SourceError("timeout")
            return real(url, method, params)

        self.fake.answer = broken
        self.assertFalse(monitor.tick())
        self.assertIn("3 BNB", self.text)
        self.assertNotIn("2 BNB", self.text)
        self.fake.answer = real
        self.assertTrue(monitor.tick())
        self.assertEqual((self.text.count("2 BNB"), self.text.count("3 BNB")), (1, 1))


class NodeTest(Base):
    def test_paid_node_only_serves_token_logs(self):
        self.fake.tx(110, OTHER, ME, 2)
        monitor = self.build()
        monitor.tick()
        self.fake.head = 160
        monitor.tick()
        self.assertEqual({method for url, method in self.fake.calls if url == PAID}, {"eth_getLogs"})
        self.assertEqual(monitor.store.usage(), sum(url == PAID for url, _ in self.fake.calls))

    def test_free_node_failover(self):
        self.fake.down = {FREE1}
        self.assertTrue(self.build().tick())

    def test_paid_down_falls_back_and_alerts_once(self):
        self.fake.token(5, OTHER, ME, 5)
        self.fake.down = {PAID}
        monitor = self.build(alert_after_seconds=0)
        self.assertTrue(monitor.tick())
        self.fake.head = 101
        monitor.tick()
        self.assertEqual(self.text.count("转入 5 USDT"), 1)
        self.assertEqual(self.text.count("监控异常：付费节点"), 1)
        self.fake.down, self.fake.head = set(), 102
        monitor.tick()
        self.assertEqual(self.text.count("监控恢复：付费节点"), 1)

    def test_daily_limit_stops_paid_calls(self):
        monitor = self.build(paid_daily_limit=4)
        for head in range(100, 110):
            self.fake.head = head
            self.assertTrue(monitor.tick())
        self.assertLessEqual(monitor.store.usage(), 5)
        self.assertEqual(self.text.count("已达上限"), 1)

    def test_stuck_node_is_detected(self):
        self.fake.age = 500
        self.assertFalse(self.build(alert_after_seconds=0).tick())
        self.assertIn("监控异常：读取最新区块", self.text)


class DeliveryTest(Base):
    def test_failed_notification_is_retried_per_channel(self):
        good, bad = Recorder("good"), Recorder("bad")
        bad.broken = True
        self.fake.token(5, OTHER, ME, 5)
        monitor = self.build(notifiers=[good, bad])
        monitor.tick()
        bad.broken = False
        monitor.tick()
        monitor.tick()
        self.assertEqual((len(good.messages), len(bad.messages)), (1, 1))

    def test_messages_stay_under_telegram_limit(self):
        self.fake.tx(5, OTHER, ROUTER, tokens=[(USDT, OTHER, ME, 5)] * 60)
        self.build().tick()
        self.assertGreater(len(self.rec.messages), 1)
        self.assertLessEqual(max(map(len, self.rec.messages)), 4096)
        self.assertEqual(self.text.count("转入"), 60)


class ConfigTest(Base):
    def load(self, *replacements):
        text = EXAMPLE.read_text(encoding="utf-8")
        for old, new in replacements:
            self.assertIn(old, text)
            text = text.replace(old, new)
        path = Path(self.dir.name) / "c.toml"
        path.write_text(text, encoding="utf-8")
        return m.load_config(path)

    def test_example_loads_and_cost_estimate(self):
        config = self.load()
        self.assertEqual({t.decimals for t in config.tokens}, {18})
        self.assertEqual(m.daily_paid_requests(config), 0)
        config.paid = PAID
        self.assertEqual(m.daily_paid_requests(config), 5760)

    def test_database_from_old_version_is_rejected(self):
        path = Path(self.dir.name) / "old.db"
        db = sqlite3.connect(path)
        db.execute("CREATE TABLE transfers (id INTEGER)")
        db.close()
        with self.assertRaisesRegex(m.ConfigError, "旧版本"):
            m.Store(path)

    def test_bad_values_are_rejected(self):
        for old, new, message in (
                ('# paid = "${ANKR_RPC_URL}"', 'paid = "${NOT_SET_VAR}"', "NOT_SET_VAR"),
                ("0x8894E0a0c962CB723c1976a4421c95949bE2D4E3", "0x8894", "无效的地址"),
                ("poll_interval = 30", "poll_interval = 0", "poll_interval")):
            with self.assertRaisesRegex(m.ConfigError, message):
                self.load((old, new))


class HttpTest(unittest.TestCase):
    """用真实的本地 HTTP 服务验证重试、密钥保护和 Telegram 请求格式。"""

    def setUp(self):
        test = self
        self.requests, self.replies = [], []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                test.requests.append((self.path, json.loads(body)))
                code, reply = test.replies.pop(0)
                self.send_response(code)
                self.end_headers()
                self.wfile.write(json.dumps(reply).encode())

            def log_message(self, *_):
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01},
                         daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.http = m.Http(attempts=3, backoff=0.001)

    def test_retry_counts_every_attempt_then_gives_up(self):
        attempts = []
        self.replies = [(429, {}), (503, {}), (200, {"ok": 1})]
        self.assertEqual(self.http.json(self.url, {}, lambda: attempts.append(1)), {"ok": 1})
        self.assertEqual(len(attempts), 3)
        self.replies = [(500, {})] * 3
        with self.assertRaises(m.SourceError):
            self.http.json(self.url, {})

    def test_key_never_appears_in_errors(self):
        self.replies = [(401, {})]
        for url in (self.url + "/SECRETKEY", "http://127.0.0.1:1/SECRETKEY",
                    "http://127.0.0.1:1/SECRET KEY"):
            with self.assertRaises(m.SourceError) as caught:
                self.http.json(url, {})
            self.assertNotIn("SECRET", str(caught.exception))

    def test_telegram(self):
        self.replies = [(200, {"ok": True}), (200, {"ok": False})]
        bot = m.Telegram({"type": "telegram", "token": "T", "chat_id": "42", "api_base": self.url},
                         self.http)
        bot.send("你好")
        path, body = self.requests[0]
        self.assertEqual((path, body["chat_id"], body["text"]), ("/botT/sendMessage", "42", "你好"))
        with self.assertRaises(m.SourceError):
            bot.send("hi")


if __name__ == "__main__":
    unittest.main()
