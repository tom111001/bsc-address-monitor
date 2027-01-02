"""运行: python3 -m unittest -v   （不访问外网）"""
import contextlib
import decimal
import io
import json
import os
import re
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

import monitor as m

ME, OTHER, ROUTER = ("0x" + c * 40 for c in "12c")
USDT = "0x" + "aa" * 20
FREE1, FREE2, PAID = "http://free1", "http://free2", "http://paid"
BNB = 10**18
GAS = 21000 * 10**9
DEPOSIT_TOPIC = "0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c"
EXAMPLE = Path(__file__).with_name("config.example.toml")
CHAINS = Path(__file__).with_name("chains")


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
        self.age, self.final_lag = 0, 10
        self.fail = lambda url, method, params: None  # 返回异常即注入故障，见 json()
        self.blind = set()       # 这些节点查日志时不报错，只返回空列表
        self.range_error, self.refused = "range too large", []
        self.revert = m.RpcError("execution reverted")
        self.log_time = self.gas_price = True  # 日志是否带时间，回执是否带实际 Gas 价格
        self.asked, self.posts = [], []        # 每个查询 (节点, 方法, 参数)；每次 HTTP 请求的查询列表
        self.lock = threading.RLock()
        self.symbols = {USDT: ("USDT", 18), WBNB: ("WBNB", 18), MEME: ("MEME", 9),
                        SPAM: ("Claim https://bad.site", 18)}
        self.liquid = {MEME}
        # {(工厂, 代币, 计价币): 池子}、{(代币, 池子): 原始余额}、{V3 池子: sqrtPriceX96}
        self.pools, self.holdings, self.slots = {}, {}, {}
        self.raw_logs = {}   # 交易哈希 -> 附加的原始日志

    def tx(self, block, sender, to, value=0, ok=True, internal=(), tokens=(), topics=(),
           call="0xabcdef01", wraps=()):
        """internal: [(地址, BNB 变化)]，模拟合约内部转账。
        tokens: [(代币, 转出方, 转入方, 数量)]。
        wraps: [(DEPOSIT_TOPIC 或 WITHDRAWAL_TOPIC, 地址, 数量)]，WBNB 合约的包装和解包事件。"""
        with self.lock:
            h = f"0x{block}-{len(self.txs.get(block, []))}"
            self.txs.setdefault(block, []).append(dict(
                hash=h, sender=sender, to=to, value=int(Decimal(str(value)) * BNB), ok=ok,
                internal=internal, tokens=tokens, topics=topics, call=call, wraps=wraps))
            return h

    def token(self, block, sender, recipient, amount, token=USDT, origin=None):
        return self.tx(block, origin or sender, token, tokens=[(token, sender, recipient, amount)])

    def logs(self, block):
        """返回 [(交易位置, 日志)]，日志序号在整个区块内递增。"""
        found = []
        for position, t in enumerate(self.txs.get(block, []) if not self.hidden else ()):
            entries = [{"topics": [topic], "data": "0x", "address": ROUTER} for topic in t["topics"]]
            entries += [{"address": WBNB, "topics": [topic, "0x" + m.word(who)],
                         "data": "0x" + m.word(int(Decimal(str(amount)) * BNB))}
                        for topic, who, amount in t["wraps"]]
            for token, sender, recipient, amount in t["tokens"]:
                with decimal.localcontext() as context:
                    context.prec = 100
                    raw = int(Decimal(str(amount)) * 10 ** (self.symbols[token][1] or 0))
                entries.append({"address": token, "data": "0x" + m.word(raw), "topics": [
                    m.TRANSFER_TOPIC, "0x" + m.word(sender), "0x" + m.word(recipient)]})
            for entry in (entries + self.raw_logs.get(t["hash"], [])) if t["ok"] else ():
                found.append((position, {
                    **entry, "blockNumber": hex(block), "logIndex": hex(len(found)),
                    "transactionIndex": hex(position), "transactionHash": t["hash"],
                    "removed": False,
                    **({"blockTimestamp": hex(1_700_000_000 + block)} if self.log_time else {})}))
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
        if to in (V2, V3) and self.pools:
            pair = tuple("0x" + arg[-40:] for arg in args[:2])
            return "0x" + m.word(self.pools.get((to, *pair), 0))
        if to in self.slots:
            return "0x" + m.word(self.slots[to]) + m.word(0) * 6
        if to in self.pools.values():  # V2 池子没有 slot0
            raise self.revert
        if to in (V2, V3):
            hit = to == V2 and "0x" + args[0][-40:] in self.liquid
            return "0x" + m.word(POOL if hit else 0)
        if selector == m.BALANCE_OF:
            return "0x" + m.word(self.holdings.get((to, "0x" + args[0][-40:]), 10**6 * BNB))
        symbol, decimals = self.symbols[to]
        if decimals is None:
            raise self.revert
        return "0x" + m.word(decimals) if selector == m.DECIMALS_CALL else text_result(symbol)

    def multicall(self, url, data, block):
        """按 Multicall3 的 ABI 逐个执行，被回滚的记为失败。"""
        raw, results = bytes.fromhex(data[10:]), []
        at = lambda i: int.from_bytes(raw[i:i + 32], "big")
        assert data[:10] == m.AGGREGATE and at(0) == 32
        for i in range(at(32)):
            item = 64 + at(64 + 32 * i)
            body = item + at(item + 64)
            to = "0x" + raw[item + 12:item + 32].hex()
            call = "0x" + raw[body + 32:body + 32 + at(body)].hex()
            self.asked.append((url, "eth_call", [{"to": to, "data": call}, "latest"]))
            try:
                results.append((1, m.word(self.balance("0x" + call[-40:], block)) if to == m.MULTICALL
                                else self.call(to, call)[2:]))
            except m.RpcError:
                results.append((0, ""))
        heads, tails = "", ""
        for ok, value in results:
            heads += m.word(32 * len(results) + len(tails) // 2)
            tails += (m.word(ok) + m.word(64) + m.word(len(value) // 2)
                      + value + "0" * (-len(value) % 64))
        return "0x" + m.word(32) + m.word(len(results)) + heads + tails

    def answer(self, url, method, params):
        number = lambda x: (self.head if x == "latest" else
                            self.head - self.final_lag if x == "finalized" else int(x, 16))
        view = lambda t: {"hash": t["hash"], "from": t["sender"], "to": t["to"],
                          "value": hex(t["value"]), "input": t["call"], "gasPrice": hex(10**9)}
        if method == "eth_chainId":
            return hex(56)
        if method == "eth_blockNumber":
            return hex(self.head)
        if method == "eth_getCode":
            return "0x"
        if method == "eth_getLogs":
            q = params[0]
            first, last = int(q["fromBlock"], 16), int(q["toBlock"], 16)
            if last - first + 1 > self.max_range:
                self.refused.append(url)
                raise m.RpcError(self.range_error)
            if url in self.blind:
                return []
            return [e for b in sorted(self.txs) if first <= b <= last for _, e in self.logs(b)
                    if len(e["topics"]) >= len(q["topics"]) and e["address"] == q.get("address", e["address"])
                    and all(want is None or have in ([want] if isinstance(want, str) else want)
                            for want, have in zip(q["topics"], e["topics"]))]
        if method == "eth_call":
            to, data = params[0]["to"], params[0]["data"]
            block = number(params[1])
            if self.head - block > self.history[url]:
                raise m.RpcError("missing trie node")
            return self.multicall(url, data, block) if to == m.MULTICALL else self.call(to, data)
        if method == "eth_getTransactionByBlockNumberAndIndex":
            return view(self.txs[int(params[0], 16)][int(params[1], 16)])
        if method == "eth_getBlockByNumber":
            n = number(params[0])
            stamp = (time.time() - self.age if params[0] in ("latest", "finalized") else
                     1_700_000_000 + n)
            return {"number": hex(n), "timestamp": hex(int(stamp)),
                    "transactions": [view(t) for t in self.txs.get(n, [])]}
        if method == "eth_getTransactionReceipt":
            block, position, t = next((b, i, t) for b, txs in self.txs.items()
                                      for i, t in enumerate(txs) if t["hash"] == params[0])
            return {"status": hex(t["ok"]), "blockNumber": hex(block), "gasUsed": hex(21000),
                    **({"effectiveGasPrice": hex(10**9)} if self.gas_price else {}),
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
        with self.lock:
            self.calls += [(url, c["method"]) for c in batch]
            self.asked += [(url, c["method"], c["params"]) for c in batch]
            self.posts.append([(c["method"], c["params"]) for c in batch])
            if url in self.down:
                raise m.SourceError("down")
            replies = []
            for c in batch:
                try:
                    if error := self.fail(url, c["method"], c["params"]):
                        raise error  # RpcError 变成 JSON-RPC 错误，其余 SourceError 让整个请求失败
                    result = {"result": self.answer(url, c["method"], c["params"])}
                except m.RpcError as e:
                    code = {"code": e.code} if hasattr(e, "code") else {}
                    result = {"error": {**code, "message": str(e)}}
                replies.append({"id": c["id"], **result})
        # 批量请求允许乱序返回
        return replies[::-1] if isinstance(body, list) else replies[0]

    def count(self, method, url=None):
        with self.lock:
            return sum(name == method and url in (None, u) for u, name in self.calls)


class Recorder(m.Notifier):
    def __init__(self, name="rec"):
        self.name, self.messages, self.broken = name, [], False
        self.sent, self.gate = threading.Event(), threading.Event()
        self.gate.set()  # 清除后 send 会一直等待，模拟很慢的通知渠道

    def send(self, text):
        self.gate.wait(10)
        if self.broken:
            raise m.SourceError("notifier down")
        self.messages.append(text)
        self.sent.set()


def failing(error, method, *urls, when=lambda params: True):
    """只让指定节点的指定方法失败。"""
    return lambda url, name, params: (
        error if name == method and url in urls and when(params) else None)


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        m.log.setLevel("CRITICAL")
        self.fake, self.rec = FakeChain(), Recorder()

    def build(self, **changes):
        settings = dict(
            database=Path(self.dir.name) / "t.db", poll_interval=30, fast_interval=1,
            log_interval=5, utc_offset_hours=8,
            alert_after_seconds=600, chain_name="BSC", chain_id=56, confirmations=10,
            max_block_range=20, rescan_blocks=15, start_block=1, tx_url="https://t/{tx}",
            address_url="https://a/{address}", free=[FREE1, FREE2], free_logs=[FREE2], paid=PAID,
            paid_price=Decimal("0.00002"), paid_daily_limit=10000,
            native=m.Token("BNB", "", 18, Decimal("0.001"), True),
            tokens=[m.Token("USDT", USDT, 18, Decimal(1), True, Decimal(5000)),
                    m.Token("WBNB", WBNB, 18, Decimal("0.001"), True, Decimal(10))],
            pools=[(V2, m.GET_PAIR, [None]), (V3, m.GET_POOL, [500])], watched={ME: "我的钱包"}, contacts={},
            notifiers=[self.rec])
        monitor = m.Monitor(m.Config(**{**settings, **changes}), self.fake)
        self.addCleanup(monitor.store.db.close)
        return monitor

    def start(self, head=160, **changes):
        """建立起点后把链推进到 head，返回还没有扫描新区块的 monitor。"""
        monitor = self.build(start_block=None, **changes)
        self.assertTrue(monitor.tick())
        self.assertEqual(self.rec.messages, [])
        self.fake.head = head
        return monitor

    def again(self, name):
        """同一个测试里换一条全新的链、通知渠道和数据库，返回数据库路径。"""
        self.fake, self.rec = FakeChain(), Recorder()
        return Path(self.dir.name) / f"{name}.db"

    @property
    def text(self):
        """所有消息的原文，带 HTML 标记，用来检查链接。"""
        return "\n\n".join(self.rec.messages)

    @property
    def plain(self):
        return m.plain(self.text)

    @property
    def events(self):
        """每条提醒的要点，例如 "转入 2 BNB"、"买入 0.5 BNB → 10 MEME"。告警等其他消息不算。"""
        found = []
        for card in self.plain.split("\n\n"):
            lines = card.split("\n")
            if len(lines) > 3 and (action := re.fullmatch(r"\S+ (\S+) · \S+", lines[1])):
                found.append(f"{action[1]} {lines[2].split('  ≈ ')[0]}"
                             + ("（净变动）" if "净变动" in card else ""))
        return found


class LogTest(Base):
    """由别人发起、只能从日志里发现的代币转账。"""

    def test_in_out_and_self(self):
        cold = "0x" + "3" * 40
        self.fake.token(5, OTHER, ME, 2.5)
        self.fake.token(6, ME, OTHER, 1234.56789)
        self.fake.token(7, ME, cold, 3)
        self.assertTrue(self.build(watched={ME: "我的钱包", cold: "冷钱包"}).tick())
        self.assertEqual(self.events, ["转入 2.5 USDT", "转出 1,234.5679 USDT", "内部互转 3 USDT"])
        self.assertIn(f"我的钱包  {m.brief(ME)}\n🔵 转入 · BSC\n2.5 USDT  ≈ $2.50\n"
                      f"付款方 {m.brief(OTHER)}\n", self.plain)
        self.assertIn(f"收款方 冷钱包 {m.brief(cold)}", self.plain)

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
        self.assertEqual(self.events, ["转入 5 USDT"])

    def test_first_run_skips_history_and_restart_resumes(self):
        self.fake.token(5, OTHER, ME, 5)
        self.build(start_block=None).tick()
        self.assertEqual(self.rec.messages, [])
        self.fake.token(150, OTHER, ME, 6)
        self.fake.head = 300
        self.build(start_block=None).tick()  # 新进程，同一个数据库
        self.assertEqual(self.events, ["转入 6 USDT"])

    def test_same_tx_with_two_transfers_both_reported(self):
        self.fake.tx(5, OTHER, ROUTER, tokens=[(USDT, OTHER, ME, 5)] * 2)
        self.build().tick()
        self.assertEqual(self.events, ["转入 5 USDT"] * 2)

    def test_silently_empty_logs_are_healed_by_rescan(self):
        self.fake.token(88, OTHER, ME, 5)
        self.fake.hidden = True  # 节点不报错，但漏返回数据
        monitor = self.build()
        self.assertTrue(monitor.tick())
        self.assertEqual(self.rec.messages, [])
        self.fake.hidden = False
        for self.fake.head in (102, 104):
            monitor.tick()
        self.assertEqual(self.events, ["转入 5 USDT"])

    def test_range_too_large_is_split_and_many_addresses(self):
        self.fake.max_range = 3
        watched = {f"0x{i:040x}": str(i) for i in range(1, 251)}
        for i, address in enumerate(watched):
            self.fake.token(5 + i % 80, OTHER, address, 5)
        self.assertTrue(self.build(watched=watched).tick())
        self.assertEqual(self.events, ["转入 5 USDT"] * 250)

    def test_more_pending_than_one_page(self):
        self.addCleanup(setattr, m, "PENDING_LIMIT", m.PENDING_LIMIT)
        m.PENDING_LIMIT = 4
        for b in range(5, 15):
            self.fake.tx(b, OTHER, ROUTER, tokens=[(USDT, ME, ROUTER, 10), (MEME, ROUTER, ME, 5),
                                                   (USDT, ROUTER, ME, 1)])
        self.build().tick()
        self.assertEqual(self.events, ["买入 9 USDT → 5 MEME"] * 10)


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
        self.assertEqual(self.events, ["买入 0.5 BNB → 1,000,000 MEME"])  # BNB 和代币合并在一起
        for part in ("🟢 买入 · BSC", f"我的钱包  {m.brief(ME)}", "均价 0.0000005 BNB", f"合约 {MEME}"):
            self.assertIn(part, self.plain)
        self.assertIn(f"https://t/{h}", self.text)

    def test_sell_for_bnb_after_approve_in_same_block(self):
        self.fake.tx(110, ME, MEME, call="0x095ea7b3")
        self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
        self.run_after_baseline()
        self.assertEqual(self.events, ["卖出 200 MEME → 4 BNB"])
        self.assertIn("🔴", self.text)
        self.assertIn("均价 0.02 BNB", self.text)

    def test_sell_for_usdt_and_swap_between_tokens(self):
        self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 200), (USDT, POOL, ME, 50)])
        self.fake.tx(120, ME, ROUTER, tokens=[(MEME, ME, POOL, 7), (SPAM, POOL, ME, 8)])
        self.fake.tx(130, ME, ROUTER, tokens=[(USDT, ME, POOL, 100), (WBNB, POOL, ME, 0.2)])
        self.run_after_baseline()
        # USDT 换主币算买入主币
        self.assertEqual(self.events, ["卖出 200 MEME → 50 USDT", "兑换 7 MEME → 8 Claim·https·bad·site",
                                       "买入 100 USDT → 0.2 WBNB"])
        self.assertIn("50 USDT  ≈ $50\n均价 $0.25\n", self.plain)

    def test_refund_is_netted(self):
        self.fake.tx(110, ME, ROUTER, 1, tokens=[(MEME, POOL, ME, 10)], internal=[(ME, 0.25)])
        self.run_after_baseline()
        self.assertEqual(self.events, ["买入 0.75 BNB → 10 MEME"])

    def test_own_trades_found_even_when_every_log_node_is_down(self):
        self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 10)])
        monitor = self.build(start_block=None, paid="", free_logs=["http://logs"])
        monitor.tick()
        self.fake.down, self.fake.head = {"http://logs"}, 160
        self.assertFalse(monitor.tick())
        self.assertEqual(self.events, ["买入 0.5 BNB → 10 MEME"])
        self.fake.down, self.fake.head = set(), 170
        self.assertTrue(monitor.tick())
        self.assertEqual(len(self.events), 1)  # 日志补扫不会重复提醒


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
        self.assertEqual(self.events, ["转入 3 STOCK"])

    def test_real_token_sent_by_others_is_shown(self):
        self.fake.token(5, OTHER, ME, 1000, token=MEME)
        self.build().tick()
        self.assertEqual(self.events, ["转入 1,000 MEME"])
        self.assertIn(f"合约 {MEME}", self.plain)

    def test_spam_cannot_disguise_a_real_transfer_as_a_trade(self):
        self.fake.tx(5, OTHER, ROUTER, tokens=[(USDT, OTHER, ME, 5), (SPAM, ME, OTHER, 9)])
        self.build().tick()
        self.assertEqual(self.events, ["转入 5 USDT"])
        self.assertNotIn("Claim", self.text)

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
        self.assertIn("转出 5 USDT", self.events)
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
        self.assertEqual(self.events, ["转入 2 BNB", "转出 1.5 BNB"])
        self.assertIn(f"付款方 {m.brief(OTHER)}", self.plain)
        self.assertIn(f"收款方 {m.brief(OTHER)}", self.plain)
        self.assertIn(f"https://t/{a}", self.text)
        self.assertIn(f"https://t/{b}", self.text)
        self.assertNotIn("合约内部转账", self.text)
        before = len(self.rec.messages)
        monitor.tick()
        self.assertEqual(len(self.rec.messages), before)

    def test_in_and_out_that_cancel_exactly_are_not_missed(self):
        self.fake.tx(110, OTHER, ME, 3)
        self.fake.tx(120, ME, OTHER, Decimal(3) - Decimal(GAS) / BNB)
        monitor = self.run_after_baseline()
        self.assertEqual(self.rec.messages, [])  # 余额没变，等核对交易序号时发现
        monitor._nonce_due, self.fake.head = 0, 170
        self.assertTrue(monitor.tick())
        self.assertEqual([event.split()[0] for event in self.events], ["转入", "转出"])

    def test_quiet_round_needs_two_requests_for_any_number_of_addresses(self):
        watched = {f"0x{i:040x}": str(i) for i in range(1, 151)}
        monitor = self.start(watched=watched, paid="")
        before = len(self.fake.posts)
        self.assertTrue(monitor.wallet_round())
        self.assertEqual(len(self.fake.posts) - before, 2)  # 最新区块一次，全部余额一次
        self.assertTrue(monitor.wallet_round())
        self.assertEqual(len(self.fake.posts) - before, 3)  # 没有新区块就不再查余额

    def test_swap_to_bnb_is_internal_and_linked_to_own_tx(self):
        h = self.fake.tx(110, ME, ROUTER, 0, internal=[(ME, 4)])
        self.run_after_baseline()
        self.assertEqual(self.events, ["转入 4 BNB"])
        self.assertIn("付款方 合约内部转账", self.text)
        self.assertIn(f"https://t/{h}", self.text)

    def test_two_calls_in_same_block_links_to_the_one_unwrapping_bnb(self):
        self.fake.tx(110, ME, ROUTER, topics=["0xother"])
        h = self.fake.tx(110, ME, ROUTER, internal=[(ME, 4)])
        self.fake.raw_logs[h] = [{"address": WBNB, "data": "0x" + m.word(4 * BNB),
                                  "topics": [m.WITHDRAWAL_TOPIC, "0x" + m.word(ROUTER)]}]
        self.run_after_baseline()
        self.assertEqual(self.events, ["转入 4 BNB"])
        self.assertIn(f"https://t/{h}", self.text)

    def test_internal_from_strangers_tx_links_to_address(self):
        self.fake.tx(110, OTHER, ROUTER, 0, internal=[(ME, 4)])
        self.run_after_baseline()
        self.assertEqual(self.events, ["转入 4 BNB"])
        self.assertIn(f'<a href="https://a/{ME}">查看明细</a>', self.text)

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
        self.assertEqual(self.events, ["内部互转 2 BNB"])
        self.assertEqual(self.text.count("BNB"), 1)

    def test_pruned_history_uses_paid_node_then_falls_back_to_summary(self):
        self.fake.history.update({FREE1: 100, FREE2: 100})
        self.fake.tx(500, OTHER, ME, 2)
        self.run_after_baseline(head=5000)
        self.assertIn(f"付款方 {m.brief(OTHER)}", self.plain)
        self.rec.messages.clear()
        self.fake.tx(6000, OTHER, ME, 7)
        self.fake.head, self.fake.history[PAID] = 9000, 100
        monitor = self.build(start_block=None)
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转入 7 BNB（净变动）"])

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
        self.assertEqual(self.events, ["转入 2 BNB"] * 20)
        self.assertLess(len(sent), 60)  # 区块和回执各 20 次，其余不超过 20 次

    def test_too_many_changes_reports_summary_for_that_address_only(self):
        cold = "0x" + "3" * 40
        for n in range(100, 150):
            self.fake.tx(n, OTHER, ME, 1)
        self.fake.tx(120, OTHER, cold, 3)
        self.addCleanup(setattr, m, "MAX_LOCATE_STEPS", m.MAX_LOCATE_STEPS)
        m.MAX_LOCATE_STEPS = 20
        self.run_after_baseline(watched={ME: "我的钱包", cold: "冷钱包"})
        self.assertCountEqual(self.events, ["转入 50 BNB（净变动）", "转入 3 BNB"])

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
        self.assertEqual(self.events, ["转入 3 BNB"])
        self.fake.answer = real
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转入 3 BNB", "转入 2 BNB"])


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
        self.assertEqual(self.events, ["转入 5 USDT"])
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
        self.assertIn("监控异常：代币日志扫描", self.text)
        self.assertIn("监控异常：钱包扫描", self.text)

    def test_finalized_block_is_used_and_a_stall_falls_back_to_confirmations(self):
        monitor = self.build(watched={ME: "我的钱包"})
        self.fake.final_lag = 2
        self.assertEqual(monitor.chain.confirmed_head(), 98)
        self.fake.final_lag = 500
        self.assertEqual(monitor.chain.confirmed_head(), 90)

    def test_paid_node_catches_up_what_free_nodes_silently_missed(self):
        monitor = self.start()
        self.fake.token(110, OTHER, ME, 5)
        self.fake.blind, self.fake.down = {FREE2}, {PAID}
        for self.fake.head in (160, 400):  # 第二轮时已经超出免费节点的重扫范围
            monitor.tick()
        self.assertEqual(self.rec.messages, [])
        self.fake.down = set()
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转入 5 USDT"])


class OutageTest(Base):
    """长时间停机后的补扫：临时故障必须保留进度，只有历史确实查不到才降级为净变动。"""

    PRUNED = m.RpcError("missing trie node abc (path ) state 0xabc is not available")
    ARCHIVE = m.SourceError('free2 HTTP 403: {"jsonrpc":"2.0","error":{"code":-32602,'
                            '"message":"Archive requests require a personal token"}}')

    @staticmethod
    def historical(method, params):
        return method == "eth_getBalance" and int(params[1], 16) < 4900

    def outage(self, name, errors, paid=""):
        """停机 4900 个区块，期间转入又转出 5 BNB，净变动几乎为零。errors: {节点: 查历史时的错误}"""
        monitor = self.start(database=self.again(name), head=5000, paid=paid)
        self.fake.tx(500, OTHER, ME, 5)
        self.fake.tx(600, ME, OTHER, 5)
        self.fake.fail = lambda url, method, params: (
            errors.get(url) if self.historical(method, params) else None)
        return monitor

    def test_transient_errors_keep_the_cursor_and_lose_nothing(self):
        timeout = m.SourceError("free1 请求失败: TimeoutError: timed out")
        for name, errors, paid in (
                ("timeout", {FREE1: timeout, FREE2: timeout}, ""),
                ("502", {FREE1: m.SourceError("HTTP 502: bad gateway"), FREE2: timeout}, ""),
                ("429", dict.fromkeys((FREE1, FREE2), m.SourceError("HTTP 429: slow down")), ""),
                ("rpc-limit", dict.fromkeys((FREE1, FREE2), m.RpcError("limit exceeded")), ""),
                ("one-timeout", {FREE1: self.PRUNED, FREE2: timeout}, ""),
                ("one-limited", {FREE1: m.RpcError("rate limit reached"), FREE2: self.ARCHIVE}, ""),
                ("paid-timeout", {FREE1: self.PRUNED, FREE2: self.ARCHIVE, PAID: timeout}, PAID)):
            with self.subTest(name):
                monitor = self.outage(name, errors, paid)
                self.assertFalse(monitor.tick())
                self.assertEqual(self.rec.messages, [])
                self.assertLessEqual(monitor.store.states()[ME][0], 90)
                self.fake.fail = lambda *_: None
                self.assertTrue(monitor.tick())
                self.assertEqual(self.events, ["转入 5 BNB", "转出 5 BNB"])

    def test_summary_only_when_every_node_has_pruned_the_history(self):
        monitor = self.outage("pruned", {FREE1: self.PRUNED, FREE2: self.ARCHIVE})
        self.fake.tx(700, OTHER, ME, 7)
        self.assertTrue(monitor.tick())
        self.assertRegex("".join(self.events), r"^转入 (7|6\.9+\d*) BNB（净变动）$")
        self.assertGreater(monitor.store.states()[ME][0], 4900)

    def test_gives_up_after_failing_for_too_long(self):
        self.addCleanup(setattr, m, "GIVE_UP_SECONDS", m.GIVE_UP_SECONDS)
        monitor = self.build(start_block=None)
        monitor.tick()
        self.fake.tx(110, OTHER, ME, 7)
        self.fake.head = 160
        self.fake.fail = lambda url, method, params: (
            m.SourceError("HTTP 403: Just a moment") if method == "eth_getBlockByNumber"
            and params[1] else None)
        self.assertFalse(monitor.tick())
        self.assertEqual(self.rec.messages, [])
        m.GIVE_UP_SECONDS = 0
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转入 7 BNB（净变动）"])

    def test_one_failing_round_does_not_ask_for_every_address_again(self):
        watched = {f"0x{i:040x}": str(i) for i in range(1, 41)}
        monitor = self.start(head=5000, paid="", watched=watched)
        for address in watched:
            self.fake.tx(500, OTHER, address, 5)
        self.fake.fail = lambda url, method, params: (
            m.RpcError("limit exceeded") if self.historical(method, params) else None)
        before = len(self.fake.posts)
        self.assertFalse(monitor.wallet_round())
        self.assertLess(len(self.fake.posts) - before, 20)


class LogRangeTest(Base):
    """日志查询：跨度过大才拆分，限流和鉴权错误绝不能放大请求量。"""

    def test_rate_limit_and_auth_errors_never_multiply_requests(self):
        for i, text in enumerate(("limit exceeded", "rate limit", "Too Many Requests", "unauthorized",
                                  "daily quota reached", "429 slow down")):
            with self.subTest(text):
                monitor = self.start(database=self.again(f"limit{i}"), head=1000, max_block_range=500)
                self.fake.token(300, OTHER, ME, 5)
                self.fake.fail = failing(m.RpcError(text), "eth_getLogs", FREE2, PAID)
                before, used = self.fake.count("eth_getLogs"), monitor.store.usage()
                self.assertFalse(monitor.tick())
                self.assertLessEqual(self.fake.count("eth_getLogs") - before, 4)
                self.assertLessEqual(monitor.store.usage() - used, 2)
                self.fake.fail = lambda *_: None
                self.assertTrue(monitor.tick())
                self.assertEqual(self.events, ["转入 5 USDT"])

    def test_range_errors_split_and_teach_the_span(self):
        for i, text in enumerate(("exceed maximum block range 25", "query returned more than 10000 results",
                                  "block range is too wide", "Log response size exceeded")):
            with self.subTest(text):
                monitor = self.start(database=self.again(f"range{i}"), head=1000, max_block_range=200)
                for block in (110, 333, 555, 980):
                    self.fake.token(block, OTHER, ME, 5)
                self.fake.max_range, self.fake.range_error = 25, text
                self.assertTrue(monitor.tick())
                self.assertEqual(self.events, ["转入 5 USDT"] * 4)

    def test_next_round_makes_no_failing_request(self):
        monitor = self.start(head=1000, max_block_range=200)
        self.fake.max_range, self.fake.range_error = 25, "exceed maximum block range 25"
        self.assertTrue(monitor.tick())
        self.assertLessEqual(max(monitor.chain.span.values()), 25)
        self.assertTrue(self.fake.refused)
        self.fake.refused.clear()
        self.fake.token(1100, OTHER, ME, 5)
        self.fake.head = 1200
        self.assertTrue(monitor.tick())
        self.assertEqual(self.fake.refused, [])
        self.assertEqual(self.events, ["转入 5 USDT"])

    def test_nodes_serving_only_recent_logs(self):
        def recent_only(url, method, params):
            if method == "eth_getLogs" and url != PAID and (
                    int(params[0]["fromBlock"], 16) < self.fake.head - 40):
                return m.RpcError("only the latest 40 blocks are served: fromBlock must be >= 1")

        for paid in ("", PAID):
            with self.subTest(paid=paid):
                self.fake, self.rec = FakeChain(), Recorder()
                self.fake.fail = recent_only
                monitor = self.build(start_block=None, paid=paid, rescan_blocks=15,
                                     database=Path(self.dir.name) / f"recent{bool(paid)}.db")
                self.assertTrue(monitor.tick())
                self.fake.head = 125  # 重扫的部分超出范围，新区块没有超出
                self.fake.token(110, OTHER, ME, 5)
                self.assertTrue(monitor.tick())
                self.assertEqual(self.events, ["转入 5 USDT"])
                self.assertNotIn("停机较久", self.text)
                self.fake.token(200, OTHER, ME, 6)
                self.fake.token(480, OTHER, ME, 7)
                self.fake.head = 500
                self.assertTrue(monitor.tick())  # 不会永远卡在旧区块
                self.assertEqual(self.events[1:], ["转入 6 USDT", "转入 7 USDT"] if paid else ["转入 7 USDT"])
                self.assertEqual("停机较久" in self.text, not paid)

    def test_paid_range_error_is_not_hidden_by_the_free_nodes(self):
        def narrow(url, method, params):
            if url == PAID and int(params[0]["toBlock"], 16) - int(params[0]["fromBlock"], 16) >= 25:
                refused.append(url)
                return m.RpcError("exceed maximum block range 25")

        refused, monitor = [], self.start(head=400, max_block_range=200, alert_after_seconds=0)
        self.fake.fail = lambda url, method, params: (
            narrow(url, method, params) if method == "eth_getLogs" else None)
        self.fake.blind = {FREE2}  # 只有付费节点真正查到了，才会有提醒
        self.fake.token(300, OTHER, ME, 5)
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转入 5 USDT"])
        self.assertNotIn("监控异常", self.text)
        refused.clear()
        self.fake.head = 600
        self.assertTrue(monitor.tick())
        self.assertEqual(refused, [])


class ReadinessTest(Base):
    """一笔交易的数据到齐了才发；等待时间从本地入库算起，与链上时间无关。

    模拟链的区块时间都在 2023 年，因此这里的每个测试同时也是"补扫旧区块"的场景。
    """

    def test_catch_up_does_not_split_a_trade_when_wallet_lane_fails(self):
        monitor = self.start()
        self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
        self.fake.fail = failing(m.SourceError("timeout"), "eth_getTransactionReceipt", FREE1, FREE2, PAID)
        for _ in range(3):
            self.assertFalse(monitor.tick())
        self.assertEqual(self.rec.messages, [])
        self.fake.fail = lambda *_: None
        self.assertTrue(monitor.tick())
        self.assertEqual(len(self.rec.messages), 1)
        self.assertEqual(self.events, ["卖出 200 MEME → 4 BNB"])

    def test_waiting_ends_hold_seconds_after_local_save(self):
        monitor = self.start()
        self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
        self.fake.fail = failing(m.SourceError("timeout"), "eth_getTransactionReceipt", FREE1, FREE2, PAID)
        monitor.tick()
        self.assertEqual(self.rec.messages, [])
        saved = monitor.store.db.execute("SELECT created_at FROM transfers").fetchone()[0]
        self.assertLess(abs(saved - time.time()), 10)
        with monitor.store.db as db:
            db.execute("UPDATE transfers SET created_at = created_at - ?", (m.HOLD_SECONDS + 1,))
        monitor.tick()
        self.assertEqual(self.rec.messages, [])  # 刚启动不久，先不急着单独发
        monitor.started -= m.HOLD_SECONDS + 1
        monitor.tick()
        self.assertEqual(self.events, ["转出 200 MEME"])

    def test_third_party_token_waits_for_wallet_progress(self):
        monitor = self.start()
        self.fake.token(110, OTHER, ME, 5)
        self.assertTrue(monitor.log_round())
        monitor.deliver()
        self.assertEqual(self.rec.messages, [])
        self.assertTrue(monitor.wallet_round())
        monitor.deliver()
        self.assertEqual(self.events, ["转入 5 USDT"])

    def test_own_trade_and_plain_bnb_do_not_wait_for_logs(self):
        monitor = self.start()
        self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 10)])
        self.fake.tx(120, OTHER, ME, 2, call="0x")
        self.assertTrue(monitor.wallet_round())
        monitor.deliver()
        self.assertEqual(self.events, ["买入 0.5 BNB → 10 MEME", "转入 2 BNB"])
        self.assertTrue(monitor.tick())
        self.assertEqual(len(self.events), 2)

    def test_waiting_records_do_not_block_ready_ones_or_loop_forever(self):
        self.addCleanup(setattr, m, "PENDING_LIMIT", m.PENDING_LIMIT)
        m.PENDING_LIMIT = 3
        cold = "0x" + "3" * 40
        monitor = self.start(watched={ME: "我的钱包", cold: "冷钱包"})
        for block in range(105, 115):
            self.fake.token(block, OTHER, ME, 5)
        self.fake.token(130, OTHER, cold, 6)
        self.fake.tx(131, OTHER, ME, 1)  # 只有 ME 的 BNB 查不出来，它的代币记录也要等
        self.fake.fail = failing(m.SourceError("timeout"), "eth_getBlockByNumber", FREE1, FREE2, PAID,
                                 when=lambda params: params[0] == hex(131))
        self.assertFalse(monitor.tick())
        self.assertEqual(self.events, ["转入 6 USDT"])
        self.fake.fail = lambda *_: None
        self.assertTrue(monitor.tick())
        self.assertCountEqual(self.events, ["转入 5 USDT"] * 10 + ["转入 6 USDT", "转入 1 BNB"])


class WrapTest(Base):
    """WBNB 的包装和解包只发 Deposit / Withdrawal，不发 Transfer。"""

    def test_wrap(self):
        for call in ("0xd0e30db0", "0x"):  # deposit()，以及直接向合约转账
            with self.subTest(call):
                monitor = self.start(database=self.again("wrap" + call))
                self.fake.tx(110, ME, WBNB, 1, wraps=[(DEPOSIT_TOPIC, ME, 1)], call=call)
                self.assertTrue(monitor.tick())
                self.assertEqual(len(self.rec.messages), 1)
                self.assertEqual(self.events, ["兑换 1 BNB → 1 WBNB"])
                self.assertIn("🔁 兑换 · BSC", self.plain)
                self.assertNotIn("汇率", self.text)

    def test_unwrap(self):
        monitor = self.start()
        self.fake.tx(110, ME, WBNB, wraps=[(m.WITHDRAWAL_TOPIC, ME, 1)], internal=[(ME, 1)],
                     call="0x2e1a7d4d")
        self.assertTrue(monitor.tick())
        self.assertEqual(len(self.rec.messages), 1)
        self.assertEqual(self.events, ["兑换 1 WBNB → 1 BNB"])

    def test_swaps_through_a_router_are_unchanged(self):
        monitor = self.start()
        self.fake.tx(110, ME, ROUTER, 0.5, wraps=[(DEPOSIT_TOPIC, ROUTER, 0.5)],
                     tokens=[(MEME, POOL, ME, 10)])
        self.fake.tx(120, ME, ROUTER, wraps=[(m.WITHDRAWAL_TOPIC, ROUTER, 4)],
                     tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["买入 0.5 BNB → 10 MEME", "卖出 200 MEME → 4 BNB"])
        self.assertNotIn("WBNB", self.text)

    def test_deposit_events_of_other_contracts_are_ignored(self):
        monitor = self.start()
        h = self.fake.tx(110, ME, ROUTER, 1)
        self.fake.raw_logs[h] = [{"address": SPAM, "data": "0x" + m.word(9 * BNB),
                                  "topics": [topic, "0x" + m.word(ME)]}
                                 for topic in (DEPOSIT_TOPIC, m.WITHDRAWAL_TOPIC)]
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转出 1 BNB"])
        self.assertNotIn("WBNB", self.text)


class RelayTest(Base):
    """由别人代为执行的交易：限价单、代付、委托钱包。"""

    def test_limit_order_is_one_sell_whichever_lane_runs_first(self):
        for order in (("log_round", "wallet_round"), ("wallet_round", "log_round")):
            with self.subTest(order[0]):
                monitor = self.start(database=self.again(order[0]))
                h = self.fake.tx(110, OTHER, ROUTER, tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
                self.assertTrue(getattr(monitor, order[0])())
                monitor.deliver()
                self.assertEqual(self.rec.messages, [])  # 只到了一半，不能先发
                self.assertTrue(getattr(monitor, order[1])())
                monitor.deliver()
                self.assertEqual(len(self.rec.messages), 1)
                self.assertEqual(self.events, ["卖出 200 MEME → 4 BNB"])
                for part in ("均价 0.02 BNB", f"https://t/{h}"):
                    self.assertIn(part, self.text)
                self.assertTrue(monitor.tick())
                self.assertEqual(len(self.rec.messages), 1)

    def test_ambiguous_transactions_stay_unlinked(self):
        monitor = self.start()
        for amount, internal in ((200, [(ME, 4)]), (100, [])):
            self.fake.tx(110, OTHER, ROUTER, tokens=[(MEME, ME, POOL, amount)], internal=internal)
        self.assertTrue(monitor.tick())
        self.assertCountEqual(self.events, ["转出 200 MEME", "转出 100 MEME", "转入 4 BNB"])
        self.assertIn(f'<a href="https://a/{ME}">查看明细</a>', self.text)

    def test_hidden_spam_is_never_used_for_linking(self):
        monitor = self.start()
        self.fake.token(110, OTHER, ME, 9, token=SPAM)
        h = self.fake.tx(110, OTHER, ROUTER, tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
        spam = self.fake.token(120, OTHER, ME, 9, token=SPAM)
        self.fake.tx(120, OTHER, ROUTER, internal=[(ME, 3)])
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["卖出 200 MEME → 4 BNB", "转入 3 BNB"])
        self.assertIn(f"https://t/{h}", self.text)
        self.assertNotIn(spam, self.text)

    def test_delegated_wallet_called_by_a_relayer(self):
        monitor = self.start()
        h = self.fake.tx(110, OTHER, ME, tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
        self.assertTrue(monitor.wallet_round())  # 回执里什么都有，不必等日志
        monitor.deliver()
        self.assertEqual(len(self.rec.messages), 1)
        self.assertEqual(self.events, ["卖出 200 MEME → 4 BNB"])
        self.assertIn(f"https://t/{h}", self.text)
        self.assertTrue(monitor.tick())
        self.assertEqual(len(self.rec.messages), 1)


class RobustTest(Base):
    def test_real_node_errors_are_classified(self):
        """左边是在真实节点上见过或文档里列出的报错。"""
        for text, kind in (
                ("Execution Reverted", m.Reverted),
                ("exceed maximum block range 25", m.RangeTooLarge),
                ("query returned more than 10000 results", m.RangeTooLarge),
                ("eth_getLogs block range limit exceeded", m.RangeTooLarge),
                ("ranges over 100 blocks are not supported on free plan", m.RangeTooLarge),
                ("block range extends beyond current head block", m.RpcError),
                ("header not found", m.RpcError),
                ("limit exceeded", m.RpcError),
                ("method eth_call in batch triggered rate limit", m.RpcError),
                ("Please specify an address in your request", m.RpcError),
                ("missing trie node", m.HistoryPruned),
                ("Archive requests require a personal token", m.HistoryPruned),
                ("only the latest 250 blocks are served: fromBlock must be >= 1", m.HistoryPruned)):
            with self.subTest(text):
                self.assertIs(type(m.classify(text)), kind)
        self.assertIs(type(m.classify("VM Exception", 3)), m.Reverted)

    def test_many_new_tokens_need_few_requests(self):
        for i in range(40):
            token = f"0x{i + 0x700:040x}"
            self.fake.symbols[token] = (f"T{i}", 18)
            self.fake.liquid.add(token)
            self.fake.token(5, OTHER, ME, 100, token=token)
        monitor = self.build(paid="")
        self.assertTrue(monitor.log_round())
        self.assertTrue(monitor.wallet_round())
        monitor.deliver()
        self.assertCountEqual(self.events, [f"转入 100 T{i}" for i in range(40)])
        # 40 个新代币共 400 多个合约查询，合并后只有几次请求
        self.assertLess(sum(any(name == "eth_call" for name, _ in post) for post in self.fake.posts), 12)

    def test_reverted_token_is_recognised_cached_and_never_asks_the_paid_node(self):
        coded = m.RpcError("VM Exception while processing transaction")
        coded.code = 3
        for name, error in (("upper", m.RpcError("Execution Reverted")), ("code", coded)):
            with self.subTest(name):
                database = self.again(name)
                self.fake.symbols[SPAM], self.fake.revert = ("X", None), error
                self.fake.token(5, ME, OTHER, 7, token=SPAM)
                monitor = self.build(database=database)
                self.assertTrue(monitor.tick())
                self.assertIn("读不到精度", self.text)
                asked = lambda: sum(method == "eth_call" and params[0]["to"] == SPAM
                                    for _, method, params in self.fake.asked)
                before = asked()
                self.assertGreater(before, 0)
                self.fake.token(110, ME, OTHER, 8, token=SPAM)
                self.fake.head = 160
                self.assertTrue(monitor.tick())
                self.assertEqual(asked(), before)
                self.assertEqual(self.fake.count("eth_call", PAID), 0)

    def test_receipt_without_effective_gas_price(self):
        self.fake.gas_price = False
        monitor = self.start()
        self.fake.tx(110, ME, OTHER, 1.5)
        self.assertTrue(monitor.tick())
        self.assertEqual(self.text.count("BNB"), 1)  # Gas 算对了，就不会多出一笔内部转账
        self.assertEqual(self.events, ["转出 1.5 BNB"])

    def test_missing_log_times_are_fetched_in_one_batch(self):
        self.fake.log_time = False
        for block in range(5, 15):
            self.fake.token(block, OTHER, ME, 5)
        self.assertTrue(self.build().tick())
        self.assertEqual(self.events, ["转入 5 USDT"] * 10)
        self.assertIn("\n11-15 06:13:25 | ", self.text)  # 区块 5
        wanted = {hex(block) for block in range(5, 15)}
        self.assertEqual(sum(any(method == "eth_getBlockByNumber" and params[0] in wanted
                                 and params[1] is False for method, params in post)
                             for post in self.fake.posts), 1)

    def test_missing_liquidity_is_rechecked_sooner(self):
        store, now = self.build().store, time.time()
        self.assertEqual((m.LIQUIDITY_TTL, m.NO_LIQUIDITY_TTL), (3600, 300))
        store.save_liquidity({MEME: True, SPAM: False})
        for later, want in ((200, (True, False)), (400, (True, None)), (3700, (None, None))):
            with unittest.mock.patch.object(m.time, "time", return_value=now + later):
                self.assertEqual((store.liquidity(MEME), store.liquidity(SPAM)), want)

    def test_check_asks_one_block_and_then_the_full_span(self):
        self.fake.head = 2000
        self.fake.liquid.add(USDT)
        for block in range(1980, 2001):
            self.fake.token(block, OTHER, ROUTER, 5)
        monitor = self.build(max_block_range=500)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(m.check(monitor), [])
        spans = {len(p[0]["topics"]): set() for _, name, p in self.fake.asked if name == "eth_getLogs"}
        for _, name, params in self.fake.asked:
            if name == "eth_getLogs":
                query = params[0]
                size = int(query["toBlock"], 16) - int(query["fromBlock"], 16) + 1
                spans[len(query["topics"])].add(size)
        self.assertEqual(spans.pop(1), {1})  # 不限地址时只查 1 个区块
        self.assertEqual(set().union(*spans.values()), {500})
        self.fake.max_range = 100
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(m.check(monitor), [])  # 运行时会自动缩小，只提示，不算自检失败
        self.assertIn("单次查不了 500 个区块", output.getvalue())


class MessageTest(Base):
    def run_tx(self, *args, **kwargs):
        monitor = self.start()
        self.fake.tx(110, ME, ROUTER, *args, **kwargs)
        self.assertTrue(monitor.tick())
        self.assertEqual(len(self.rec.messages), 1)

    def test_swap_shows_the_rate(self):
        self.run_tx(tokens=[(MEME, ME, POOL, 100), (SPAM, POOL, ME, 0.2)])
        self.assertEqual(self.events, ["兑换 100 MEME → 0.2 Claim·https·bad·site"])
        self.assertIn("汇率 1 MEME = 0.002 Claim·https·bad·site", self.text)

    def test_wrapped_refund_is_netted_against_bnb(self):
        self.run_tx(1, tokens=[(MEME, POOL, ME, 10), (WBNB, ROUTER, ME, 0.4)])
        self.assertEqual(self.events, ["买入 0.6 BNB → 10 MEME"])
        self.assertIn("均价 0.06 BNB", self.text)
        self.assertNotIn("WBNB", self.text)

    def test_wrapped_extra_is_netted_in_a_sell(self):
        self.run_tx(tokens=[(MEME, ME, POOL, 200), (WBNB, ME, ROUTER, 1)], internal=[(ME, 4)])
        self.assertEqual(self.events, ["卖出 200 MEME → 3 BNB"])
        self.assertIn("均价 0.015 BNB", self.text)
        self.assertNotIn("WBNB", self.text)

    def test_no_average_price_when_another_quote_token_comes_back(self):
        self.run_tx(1, tokens=[(MEME, POOL, ME, 10), (USDT, ROUTER, ME, 5)])
        self.assertEqual(self.events, ["买入 1 BNB → 10 MEME + 5 USDT"])
        self.assertNotIn("均价", self.text)
        self.assertNotIn("$", self.text)

    def test_dust_does_not_turn_a_transfer_into_a_trade(self):
        wei = Decimal(1) / BNB
        for name, tokens, internal, want in (
                ("native", [(USDT, ME, OTHER, 5000)], [(ME, wei)], "转出 5,000 USDT"),
                ("listed", [(MEME, ME, OTHER, 500), (USDT, POOL, ME, "0.0009")], [], "转出 500 MEME"),
                ("unlisted", [(USDT, ME, OTHER, 50), (SPAM, POOL, ME, wei)], [], "转出 50 USDT")):
            with self.subTest(name):
                monitor = self.start(database=self.again(name))
                self.fake.tx(110, ME, ROUTER, tokens=tokens, internal=internal)
                self.assertTrue(monitor.tick())
                self.assertEqual(self.events, [want])

    def test_small_but_real_trades_are_kept(self):
        self.run_tx(0.0005, tokens=[(MEME, POOL, ME, 10)])
        self.assertEqual(self.events, ["买入 0.0005 BNB → 10 MEME"])

    def test_huge_amounts_are_exact_in_every_thread(self):
        amount = "1234567890123456789012345678901.123456789012345678"
        precision, monitor = [], self.start()
        self.fake.tx(110, ME, OTHER, tokens=[(SPAM, ME, OTHER, amount)])

        def work():
            precision.append(decimal.getcontext().prec)
            monitor.tick()

        thread = threading.Thread(target=work)
        thread.start()
        thread.join(10)
        self.assertEqual((precision, decimal.getcontext().prec), ([80], 80))
        self.assertEqual(monitor.store.db.execute("SELECT amount FROM transfers").fetchall(), [(amount,)])


class StyleTest(Base):
    """消息的样式：一眼看出谁、做了什么、多少钱。"""

    def priced(self, price=600, age=0, **changes):
        monitor = self.start(**changes)
        monitor.price, monitor._priced_at = Decimal(price), time.monotonic() - age
        return monitor

    def card(self, h, *lines, wallet=f"我的钱包  {m.brief(ME)}", when="11-15 06:15:10"):
        return "\n".join([wallet, *lines, f"{when} | 哈希 {m.brief(h)}"])

    def test_buy_and_sell(self):
        monitor = self.priced()
        buy = self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 1_000_000)])
        sell = self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 200), (USDT, POOL, ME, 1234.5)])
        self.assertTrue(monitor.tick())
        self.assertEqual([m.plain(text) for text in self.rec.messages], [
            self.card(buy, "🟢 买入 · BSC", "0.5 BNB → 1,000,000 MEME  ≈ $300", "均价 $0.0003", f"合约 {MEME}"),
            self.card(sell, "🔴 卖出 · BSC", "200 MEME → 1,234.5 USDT  ≈ $1,234.50", "均价 $6.17", f"合约 {MEME}")])

    def test_swap(self):
        monitor = self.priced()
        self.fake.symbols[SPAM] = ("DOGE", 18)
        h = self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 4), (SPAM, POOL, ME, 10)])
        self.assertTrue(monitor.tick())
        self.assertEqual(self.plain, self.card(
            h, "🔁 兑换 · BSC", "4 MEME → 10 DOGE", "汇率 1 MEME = 2.5 DOGE", f"合约 {SPAM}", f"合约 {MEME}"))

    def test_transfers_with_a_contact(self):
        monitor = self.priced(contacts={OTHER: "备用钱包"})
        out = self.fake.tx(110, ME, OTHER, 2)
        back = self.fake.token(110, OTHER, ME, 500)
        self.assertTrue(monitor.tick())
        self.assertCountEqual([m.plain(text) for text in self.rec.messages], [
            self.card(out, "🟠 转出 · BSC", "2 BNB  ≈ $1,200", f"收款方 备用钱包 {m.brief(OTHER)}"),
            self.card(back, "🔵 转入 · BSC", "500 USDT  ≈ $500", f"付款方 备用钱包 {m.brief(OTHER)}")])
        for page in (f"https://a/{ME}", f"https://a/{OTHER}", f"https://t/{out}", f"https://t/{back}"):
            self.assertIn(f'<a href="{page}">', self.text)

    def test_names_cannot_break_the_markup(self):
        self.fake.symbols[MEME] = ("<b>&", 9)
        monitor = self.priced(watched={ME: '甲<i>&"乙"'}, contacts={OTHER: "</a><b>"})
        self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 10)])
        self.fake.tx(120, ME, ROUTER, tokens=[(MEME, ME, POOL, 1), (USDT, POOL, ME, 3)])
        self.fake.tx(130, ME, MEME, tokens=[(MEME, ME, OTHER, 2)], call="0xa9059cbb")
        self.fake.tx(140, ME, ROUTER, tokens=[(MEME, ME, POOL, 1), (SPAM, POOL, ME, 3)])
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["买入 0.5 BNB → 10 <b>&", "卖出 1 <b>& → 3 USDT", "转出 2 <b>&",
                                       "兑换 1 <b>& → 3 Claim·https·bad·site"])
        self.assertIn('甲<i>&"乙"  ', self.plain)
        self.assertIn(f"收款方 </a><b> {m.brief(OTHER)}", self.plain)
        # 去掉程序自己加的标记后，不能再剩下任何标记或没有转义的 &
        rest = re.sub(r'</?(b|code|a)>|<a href="https://[^"<>]*">', "", self.text)
        self.assertNotRegex(rest, r"[<>]|&(?!lt;|gt;|amp;|quot;)")

    def test_native_coin_against_stablecoin(self):
        monitor = self.priced(500)
        self.fake.tx(110, ME, ROUTER, tokens=[(USDT, ME, POOL, 600)], internal=[(ME, 1)])
        self.fake.tx(120, ME, ROUTER, 0.5, tokens=[(USDT, POOL, ME, 305)])
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["买入 600 USDT → 1 BNB", "卖出 0.5 BNB → 305 USDT"])
        self.assertIn("≈ $600\n均价 $600\n", self.plain)  # 以实际成交的美元为准，不用参考价
        self.assertIn("≈ $305\n均价 $610\n", self.plain)

    def test_refund_in_another_currency_uses_the_net_cost(self):
        monitor = self.priced()
        self.fake.tx(110, ME, ROUTER, 1, tokens=[(MEME, POOL, ME, 10), (USDT, ROUTER, ME, 5)])
        self.assertTrue(monitor.tick())
        self.assertIn("1 BNB → 10 MEME + 5 USDT  ≈ $595\n均价 $59.50\n", self.plain)

    def test_without_a_fresh_price_the_quote_token_is_used(self):
        for name, age in (("stale", m.PRICE_TTL + 1), ("never", float("inf"))):
            with self.subTest(name):
                monitor = self.priced(age=age, database=self.again(name))
                self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 10)])
                self.fake.tx(120, OTHER, ME, 2)
                self.assertTrue(monitor.tick())
                self.assertEqual(self.events, ["买入 0.5 BNB → 10 MEME", "转入 2 BNB"])
                self.assertIn("\n均价 0.05 BNB\n", self.plain)
                self.assertNotIn("$", self.text)

    def test_date_is_shown_only_for_other_days(self):
        monitor = self.start()
        self.fake.tx(110, OTHER, ME, 2)
        self.assertTrue(monitor.wallet_round())
        with mock.patch.object(m.time, "time", return_value=1_700_000_000 + 3600):
            monitor.deliver()
        self.assertIn("\n06:15:10 | 哈希", self.plain)
        self.fake.tx(170, OTHER, ME, 3)
        self.fake.head = 190
        self.assertTrue(monitor.wallet_round())
        with mock.patch.object(m.time, "time", return_value=1_700_000_000 + 86400):
            monitor.deliver()
        self.assertIn("\n11-15 06:16:10 | 哈希", self.plain)

    def test_dollars(self):
        for amount, want in (("600", "$600"), ("1234.5", "$1,234.50"), ("1", "$1"), ("0.00048", "$0.00048"),
                             ("0.00000041984", "$0.0000004198"), ("0.99999", "$1"), ("1e30", "$1" + ",000" * 10)):
            self.assertEqual(m.dollars(Decimal(amount)), want)

    def waiting(self, count):
        monitor = self.start()
        for i in range(count):
            self.fake.tx(101 + i, OTHER, ME, i + 1)
        self.assertTrue(monitor.wallet_round())
        return monitor, [f"转入 {i + 1} BNB" for i in range(count)]

    def fail_once(self, position):
        """第 position 次发送失败，其余成功。"""
        real, sent = self.rec.send, []

        def send(text):
            sent.append(text)
            if len(sent) == position:
                raise m.SourceError("timeout")
            real(text)

        self.rec.send = send

    def test_few_events_are_sent_one_by_one(self):
        monitor, wanted = self.waiting(m.SEPARATE)
        self.fail_once(3)
        monitor.deliver()
        self.assertEqual(self.events, wanted[:2])
        monitor._muted.clear()
        monitor.deliver()
        self.assertEqual(self.events, wanted)
        self.assertEqual(len(self.rec.messages), len(wanted))

    def test_backlog_is_merged_and_survives_a_failure_halfway(self):
        monitor, wanted = self.waiting(45)
        self.fail_once(2)
        monitor.deliver()
        self.assertEqual(len(self.rec.messages), 1)
        monitor._muted.clear()
        monitor.deliver()
        self.assertEqual(self.events, wanted)
        self.assertLess(len(self.rec.messages), 12)
        self.assertLessEqual(max(len(text.encode()) for text in self.rec.messages), m.MAX_MESSAGE_BYTES)

    def test_native_price(self):
        coin = m.Token("WBNB", WBNB, 18, quote=True)
        price = Decimal("612.5")
        for name, contract, decimals in (("wbnb-first", "0x" + "cc" * 20, 6), ("wbnb-second", USDT, 6),
                                         ("same-decimals", USDT, 18)):
            with self.subTest(name):
                monitor = self.build(database=self.again(name), tokens=[
                    m.Token("USDT", contract, decimals, quote=True), coin])
                self.assertIsNone(monitor.chain.book.native_price(None))
                pair, deep = POOL, "0x" + "98" * 20
                self.fake.pools = {(V2, WBNB, contract): pair}
                self.fake.holdings = {(contract, pair): int(6000 * 10**decimals), (WBNB, pair): 10 * BNB,
                                      (contract, deep): int(90000 * 10**decimals), (WBNB, deep): 700 * BNB}
                self.assertEqual(monitor.chain.book.native_price(WBNB), 600)
                # 池子里按最小单位计的价格 token1/token0，开平方后放大 2^96
                ratio = price.scaleb(decimals - 18)
                ratio = ratio if WBNB < contract else 1 / ratio
                self.fake.pools[V3, WBNB, contract] = deep
                self.fake.slots = {deep: int(ratio.sqrt() * 2**96)}
                monitor.refresh_price()  # 两个池子都有时，取稳定币更多的那个
                self.assertAlmostEqual(monitor.price, price, 6)
                self.fake.down = {FREE1, FREE2}
                monitor.refresh_price()  # 读取失败时沿用旧价格
                self.assertAlmostEqual(monitor.price, price, 6)

    def test_plain_output_for_the_console(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            m.Console({"type": "console"}).send('<b>甲&amp;乙</b> <a href="https://t/1">哈希</a>')
        self.assertEqual(output.getvalue(), "甲&乙 哈希\n\n")


class StoreTest(Base):
    V3 = """PRAGMA user_version = 3;
        CREATE TABLE token_cursor (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            start_block INTEGER NOT NULL, next_block INTEGER NOT NULL);
        CREATE TABLE states (
            address TEXT PRIMARY KEY, block INTEGER NOT NULL,
            balance TEXT NOT NULL, nonce INTEGER NOT NULL);
        CREATE TABLE transfers (
            id INTEGER PRIMARY KEY, tx TEXT NOT NULL, idx TEXT NOT NULL,
            block INTEGER NOT NULL, timestamp INTEGER NOT NULL, symbol TEXT NOT NULL,
            amount TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
            contract TEXT NOT NULL, visible INTEGER NOT NULL, UNIQUE (tx, idx));
        CREATE TABLE tokens (contract TEXT PRIMARY KEY, symbol TEXT NOT NULL, decimals INTEGER);
        CREATE TABLE liquidity (
            contract TEXT PRIMARY KEY, ok INTEGER NOT NULL, checked_at INTEGER NOT NULL);
        CREATE TABLE deliveries (
            transfer_id INTEGER NOT NULL REFERENCES transfers(id), notifier TEXT NOT NULL,
            sent_at INTEGER, PRIMARY KEY (transfer_id, notifier));
        CREATE INDEX pending ON deliveries (notifier) WHERE sent_at IS NULL;
        CREATE TABLE paid_usage (day TEXT PRIMARY KEY, requests INTEGER NOT NULL);"""

    def test_version_3_database_is_migrated_in_place(self):
        path = Path(self.dir.name) / "v3.db"
        db = sqlite3.connect(path)
        db.executescript(self.V3)
        with db:
            db.execute("INSERT INTO token_cursor VALUES (1, 40, 91)")
            db.execute("INSERT INTO states VALUES (?, 90, ?, 0)", (ME, str(1000 * BNB)))
            for ident, amount, sent in ((1, "6", 1_700_000_100), (2, "5", None)):
                db.execute("INSERT INTO transfers VALUES (?, ?, '0', 50, 1700000050, 'USDT', ?, ?, ?, ?, 1)",
                           (ident, f"0xold{ident}", amount, OTHER, ME, USDT))
                db.execute("INSERT INTO deliveries VALUES (?, 'rec', ?)", (ident, sent))
        db.close()
        monitor = self.build(database=path, start_block=None)
        self.assertEqual(monitor.store.db.execute("PRAGMA user_version").fetchone()[0], 4)
        self.assertEqual(tuple(monitor.store.cursor()), (40, 91))
        self.assertEqual(monitor.store.states()[ME], (90, m.State(1000 * BNB, 0)))
        self.fake.tx(100, OTHER, ME, 2)  # 升级期间发生的交易也要接上
        self.fake.token(101, OTHER, ME, 7)
        self.fake.head = 160
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转入 5 USDT", "转入 2 BNB", "转入 7 USDT"])

    def test_wal_and_reopening_does_not_need_the_write_lock(self):
        store = self.build().store
        path = Path(self.dir.name) / "t.db"
        self.assertEqual(store.db.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        writer = sqlite3.connect(path, isolation_level=None)
        self.addCleanup(writer.close)
        writer.execute("BEGIN IMMEDIATE")  # 另一个进程正在写
        began = time.monotonic()
        other = m.Store(path)
        self.addCleanup(other.db.close)
        self.assertEqual(other.hidden(0), [])
        self.assertLess(time.monotonic() - began, 1)

    @unittest.skipIf(sys.platform == "win32", "Windows 没有 fcntl")
    def test_second_instance_is_refused(self):
        path = Path(self.dir.name) / "t.db"
        held = m.lock_database(path)
        self.assertTrue(path.with_name("t.db.lock").exists())
        with self.assertRaises(m.ConfigError):
            m.lock_database(path)
        held.close()
        m.lock_database(path).close()


class RunTest(Base):
    """三条通道各跑一个线程。"""

    def running(self, monitor):
        errors = []

        def work():
            try:
                monitor.run()
            except BaseException as e:  # 线程里的异常要带回测试
                errors.append(e)

        thread = threading.Thread(target=work, daemon=True)

        def finish():
            self.rec.gate.set()
            monitor.stop.set()
            thread.join(5)
            self.assertFalse(thread.is_alive())
            self.assertEqual(errors, [])

        self.addCleanup(finish)
        thread.start()
        return finish

    def until(self, condition, seconds=5):
        deadline = time.monotonic() + seconds
        while not condition():
            self.assertLess(time.monotonic(), deadline, "等待超时")
            time.sleep(0.005)

    def test_delivers_and_stops_cleanly(self):
        monitor = self.start(head=100, fast_interval=0.01, log_interval=0.02, poll_interval=0.05)
        finish = self.running(monitor)
        self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 10)])
        self.fake.tx(111, OTHER, ROUTER, tokens=[(MEME, ME, POOL, 200)], internal=[(ME, 4)])
        self.fake.token(112, OTHER, ME, 5)
        self.fake.head = 160
        self.until(lambda: len(self.events) >= 3)
        began = time.monotonic()
        finish()
        self.assertLess(time.monotonic() - began, 2)
        self.assertCountEqual(self.events, ["买入 0.5 BNB → 10 MEME", "卖出 200 MEME → 4 BNB", "转入 5 USDT"])

    def test_slow_notifier_does_not_block_the_wallet_lane(self):
        monitor = self.start(head=100, fast_interval=0.01, log_interval=0.02, poll_interval=0.05)
        self.running(monitor)
        self.rec.gate.clear()
        self.fake.tx(110, OTHER, ME, 2)
        self.fake.head = 160
        self.until(lambda: monitor.store.states()[ME][0] >= 150)
        self.fake.tx(170, OTHER, ME, 3)
        self.fake.head = 200  # 第一条通知还卡着，新的交易照样要扫到
        self.until(lambda: monitor.store.known("0x170-0", "native"))
        self.assertEqual(self.rec.messages, [])
        self.rec.gate.set()
        self.until(lambda: "转入 3 BNB" in self.events)
        self.assertEqual(self.events, ["转入 2 BNB", "转入 3 BNB"])

    def test_a_dead_lane_ends_the_program(self):
        """通道因程序缺陷意外退出时，整个程序必须退出，交给 systemd 重启，不能假装还在运行。"""
        monitor = self.start(head=100, fast_interval=0.01, log_interval=0.01, poll_interval=0.05)
        monitor.scan_wallets = unittest.mock.Mock(side_effect=AssertionError("bug"))
        ended = threading.Event()

        def work():
            try:
                monitor.run()
            except BaseException:
                pass
            ended.set()

        thread = threading.Thread(target=work, daemon=True)
        self.addCleanup(thread.join, 5)
        self.addCleanup(monitor.stop.set)
        with contextlib.redirect_stderr(io.StringIO()):
            thread.start()
            self.assertTrue(ended.wait(5))


class DeliveryTest(Base):
    def test_failed_notification_is_retried_per_channel(self):
        good, bad = Recorder("good"), Recorder("bad")
        bad.broken = True
        self.fake.token(5, OTHER, ME, 5)
        monitor = self.build(notifiers=[good, bad])
        monitor.tick()
        bad.broken = False
        monitor.tick()
        self.assertEqual(len(bad.messages), 0)  # 刚失败过，隔一会儿再试
        monitor._muted.clear()
        monitor.tick()
        monitor.tick()
        self.assertEqual((len(good.messages), len(bad.messages)), (1, 1))

    def test_messages_stay_under_telegram_limit(self):
        self.fake.tx(5, OTHER, ROUTER, tokens=[(USDT, OTHER, ME, 5)] * 60)
        self.build().tick()
        self.assertGreater(len(self.rec.messages), 1)
        self.assertLessEqual(max(map(len, self.rec.messages)), 4096)
        self.assertEqual(self.events, ["转入 5 USDT"] * 60)


class ConfigTest(Base):
    def load(self, *replacements):
        """早期版本把一条链的参数直接写在 config.toml 里，用它测试各个配置项。"""
        common = EXAMPLE.read_text(encoding="utf-8").replace(
            'chains = ["bsc", "ethereum", "base", "robinhood", "arc"]', "fast_interval = 1 \nlog_interval = 5 ")
        text = common.replace("[paid]", "") + (CHAINS / "bsc.toml").read_text(encoding="utf-8")
        for old, new in replacements:
            self.assertIn(old, text)
            text = text.replace(old, new)
        path = Path(self.dir.name) / "c.toml"
        path.write_text(text, encoding="utf-8")
        configs = m.load_configs(path)
        self.assertEqual(len(configs), 1)
        return configs[0]

    def test_example_loads_and_cost_estimate(self):
        config = self.load()
        self.assertEqual({t.decimals for t in config.tokens}, {18})
        self.assertEqual(m.daily_paid_requests(config), 0)
        config.paid = PAID
        self.assertEqual(m.daily_paid_requests(config), 2880)

    def test_intervals(self):
        config = self.load()
        self.assertEqual((config.fast_interval, config.log_interval, config.poll_interval), (1, 5, 60))
        # 旧版本的配置只有 poll_interval，要能直接使用
        config = self.load(("fast_interval = 1 ", "# "), ("log_interval = 5 ", "# "),
                           ("poll_interval = 60", "poll_interval = 30"))
        self.assertEqual((config.fast_interval, config.log_interval, config.poll_interval), (1, 3, 30))
        for line in ("fast_interval = 1 ", "log_interval = 5 ", "poll_interval = 60 "):
            for bad in ("0 ", "-1 ", "nan ", "inf "):
                with self.assertRaisesRegex(m.ConfigError, "必须大于 0"):
                    self.load((line, line.split("=")[0] + "= " + bad))

    def write_env(self, text):
        (Path(self.dir.name) / ".env").write_text(text, encoding="utf-8")

    def test_env_file_beside_config(self):
        self.write_env("""
            # ANKR_TEST_URL=http://commented
            export ANKR_TEST_URL='http://node/v1/KEY?a=1&b=2#c'
            QUOTED="x y"
            HALF='x
            EMPTY=
            not a variable
        """)
        self.assertEqual(m.read_env(Path(self.dir.name) / ".env"), {
            "ANKR_TEST_URL": "http://node/v1/KEY?a=1&b=2#c", "QUOTED": "x y", "HALF": "'x", "EMPTY": ""})
        use = ('paid_price_per_request', 'paid = "${ANKR_TEST_URL}"\npaid_price_per_request')
        with mock.patch.dict(os.environ):
            os.environ.pop("ANKR_TEST_URL", None)
            self.assertEqual(self.load(use).paid, "http://node/v1/KEY?a=1&b=2#c")
            self.assertNotIn("ANKR_TEST_URL", os.environ)
            os.environ["ANKR_TEST_URL"] = ""  # 空的系统变量不算已设置
            self.assertEqual(self.load(use).paid, "http://node/v1/KEY?a=1&b=2#c")
            os.environ["ANKR_TEST_URL"] = "http://system"
            self.assertEqual(self.load(use).paid, "http://system")
            del os.environ["ANKR_TEST_URL"]
            self.write_env("ANKR_TEST_URL=")
            with self.assertRaisesRegex(m.ConfigError, "ANKR_TEST_URL"):
                self.load(use)

    def test_unreadable_env_file_is_ignored(self):
        with mock.patch.object(Path, "read_text", side_effect=PermissionError):
            self.assertEqual(m.read_env(Path("x/.env")), {})

    def test_wrong_types_become_config_errors(self):
        for old, new in (("chain_id = 56", 'chain_id = "abc"'), ("min_amount = 0.001", 'min_amount = "x"'),
                         ("fees = [100", "feez = [100"), ("chain_id = 56", "chain_id = []"),
                         ('label = "示例地址"\naddress = "0x8894E0a0c962CB723c1976a4421c95949bE2D4E3"',
                          "address = 5"), ('  "https://bsc-dataseed.bnbchain.org",', "  1,")):
            with self.assertRaises(m.ConfigError):
                self.load((old, new))
        path = Path(self.dir.name) / "c.toml"
        path.write_text("addresses = 1\nnodes = 1\ndex = 1\nchain = 1", encoding="utf-8")
        with self.assertRaisesRegex(m.ConfigError, "不正确"):
            m.load_configs(path)
        path.write_bytes(b"\xff\xfe")
        with self.assertRaisesRegex(m.ConfigError, "格式错误"):
            m.load_configs(path)
        with self.assertRaisesRegex(m.ConfigError, "无法读取"):
            m.load_configs(self.dir.name)

    def test_duplicates_are_rejected(self):
        address = "0x8894E0a0c962CB723c1976a4421c95949bE2D4E3"
        extra = f'[[addresses]]\naddress = "{"0x" + address[2:].upper()}"\n'
        with self.assertRaisesRegex(m.ConfigError, "addresses.*重复.*" + address.lower()):
            self.load(("# [[addresses]]\n", extra + "# [[addresses]]\n"))
        self.load(("# [[addresses]]\n", extra + "enabled = false\n# [[addresses]]\n"))
        with self.assertRaisesRegex(m.ConfigError, "tokens.*重复"):
            self.load(("0x8AC76a51cc950d9822D68b83fE1Ad97B32Cd580d",
                       "0x55D398326f99059fF775485246999027B3197955"))

    def test_database_from_old_version_is_rejected(self):
        path = Path(self.dir.name) / "old.db"
        db = sqlite3.connect(path)
        db.execute("CREATE TABLE transfers (id INTEGER)")
        db.close()
        with self.assertRaisesRegex(m.ConfigError, "旧版本"):
            m.Store(path)

    def test_bad_values_are_rejected(self):
        for old, new, message in (
                ("paid_price_per_request", 'paid = "${NOT_SET_VAR}"\npaid_price_per_request', "NOT_SET_VAR"),
                ("utc_offset_hours = 8 ", "utc_offset_hours = 800 ", "utc_offset_hours"),
                ("rescan_blocks = 100 ", 'start_block = "latest"\nrescan_blocks = 100 ', "start_block"),
                ("0x8894E0a0c962CB723c1976a4421c95949bE2D4E3", "0x8894", "无效的地址"),
                ("poll_interval = 60", "poll_interval = 0", "poll_interval")):
            with self.assertRaisesRegex(m.ConfigError, message):
                self.load((old, new))


class ChainsTest(Base):
    """一份配置同时监控多条链。"""

    def load(self, text, env=""):
        path = Path(self.dir.name) / "config.toml"
        path.write_text(text, encoding="utf-8")
        (path.parent / ".env").write_text(env, encoding="utf-8")
        return {c.chain_name: c for c in m.load_configs(path)}

    def test_example_covers_every_chain_file(self):
        configs = m.load_configs(EXAMPLE)
        self.assertEqual({c.database.stem for c in configs}, {p.stem for p in CHAINS.glob("*.toml")})
        self.assertEqual(len({c.chain_id for c in configs}), len(configs))
        for c in configs:
            with self.subTest(c.chain_name):
                self.assertTrue(c.pools and c.free and c.free_logs)
                self.assertEqual(len(set(c.free)), len(c.free))
                self.assertIs(c.notifiers, configs[0].notifiers)
                for url in c.free + c.free_logs:  # 公开仓库里不能带别人的或自己的密钥
                    self.assertNotRegex(url, r"[0-9a-zA-Z_-]{24,}(/|$)")

    def test_addresses_paid_nodes_and_extra_tokens_per_chain(self):
        text = f"""
            chains = ["bsc", "ethereum"]
            fast_interval = 2
            [[addresses]]
            label = "两条链"
            address = "{ME}"
            [[addresses]]
            label = "只看以太坊"
            address = "{OTHER}"
            chains = ["ethereum"]
            [[notifiers]]
            type = "console"
            [paid]
            bsc = "${{TEST_PAID_URL}}"
            [[extra_tokens]]
            chain = "bsc"
            symbol = "ABC"
            contract = "{MEME}"
            decimals = 9
        """
        configs = self.load(text, "TEST_PAID_URL='http://paid/KEY'  # 注释")
        bsc, ethereum = configs["BSC"], configs["Ethereum"]
        self.assertEqual((len(bsc.watched), len(ethereum.watched)), (1, 2))
        self.assertEqual((bsc.paid, ethereum.paid), ("http://paid/KEY", ""))
        self.assertEqual((bsc.fast_interval, ethereum.fast_interval, ethereum.log_interval), (2, 2, 6))
        self.assertIn(MEME, [t.contract for t in bsc.tokens])
        self.assertNotIn(MEME, [t.contract for t in ethereum.tokens])
        self.assertEqual(bsc.database.name, "bsc.db")
        self.assertEqual(bsc.contacts, {})
        with self.assertRaisesRegex(m.ConfigError, "没有启用的链: ethereum"):
            self.load(text.replace('["bsc", "ethereum"]', '["bsc"]'), "TEST_PAID_URL=http://p")
        with self.assertRaisesRegex(m.ConfigError, "没有名为 solana 的链.*bsc"):
            self.load(text.replace('"bsc", "ethereum"]', '"bsc", "ethereum", "solana"]', 1),
                      "TEST_PAID_URL=http://p")
        with self.assertRaisesRegex(m.ConfigError, "空格或引号"):
            self.load(text, "TEST_PAID_URL=http://paid/KEY # 注释")

    def test_contacts(self):
        text = f"""
            chains = ["bsc"]
            [[addresses]]
            address = "{ME}"
            [[contacts]]
            label = "备用钱包"
            address = "{OTHER.upper().replace('0X', '0x')}"
            [[notifiers]]
            type = "console"
        """
        self.assertEqual(self.load(text)["BSC"].contacts, {OTHER: "备用钱包"})
        with self.assertRaisesRegex(m.ConfigError, "无效的地址"):
            self.load(text.replace(OTHER.upper().replace("0X", "0x"), "0x12"))

    def test_mistakes_after_an_upgrade_are_reported(self):
        common = f'[[addresses]]\naddress = "{ME}"\n[[notifiers]]\ntype = "console"\n'
        legacy = (CHAINS / "bsc.toml").read_text(encoding="utf-8")
        token = f'symbol = "ABC"\ncontract = "{MEME}"\ndecimals = 9\n'
        for text, message in (
                (common + legacy + '\n[paid]\nbsc = "http://p"', "同时有早期格式"),
                ('chains = "bsc"\n' + common, "写成列表"),
                ('chains = ["bsc"]\n' + common + "[[tokens]]\n" + token, "extra_tokens"),
                ('chains = ["bsc"]\n' + common + '[paid]\neth = "http://p"', r"\[paid\].*eth"),
                ('chains = ["bsc"]\n' + common + '[[extra_tokens]]\nchain = "BSC"\n' + token, "extra_tokens.*BSC"),
                ('chains = ["bsc"]\n' + common + f'[[contacts]]\naddress = "{OTHER}"', "contacts.*缺少 label")):
            with self.subTest(message), self.assertRaisesRegex(m.ConfigError, message):
                self.load(text)
        self.assertEqual(list(self.load(common + legacy)), ["BSC"])

    def test_two_chains_run_side_by_side(self):
        chains = []
        for name in ("甲", "乙"):
            fake = FakeChain()
            self.fake = fake
            chains.append((fake, self.build(chain_name=name, start_block=None, paid="", notifiers=[self.rec],
                                            database=Path(self.dir.name) / f"{name}.db",
                                            fast_interval=0.02, log_interval=0.02)))
        runner = threading.Thread(target=m.run, args=([monitor for _, monitor in chains],))
        runner.start()
        try:
            deadline = time.monotonic() + 5
            while any(ME not in monitor.states for _, monitor in chains) and time.monotonic() < deadline:
                time.sleep(0.01)
            for i, (fake, _) in enumerate(chains):
                fake.tx(110, OTHER, ME, 2 + i)
                fake.head = 160
            while len(self.events) < 2 and time.monotonic() < deadline:
                time.sleep(0.01)
        finally:
            chains[0][1].stop.set()  # 任意一条停下，全部停下
            runner.join(5)
        self.assertFalse(runner.is_alive())
        self.assertCountEqual(self.events, ["转入 2 BNB", "转入 3 BNB"])
        self.assertIn("转入 · 甲\n2 BNB", self.plain)
        self.assertIn("转入 · 乙\n3 BNB", self.plain)


class ServerTest(Base):
    """在用户服务器上实际遇到的问题。"""

    def test_mass_airdrop_with_a_real_pool_is_hidden(self):
        crowd = [(MEME, MEME, f"0x{i + 0x900:040x}", 5) for i in range(m.MASS_TRANSFERS)]
        monitor = self.start()
        self.fake.tx(110, OTHER, MEME, tokens=[*crowd, (MEME, MEME, ME, 5)])
        self.fake.tx(111, OTHER, ROUTER, tokens=[(MEME, OTHER, ME, 7)])        # 普通转账照常提醒
        self.fake.tx(112, ME, ROUTER, tokens=[*crowd, (MEME, POOL, ME, 9)])    # 自己操作的照常提醒
        self.assertTrue(monitor.tick())
        text = "\n".join(map(m.plain, self.rec.messages))
        self.assertNotIn("5 MEME", text)
        self.assertIn("7 MEME", text)
        self.assertIn("9 MEME", text)
        self.assertEqual([row[2] for row in monitor.store.hidden(0)], [1])

    def test_request_body_too_long_switches_node_without_shrinking_the_span(self):
        other = "http://logs2"
        monitor = self.start(paid="", free_logs=[FREE2, other])
        self.fake.history[other] = 10**9
        self.fake.fail = lambda url, method, params: (
            m.SourceError("logs2 HTTP 413: Payload Too Large") if method == "eth_getLogs" and url == other else None)
        self.fake.token(110, OTHER, ME, 5)
        for self.fake.head in range(160, 164):
            self.assertTrue(monitor.log_round())
        self.assertEqual(monitor.chain.span, {})
        self.assertEqual(sum(url == other and name == "eth_getLogs" for url, name in self.fake.calls), 1)


class CardReviewTest(Base):
    """最后一轮审查中发现并复现过的问题。"""

    def test_empty_answer_from_a_lagging_node_is_not_remembered(self):
        monitor, real = self.start(), self.fake.call
        self.fake.call = lambda to, data: "0x" if to == MEME else real(to, data)
        self.fake.tx(110, ME, ROUTER, 1, tokens=[(MEME, POOL, ME, 500)])
        self.assertTrue(monitor.tick())
        self.fake.call = real
        self.fake.tx(170, ME, ROUTER, 1, tokens=[(MEME, POOL, ME, 500)])
        self.fake.head = 200
        self.assertTrue(monitor.tick())
        self.assertIn("1 BNB → 500 MEME", m.plain(self.rec.messages[-1]))

    def test_tokens_forwarded_to_another_watched_wallet(self):
        cold = "0x" + "3" * 40
        monitor = self.start(watched={ME: "我的钱包", cold: "冷钱包"})
        self.fake.tx(110, ME, ROUTER, tokens=[(USDT, ME, POOL, 100), (MEME, POOL, ME, 100), (MEME, ME, cold, 60)])
        self.assertTrue(monitor.tick())
        text = "\n\n".join(map(m.plain, self.rec.messages))
        self.assertIn("100 USDT → 40 MEME", text)
        self.assertIn("🔁 内部互转 · BSC\n60 MEME", text)

    def test_partly_sent_transaction_continues_where_it_stopped(self):
        monitor = self.start()
        self.fake.tx(110, OTHER, ROUTER, tokens=[(USDT, OTHER, ME, n) for n in (5, 6, 7)])
        real, sent = self.rec.send, []

        def send(text):
            if "6 USDT" in text and len(sent) < 4:
                sent.append(text)
                raise m.SourceError("down")
            real(text)

        self.rec.send = send
        for _ in range(6):
            monitor._muted.clear()
            monitor.tick()
        self.assertEqual([m.plain(text).split("\n")[2].split("  ")[0] for text in self.rec.messages],
                         ["5 USDT", "6 USDT", "7 USDT"])
        self.assertEqual(monitor._partial, {})

    def test_database_error_while_describing_is_retried(self):
        monitor = self.start()
        self.fake.tx(110, OTHER, ME, 2)
        with mock.patch.object(monitor.store, "positions", side_effect=sqlite3.OperationalError("locked")):
            monitor.tick()
        self.assertEqual(self.rec.messages, [])
        monitor._muted.clear()
        monitor.tick()
        self.assertEqual(len(self.rec.messages), 1)
        self.assertIn("2 BNB", self.rec.messages[0])

    def test_same_block_keeps_the_order_of_discovery(self):
        monitor = self.start()
        for n in range(1, 13):
            self.fake.tx(110, OTHER, ME, n)
        self.assertTrue(monitor.tick())
        found = re.findall(r"(\d+) BNB", m.plain("\n".join(self.rec.messages)))
        self.assertEqual(found, [str(n) for n in range(1, 13)])


class NativeLogTest(Base):
    """Arc：主币变动也发日志，同一笔余额还有 ERC-20 形式，一次转账会有两条日志。"""

    SYSTEM, MIRROR = "0x" + "f" * 39 + "e", "0x36" + "0" * 38

    def arc(self, **changes):
        return self.start(native=m.Token("USDC", "", 18, Decimal(1), True), native_log=self.SYSTEM,
                          native_mirror=self.MIRROR, paid="", tokens=[
                              m.Token("USDC", self.MIRROR, 6, Decimal(1), True, Decimal(3000))], **changes)

    def move(self, h, sender, recipient, amount, mirrored):
        """一次主币转账的日志：系统日志总有；通过 ERC-20 接口转的还多一条。"""
        topics = [m.TRANSFER_TOPIC, "0x" + m.word(sender), "0x" + m.word(recipient)]
        logs = self.fake.raw_logs.setdefault(h, [])
        logs.append({"address": self.SYSTEM, "data": "0x" + m.word(int(amount * BNB)), "topics": topics})
        if mirrored:
            logs.append({"address": self.MIRROR, "data": "0x" + m.word(int(amount * 10**6)), "topics": topics})

    def test_every_kind_of_movement_is_reported_once(self):
        for order in ("wallet", "logs"):
            with self.subTest(order):
                database = self.again(order)
                monitor = self.arc(database=database)
                plain = self.fake.tx(110, ME, OTHER, 7)                          # 直接转主币
                self.move(plain, ME, OTHER, 7, False)
                erc20 = self.fake.tx(120, ME, self.MIRROR, internal=[(ME, -5)])  # 自己调用 ERC-20 转出
                self.move(erc20, ME, OTHER, 5, True)
                paid = self.fake.tx(130, OTHER, self.MIRROR, internal=[(ME, 9)])  # 别人用 ERC-20 转入
                self.move(paid, OTHER, ME, 9, True)
                rounds = [monitor.wallet_round, monitor.log_round]
                for step in rounds if order == "wallet" else rounds[::-1]:
                    self.assertTrue(step())
                monitor.deliver()
                self.assertEqual(self.events, ["转出 7 USDC", "转出 5 USDC", "转入 9 USDC"])
                self.assertIn(f"9 USDC  ≈ $9\n付款方 {m.brief(OTHER)}", self.plain)
                self.assertNotIn("合约内部转账", self.text)

    def test_buy_with_native_usdc(self):
        monitor = self.arc()
        h = self.fake.tx(110, ME, ROUTER, tokens=[(MEME, POOL, ME, 100)], internal=[(ME, -50)])
        self.move(h, ME, POOL, 50, True)
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["买入 50 USDC → 100 MEME"])
        self.assertIn("≈ $50\n均价 $0.5\n", self.plain)


class FeeTest(unittest.TestCase):
    """手续费算错，会凭空多出一笔合约内部转账。数字取自真实交易，已与余额变化核对到最小单位。"""

    def test_fees_of_every_chain(self):
        for name, receipt, fee in (
                ("Base", dict(gasUsed=hex(315969), effectiveGasPrice=hex(6000000), l1Fee=hex(1390286948),
                              blobGasUsed=hex(40000), daFootprintGasScalar=hex(400)), 1897204286948),
                ("Robinhood", dict(gasUsed=hex(40875), effectiveGasPrice=hex(27826074),
                                   gasUsedForL1=hex(83)), 1137390774750),
                ("以太坊 blob", dict(gasUsed=hex(21000), effectiveGasPrice=hex(2080295133),
                                     blobGasUsed=hex(131072), blobGasPrice=hex(26317758)), 47135718969576)):
            with self.subTest(name):
                self.assertEqual(m.paid_fee(receipt, {"gasPrice": "0x1"}), fee)
        self.assertEqual(m.paid_fee({"gasUsed": "0xa"}, {"gasPrice": "0x3"}), 30)


class ReviewTest(Base):
    """代码审查中发现并复现过的问题。"""

    def test_dead_node_does_not_block_history_or_other_wallets(self):
        cold = "0x" + "3" * 40
        monitor = self.start(watched={ME: "我的钱包", cold: "冷钱包"}, paid="")
        self.fake.tx(500, OTHER, ME, 2)
        self.fake.head = 3000
        self.fake.down, self.fake.history[FREE2] = {FREE1}, 100
        self.assertFalse(monitor.wallet_round())  # FREE1 可能只是临时故障，先不放弃明细
        monitor.states[cold] = (2990, monitor.states[cold][1])
        self.fake.tx(2985, OTHER, cold, 7)
        monitor.states[cold] = (2980, monitor.states[cold][1])
        self.assertFalse(monitor.wallet_round())
        monitor.log_round()
        monitor.deliver()
        self.assertEqual(self.events, ["转入 7 BNB"])  # 冷钱包不受影响，明细也没有放弃
        monitor.nodes._down[FREE1] -= m.DEAD_SECONDS  # 连续故障太久，当它已经失效
        self.assertTrue(monitor.wallet_round())
        monitor.deliver()
        self.assertEqual(self.events[1:], ["转入 2 BNB（净变动）"])

    def test_temporary_quota_error_is_not_permanent(self):
        monitor = self.start(paid="")
        self.fake.tx(110, OTHER, ME, 1)
        self.fake.tx(120, ME, OTHER, 3)
        self.fake.history[FREE1] = 5
        self.fake.fail = lambda url, method, params: (
            m.SourceError("free2 HTTP 429: quota exceeded, retry in 10s") if url == FREE2 else None)
        self.assertFalse(monitor.tick())
        self.fake.fail = lambda *_: None
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转入 1 BNB", "转出 3 BNB"])

    def test_temporary_contract_call_error_is_retried(self):
        for error in ("request timed out", "Temporary internal error", "50/second request limit reached"):
            with self.subTest(error):
                monitor = self.build(database=self.again(error[:2]), paid="")
                self.fake.token(5, OTHER, ME, 5, token=MEME)
                self.fake.fail = failing(m.RpcError(error), "eth_call", FREE1, FREE2)
                self.assertFalse(monitor.log_round())
                self.fake.fail = lambda *_: None
                self.assertTrue(monitor.tick())
                self.assertEqual(self.events, ["转入 5 MEME"])

    def test_spam_flood_makes_progress_between_failures(self):
        spam = [f"0x{i + 0x700:040x}" for i in range(60)]
        self.fake.symbols.update({token: ("S", 18) for token in spam})
        self.fake.tx(5, OTHER, ROUTER, tokens=[(token, OTHER, ME, 1) for token in spam])
        self.fake.token(6, OTHER, ME, 50)
        monitor, budget = self.build(paid=""), [0]

        def limited(url, method, params):
            budget[0] -= method == "eth_call"
            return m.RpcError("too many requests") if budget[0] < 0 else None

        self.fake.fail = limited
        for _ in range(12):  # 每轮只够查一两批，靠保存中间结果逐步完成
            budget[0] = 3
            if monitor.log_round():
                break
        else:
            self.fail("一直没有进展")
        self.fake.fail = lambda *_: None
        monitor.tick()
        self.assertEqual(self.events, ["转入 50 USDT"])

    def test_result_count_errors_do_not_shrink_the_span_for_good(self):
        monitor = self.start(paid="", max_block_range=64, rescan_blocks=60)
        self.fake.max_range = 16
        self.fake.range_error = "query returned more than 10000 results. Try with this block range [0x1, 0x2]"
        self.assertTrue(monitor.log_round())
        self.assertEqual(monitor.chain.span, {})

    def test_small_node_does_not_shrink_the_others(self):
        other = "http://logs2"
        monitor = self.start(paid="", free_logs=[FREE2, other], max_block_range=64, rescan_blocks=60)
        self.fake.history[other] = 10**9
        self.fake.fail = lambda url, method, params: (
            m.RpcError("exceed maximum block range 10") if method == "eth_getLogs" and url == other
            and int(params[0]["toBlock"], 16) - int(params[0]["fromBlock"], 16) >= 10 else None)
        for self.fake.head in range(161, 167):
            self.assertTrue(monitor.log_round())
        self.assertLessEqual(monitor.chain.span[other], 10)
        self.assertNotIn(FREE2, monitor.chain.span)

    def test_batch_limit_is_learned(self):
        monitor = self.start(paid="", free=[FREE1])
        real = self.fake.json

        def limited(url, body, before=None):
            if url == FREE1 and isinstance(body, list) and len(body) > 3:
                raise m.SourceError("free1 HTTP 400: Batch of more than 3 requests are not allowed")
            return real(url, body, before)

        self.fake.json = limited
        self.fake.tx(110, OTHER, ME, 2)
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转入 2 BNB"])
        self.assertEqual(monitor.nodes._sizes, {FREE1: 3})

    def test_unrelated_payout_does_not_turn_a_plain_transfer_into_a_sell(self):
        monitor = self.start()
        self.fake.tx(110, ME, MEME, tokens=[(MEME, ME, OTHER, 1000)], call="0xa9059cbb")
        self.fake.tx(110, OTHER, ROUTER, internal=[(ME, 0.5)])
        self.assertTrue(monitor.tick())
        self.assertCountEqual(self.events, ["转出 1,000 MEME", "转入 0.5 BNB"])

    def test_two_sells_in_one_block_are_not_added_up(self):
        monitor = self.start()
        h = self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 100)], internal=[(ME, 1)])
        self.fake.raw_logs[h] = [{"address": WBNB, "data": "0x" + m.word(BNB),
                                  "topics": [m.WITHDRAWAL_TOPIC, "0x" + m.word(ROUTER)]}]
        self.fake.tx(110, ME, ROUTER, tokens=[(MEME, ME, POOL, 300)], internal=[(ME, 3)])
        self.assertTrue(monitor.tick())
        self.assertCountEqual(self.events, ["转出 100 MEME", "转出 300 MEME", "转入 4 BNB"])

    def test_restart_after_long_downtime_does_not_split_a_trade(self):
        monitor = self.start()
        self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 10)])
        self.assertTrue(monitor.log_round())  # 只存下代币这一半就停机了
        monitor.store.db.execute("UPDATE transfers SET created_at = created_at - 9999")
        monitor.store.db.commit()
        monitor = self.build(start_block=None)
        monitor.deliver()
        self.assertEqual(self.rec.messages, [])
        self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["买入 0.5 BNB → 10 MEME"])

    def test_paid_node_verifies_a_long_outage(self):
        monitor = self.start(max_block_range=1000)
        self.fake.token(300, OTHER, ME, 5)
        self.fake.blind, self.fake.head = {FREE2}, 30000  # 免费日志节点静默返回空列表
        for _ in range(3):  # 付费节点每轮最多核对 20 段
            self.assertTrue(monitor.tick())
        self.assertEqual(self.events, ["转入 5 USDT"])
        self.assertEqual(monitor.store.paid_cursor(), monitor.store.cursor()[1])

    def test_database_failure_after_sending_does_not_repeat_the_message(self):
        monitor = self.start()
        self.fake.tx(110, OTHER, ME, 2)
        real = monitor.store.mark_sent
        monitor.store.mark_sent = lambda name, ids: ids and (_ for _ in ()).throw(
            sqlite3.OperationalError("database or disk is full"))
        monitor.tick()
        self.assertEqual(self.events, ["转入 2 BNB"])
        self.fake.tx(170, OTHER, ME, 3)
        self.fake.head = 190
        for _ in range(3):
            monitor._muted.clear()
            monitor.tick()
        self.assertEqual(self.events, ["转入 2 BNB"])  # 写不进数据库时不再发新消息
        monitor.store.mark_sent = real
        monitor._muted.clear()
        monitor.tick()
        self.assertEqual(self.events, ["转入 2 BNB", "转入 3 BNB"])

    def test_stop_interrupts_a_long_backlog(self):
        monitor = self.start()
        for block in range(100, 150):
            self.fake.tx(block, OTHER, ROUTER, tokens=[(USDT, OTHER, ME, 5)] * 30)
        real = self.rec.send

        def send(text):
            real(text)
            monitor.stop.set()

        monitor.log_round()
        monitor.wallet_round()
        self.rec.send = send
        monitor.deliver()
        self.assertLessEqual(len(self.rec.messages), 2)  # 只发完手头这一笔，其余下次再发
        marked = monitor.store.db.execute(
            "SELECT COUNT(*) FROM deliveries WHERE sent_at IS NOT NULL").fetchone()[0]
        self.assertGreaterEqual(marked + 30, len(self.events))

    def test_removed_address(self):
        cold = "0x" + "3" * 40
        monitor = self.start(watched={ME: "我的钱包", cold: "冷钱包"})
        self.fake.token(110, OTHER, cold, 5)
        self.assertTrue(monitor.log_round())
        self.fake.tx(120, OTHER, cold, 9)
        monitor = self.build(start_block=None)  # 去掉冷钱包，它还有一条没发
        monitor.store.forget(monitor.config.watched, monitor.names)
        monitor.tick()
        self.assertNotIn("转出", self.text)
        monitor = self.build(start_block=None, watched={ME: "我的钱包", cold: "冷钱包"})
        self.assertTrue(monitor.tick())
        self.assertNotIn("9 BNB", self.text)  # 重新加入时以当前余额为起点，不补报

    def test_old_records_are_pruned_but_unsent_ones_kept(self):
        monitor = self.start()
        self.fake.tx(110, OTHER, ME, 2)
        self.assertTrue(monitor.tick())
        self.fake.tx(170, OTHER, ME, 3)
        self.fake.head, self.rec.broken = 190, True
        monitor.tick()
        monitor.store.prune(int(time.time()) + 10)
        rows = monitor.store.db.execute("SELECT amount FROM transfers").fetchall()
        self.assertEqual([Decimal(amount) for amount, in rows], [3])
        self.assertEqual(monitor.store.db.execute("SELECT COUNT(*) FROM deliveries").fetchone(), (1,))

    def test_wrap_inside_a_strangers_transaction(self):
        monitor = self.start()
        h = self.fake.tx(110, OTHER, ROUTER, tokens=[(WBNB, ME, POOL, 2)])
        self.fake.raw_logs[h] = [{"address": WBNB, "data": "0x" + m.word(2 * BNB),
                                  "topics": [m.DEPOSIT_TOPIC, "0x" + m.word(ME)]}]
        self.assertTrue(monitor.log_round())
        rows = monitor.store.db.execute("SELECT sender, recipient FROM transfers ORDER BY idx").fetchall()
        self.assertCountEqual(rows, [(ME, POOL), (WBNB, ME)])

    def test_stalled_lane_is_reported(self):
        monitor = self.build()
        monitor.beat()
        self.assertEqual(monitor.stalled(), [])
        name = threading.current_thread().name
        monitor.beats[name] -= m.STALL_SECONDS + 1
        self.assertEqual(monitor.stalled(), [name])

    def test_undisplayable_record_does_not_block_the_rest(self):
        monitor = self.start()
        self.fake.tx(110, OTHER, ME, 2)
        self.fake.tx(111, OTHER, ME, 3)
        real = monitor.transfer
        monitor.transfer = lambda t: 1 / 0 if t.amount == 2 else real(t)
        self.assertTrue(monitor.tick())
        self.assertIn("无法正常显示", self.text)
        self.assertEqual(self.events, ["转入 3 BNB"])


class LiquidityTest(Base):
    """添加、撤出流动性和领取手续费。"""

    PAIR, NPM = "0x" + "77" * 20, "0x" + "88" * 20
    LOW, HIGH = 62149, 65796    # 1.0001 的这么多次方约为 500 和 720

    def lp(self, token0=WBNB, token1=USDT, **changes):
        monitor = self.start(contacts={}, **changes)
        monitor.price, monitor._priced_at = Decimal(600), time.monotonic()
        real, answers = self.fake.call, {
            m.TOKEN0: m.word(token0), m.TOKEN1: m.word(token1), m.POOL_FEE: m.word(3000)}
        self.fake.call = lambda to, data: "0x" + answers[data] if to == self.PAIR and data in answers else real(to, data)
        self.fake.symbols[self.PAIR] = ("Cake-LP", 18)
        return monitor

    def event(self, h, topic, *amounts, low=LOW, high=HIGH, pool=PAIR):
        """往交易里加一条池子事件。amounts 是两种代币的原始数量。"""
        tick = lambda x: "0x" + (x % 2 ** 256).to_bytes(32, "big").hex()
        owner, data = "0x" + m.word(self.NPM), "".join(m.word(int(x)) for x in amounts)
        topics, head = {
            m.V3_MINT: ([owner, tick(low), tick(high)], m.word(self.NPM) + m.word(1)),
            m.V3_BURN: ([owner, tick(low), tick(high)], m.word(1)),
            m.V3_COLLECT: ([owner, tick(low), tick(high)], m.word(ME)),
            m.V2_MINT: ([owner], ""), m.V2_BURN: ([owner, owner], "")}[topic]
        self.fake.raw_logs.setdefault(h, []).append(
            {"address": pool, "topics": [topic, *topics], "data": "0x" + head + data})

    def lines(self, monitor):
        self.assertTrue(monitor.tick())
        self.assertEqual(len(self.rec.messages), 1, self.rec.messages)
        return m.plain(self.rec.messages[0]).split("\n")

    def add(self):
        h = self.fake.tx(110, ME, self.NPM, 3, internal=[(ME, 0.5)], tokens=[
            (USDT, ME, self.PAIR, 1500), (WBNB, self.NPM, self.PAIR, 2.5)])
        self.event(h, m.V3_MINT, 2.5 * BNB, 1500 * BNB)

    def test_add_is_the_same_card_whichever_lane_runs_first(self):
        for order in ("wallet", "logs"):
            with self.subTest(order):
                monitor = self.lp(database=self.again(order))
                self.add()
                rounds = [monitor.wallet_round, monitor.log_round]
                for step in rounds if order == "wallet" else rounds[::-1]:
                    self.assertTrue(step())
                lines = self.lines(monitor)
                self.assertEqual(lines[1:4], ["💧 LP 加仓 · BSC   BNB / USDT · V3",
                                              "2.5 BNB + 1,500 USDT  ≈ $3,000", "费率 0.3% | 区间 $500–720"])

    def test_range_direction_and_full_range(self):
        monitor = self.lp(token0=USDT, token1=WBNB)
        for block, low, high in ((110, -self.HIGH, -self.LOW), (111, -887220, 887220), (112, -887220, -self.LOW),
                                 (113, 3311, 3312)):
            h = self.fake.tx(block, ME, self.NPM, tokens=[(USDT, ME, self.PAIR, 100)])
            self.event(h, m.V3_MINT, 100 * BNB, 0, low=low, high=high)
        self.assertTrue(monitor.tick())
        self.assertEqual([line.split(" | ")[1].removeprefix("区间 ") for text in self.rec.messages
                          for line in m.plain(text).split("\n") if "区间" in line],
                         ["$500–720", "全区间", "$500 以上", "$0.71807–0.71815"])

    def test_remove_separates_principal_and_fees(self):
        monitor = self.lp()
        h = self.fake.tx(110, ME, self.NPM, internal=[(ME, 1.27)], tokens=[
            (USDT, self.PAIR, ME, 768), (WBNB, self.PAIR, self.NPM, 1.27)])
        self.event(h, m.V3_BURN, 1.25 * BNB, 750 * BNB)
        self.event(h, m.V3_COLLECT, 1.27 * BNB, 768 * BNB)
        self.assertEqual(self.lines(monitor)[1:5], [
            "💧 LP 撤仓 · BSC   BNB / USDT · V3", "1.25 BNB + 750 USDT  ≈ $1,500",
            "含手续费 0.02 BNB + 18 USDT  ≈ $30", "费率 0.3% | 区间 $500–720"])

    def test_collect_with_farm_reward(self):
        monitor = self.lp()
        h = self.fake.tx(110, ME, self.NPM, internal=[(ME, 0.02)], tokens=[
            (USDT, self.PAIR, ME, 18), (WBNB, self.PAIR, self.NPM, 0.02), (MEME, ROUTER, ME, 5)])
        self.event(h, m.V3_BURN, 0, 0)
        self.event(h, m.V3_COLLECT, 0.02 * BNB, 18 * BNB)
        self.assertEqual(self.lines(monitor)[1:4], [
            "💧 领取手续费 · BSC   BNB / USDT · V3", "0.02 BNB + 18 USDT  ≈ $30", "另得 5 MEME"])

    def test_zap_shows_what_the_wallet_paid(self):
        monitor = self.lp()
        h = self.fake.tx(110, ME, ROUTER, tokens=[
            (USDT, ME, ROUTER, 3000), (USDT, ROUTER, POOL, 1500), (WBNB, POOL, ROUTER, 2.5),
            (USDT, ROUTER, self.PAIR, 1500), (WBNB, ROUTER, self.PAIR, 2.5)])
        self.event(h, m.V3_MINT, 2.5 * BNB, 1500 * BNB)
        self.assertEqual(self.lines(monitor)[1:3], [
            "💧 LP 加仓 · BSC   BNB / USDT · V3", "净付出 3,000 USDT  ≈ $3,000"])

    def test_rebalance_shows_both_steps(self):
        monitor = self.lp()
        h = self.fake.tx(110, ME, ROUTER, tokens=[
            (USDT, self.PAIR, ME, 1000), (USDT, ME, self.PAIR, 900)])
        self.event(h, m.V3_BURN, 0, 1000 * BNB)
        self.event(h, m.V3_COLLECT, 0, 1000 * BNB)
        self.event(h, m.V3_MINT, 0, 900 * BNB, low=100, high=200)
        self.assertTrue(monitor.tick())
        self.assertEqual([m.plain(x).split("\n")[1][:7] for x in self.rec.messages], ["💧 LP 撤仓", "💧 LP 加仓"])

    def test_v2_hides_the_share_token(self):
        zero = "0x" + "0" * 40
        monitor = self.lp(token0=MEME)
        h = self.fake.tx(110, ME, ROUTER, tokens=[
            (MEME, ME, self.PAIR, 100), (USDT, ME, self.PAIR, 50), (self.PAIR, zero, ME, 7)])
        self.event(h, m.V2_MINT, 100 * 10 ** 9, 50 * BNB)
        h = self.fake.tx(120, ME, ROUTER, tokens=[
            (self.PAIR, ME, self.PAIR, 7), (MEME, self.PAIR, ME, 90), (USDT, self.PAIR, ME, 60)])
        self.event(h, m.V2_BURN, 90 * 10 ** 9, 60 * BNB)
        self.assertTrue(monitor.tick())
        added, removed = (m.plain(x).split("\n") for x in self.rec.messages)
        self.assertEqual(added[1:4], ["💧 LP 加仓 · BSC   MEME / USDT · V2",
                                      "100 MEME + 50 USDT  ≈ $100", "费率 0.3%"])
        self.assertEqual(removed[1:3], ["💧 LP 撤仓 · BSC   MEME / USDT · V2", "90 MEME + 60 USDT  ≈ $120"])

    def test_forged_and_malformed_events_are_ignored(self):
        monitor = self.lp()
        h = self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, 10)])
        self.event(h, m.V3_MINT, 1000 * BNB, 1000 * BNB)            # 没有对应的转账
        self.event(h, m.V3_MINT, BNB, BNB, low=-8388608, high=1)    # 刻度超出范围
        self.event(h, m.V2_MINT, BNB, BNB, pool=SPAM)               # 不是池子
        owner = "0x" + m.word(ME)
        self.fake.raw_logs[h] += [{"address": self.PAIR, "topics": topics, "data": data} for topics, data in (
            ([], "0x"), ([m.V3_MINT], "0x"), ([m.V3_MINT] + [owner] * 3, "0x12"), ([m.V2_BURN, owner], "0x"))]
        self.assertIn("🟢 买入", self.lines(monitor)[1])

    def v4(self, action, *amounts):
        """V4 的事件解码另有测试（test_v4.py），这里只验证与钱包进出的配合。"""
        position = m.Position(action, "V4", WBNB, USDT, *(int(x * BNB) for x in amounts),
                              Decimal("0.3"), Decimal(500), Decimal(720))
        self.enterContext(mock.patch.object(m, "read_v4", lambda *_: [position])) if hasattr(
            self, "enterContext") else self._patch(position)
        return self.lp(v4=[{"kind": "uniswap"}])

    def _patch(self, position):  # Python 3.10 没有 enterContext
        patcher = mock.patch.object(m, "read_v4", lambda *_: [position])
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_v4_fees_are_what_the_wallet_got_beyond_the_principal(self):
        monitor = self.v4("remove", 1.25, 750)
        self.fake.tx(110, ME, self.NPM, internal=[(ME, 1.27)], tokens=[(USDT, POOL, ME, 768)])
        lines = self.lines(monitor)
        self.assertIn("💧 LP 撤仓 · BSC   BNB / USDT · V4", lines)
        self.assertIn("1.25 BNB + 750 USDT  ≈ $1,500", lines)
        self.assertIn("含手续费 0.02 BNB + 18 USDT  ≈ $30", lines)
        self.assertIn("费率 0.3% | 区间 $500–720", lines)

    def test_v4_collect_and_unknown_principal(self):
        for action, title in (("collect", "领取手续费"), ("remove", "LP 撤仓")):
            with self.subTest(action):
                database = self.again(action)
                monitor = self.v4(action, 0, 0)  # 撤出时读不到历史价格，本金未知
                self.fake.tx(110, ME, self.NPM, internal=[(ME, 0.02)], tokens=[(USDT, POOL, ME, 18)])
                lines = self.lines(monitor)
                self.assertIn(f"💧 {title} · BSC   BNB / USDT · V4", lines)
                self.assertIn("0.02 BNB + 18 USDT  ≈ $30", lines)
                self.assertFalse(any("含手续费" in line for line in lines))
                monitor.store.db.close()
                database.unlink(missing_ok=True)
                (Path(self.dir.name) / "t.db").unlink(missing_ok=True)

    def test_launching_or_buying_a_new_token_is_not_adding_liquidity(self):
        """发射台在同一笔交易里替项目方建池，池子里的币不是钱包付的。"""
        for name, got in (("buy", 5000), ("launch", 0)):
            with self.subTest(name):
                self.again(name)
                (Path(self.dir.name) / "t.db").unlink(missing_ok=True)
                monitor = self.v4("add", 0, 0)
                with mock.patch.object(m, "read_v4", lambda *_: [m.Position(
                        "add", "V4", MEME, "", 10**9 * 10**9, 0, None, None, None)]):
                    self.fake.tx(110, ME, ROUTER, 0.5, tokens=[(MEME, POOL, ME, got)] if got else [])
                    lines = self.lines(monitor)
                self.assertFalse(any("LP" in line for line in lines), lines)
                self.assertTrue(any(("买入" if got else "转出") in line for line in lines), lines)
                monitor.store.db.close()

    def test_token_that_adds_its_own_liquidity_on_transfer(self):
        for name, call, extra, title in (
                ("transfer", "0xa9059cbb", [(MEME, ME, OTHER, 800)], "🟠 转出"),
                ("sell", "0xabcdef01", [(MEME, ME, POOL, 800)], "🟠 转出")):   # 卖出所得给了别的地址
            with self.subTest(name):
                self.again(name)
                (Path(self.dir.name) / "t.db").unlink(missing_ok=True)
                monitor = self.lp(token0=MEME, token1=WBNB)
                h = self.fake.tx(110, ME, MEME, call=call, tokens=extra + [
                    (MEME, ME, self.PAIR, 200), (WBNB, ROUTER, self.PAIR, 1)])
                self.event(h, m.V2_MINT, 200 * 10**9, BNB)
                self.assertTrue(monitor.tick())
                text = "\n".join(map(m.plain, self.rec.messages))
                self.assertNotIn("LP", text)
                self.assertIn(title, text)
                monitor.store.db.close()

    def test_position_of_a_vault_is_not_the_wallets(self):
        monitor = self.lp()
        h = self.fake.tx(110, ME, ROUTER, tokens=[
            (USDT, self.PAIR, ROUTER, 500), (USDT, ROUTER, self.PAIR, 495), (USDT, ROUTER, ME, 5)])
        self.event(h, m.V3_COLLECT, 0, 500 * BNB)                   # 替金库复投，自己只拿到跑腿费
        self.event(h, m.V3_MINT, 0, 495 * BNB)
        self.assertEqual(self.lines(monitor)[1:3], ["💧 领取手续费 · BSC   BNB / USDT · V3", "净收回 5 USDT  ≈ $5"])

    def test_positions_survive_restart_and_are_pruned(self):
        monitor = self.lp()
        self.add()
        self.assertTrue(monitor.wallet_round())
        monitor = self.build(start_block=None, contacts={})
        self.assertIn("LP 加仓", self.lines(monitor)[1])
        monitor.store.prune(int(time.time()) + 10)
        self.assertEqual(monitor.store.db.execute("SELECT COUNT(*) FROM positions").fetchone(), (0,))


class PositionTest(LiquidityTest):
    """按仓位归属识别。对应用户反馈的问题单：用自己的工具合约加池子，被误报成买卖。"""
    INC, DEC, COL = list(m.NFT_EVENTS)

    def lp(self, owner=ME, **changes):
        monitor = super().lp(token0=MEME, token1=USDT, **changes)
        self.owner, real = owner, self.fake.call
        self.fake.call = lambda to, data: (
            "0x" + m.word(self.owner) if to == self.NPM and data[:10] == m.OWNER_OF else real(to, data))
        return monitor

    def nft(self, h, signature, number, *amounts):
        self.fake.raw_logs.setdefault(h, []).append({
            "address": self.NPM, "topics": [signature, "0x" + m.word(number)],
            "data": "0x" + m.word(1) + "".join(m.word(int(x)) for x in amounts)})

    def tool_add(self, block, paid, back, pooled=(0, 1.6), number=7):
        """工具合约先换币，再把一部分存进池子，零头退回钱包。paid、back: (代币, 数量)。"""
        amounts = int(pooled[0] * 10**9), int(pooled[1] * BNB)
        h = self.fake.tx(block, ME, ROUTER, tokens=[
            (paid[0], ME, ROUTER, paid[1]), (back[0], ROUTER, ME, back[1]),
            *[(token, ROUTER, self.PAIR, x) for token, x in zip((MEME, USDT), pooled) if x]])
        self.event(h, m.V3_MINT, *amounts)
        self.nft(h, self.INC, number, *amounts)
        return h

    def cards(self):
        return [m.plain(x).split("\n") for x in self.rec.messages]

    def test_adding_through_a_tool_contract_is_not_a_trade(self):
        for owner, title in ((ME, "💧 LP 加仓"), (OTHER, "🟢 买入")):   # 发射台替别人建池，仍按买卖显示
            with self.subTest(title):
                self.again(title)
                (Path(self.dir.name) / "t.db").unlink(missing_ok=True)
                monitor = self.lp(owner=owner)
                self.tool_add(110, (USDT, 232.7), (MEME, 1805.36))
                lines = self.lines(monitor)
                self.assertTrue(lines[1].startswith(title), lines)
                if owner == ME:
                    self.assertEqual(lines[2:4], ["净付出 232.7 USDT，退回 1,805.36 MEME", "实际入池 1.6 USDT"])
                    self.assertTrue(lines[4].startswith("仓位 #7 | 费率 0.3%"))
                    self.assertFalse(any("均价" in line for line in lines))
                monitor.store.db.close()

    def test_new_position_and_owner_known_from_the_mint(self):
        monitor = self.lp(owner=OTHER)   # 收据里就能看出归属，不用再查
        h = self.tool_add(110, (USDT, 100), (MEME, 5))
        zero = "0x" + "0" * 40
        self.fake.raw_logs[h].append({"address": self.NPM, "data": "0x", "topics": [
            m.TRANSFER_TOPIC, "0x" + m.word(zero), "0x" + m.word(ME), "0x" + m.word(7)]})
        self.assertTrue(self.lines(monitor)[1].startswith("💧 LP 开仓"))

    def test_moving_a_position_without_wallet_flows(self):
        monitor = self.lp()
        h = self.fake.tx(110, ME, ROUTER, tokens=[(USDT, self.PAIR, ROUTER, 2736), (USDT, ROUTER, self.PAIR, 2730)])
        self.event(h, m.V3_BURN, 0, 2736 * BNB)
        self.event(h, m.V3_COLLECT, 0, 2736 * BNB)
        self.event(h, m.V3_MINT, 0, 2730 * BNB, low=100, high=200)
        for signature, number, amount in ((self.DEC, 7, 2736), (self.COL, 7, 2736), (self.INC, 8, 2730)):
            self.nft(h, signature, number, 0, amount * BNB)
        lines = self.lines(monitor)
        self.assertEqual(lines[1:4], ["💧 LP 挪仓 · BSC   MEME / USDT · V3", "撤出 2,736 USDT  ≈ $2,736",
                                      "投入 2,730 USDT  ≈ $2,730"])
        self.assertTrue(lines[4].startswith("仓位 #7 → #8 | "))

    def test_withdrawal_not_collected_yet(self):
        monitor = self.lp()
        h = self.fake.tx(110, ME, self.NPM)
        self.event(h, m.V3_BURN, 0, 50 * BNB)
        self.nft(h, self.DEC, 7, 0, 50 * BNB)
        self.assertEqual(self.lines(monitor)[1:4], [
            "💧 LP 撤仓 · BSC   MEME / USDT · V3", "50 USDT  ≈ $50",
            "钱包没有收到，可能还没领取，或转给了别的地址"])

    def test_collecting_nothing_is_silent(self):
        monitor = self.lp()
        h = self.fake.tx(110, ME, self.NPM, tokens=[(USDT, ROUTER, self.PAIR, 50)])
        self.event(h, m.V3_MINT, 0, 50 * BNB)
        self.nft(h, self.INC, 7, 0, 50 * BNB)
        self.assertEqual(self.lines(monitor)[2:4], ["50 USDT  ≈ $50", "资金没有经过钱包"])
        legs = [t for _, _, t in monitor.store.pending("none", (-1, "", 0))]
        with mock.patch.object(monitor.store, "positions", return_value={ME: ([m.Position(
                "collect", "V4", MEME, USDT, 0, 0, None, None, None, number="7", owned=True)], [])}):
            self.assertEqual(monitor.describe(legs), [])

    def test_v2_tool_with_change_is_an_add_when_the_wallet_gets_the_shares(self):
        for shares, title in ((3, "💧 LP 加仓"), (0, "🟢 买入")):
            with self.subTest(title):
                self.again(title)
                (Path(self.dir.name) / "t.db").unlink(missing_ok=True)
                monitor = self.lp()
                h = self.fake.tx(110, ME, ROUTER, tokens=[
                    (USDT, ME, ROUTER, 200), (MEME, ROUTER, ME, 900), (USDT, ROUTER, self.PAIR, 5),
                    (MEME, ROUTER, self.PAIR, 40), *([(self.PAIR, "0x" + "0" * 40, ME, shares)] if shares else [])])
                self.event(h, m.V2_MINT, 40 * 10**9, 5 * BNB)
                self.assertTrue(self.lines(monitor)[1].startswith(title), self.rec.messages)
                monitor.store.db.close()

    def test_withdrawing_from_two_pools_names_both(self):
        monitor, other = self.lp(), "0x" + "78" * 20
        real = self.fake.call
        self.fake.call = lambda to, data: "0x" + {m.TOKEN0: m.word(WBNB), m.TOKEN1: m.word(USDT), m.POOL_FEE: m.word(
            500)}[data] if to == other and data in (m.TOKEN0, m.TOKEN1, m.POOL_FEE) else real(to, data)
        h = self.fake.tx(110, ME, self.NPM, tokens=[(USDT, self.PAIR, ME, 90), (USDT, other, ME, 10)])
        for pool, amount in ((self.PAIR, 90), (other, 10)):
            self.event(h, m.V3_BURN, 0, amount * BNB, pool=pool)
            self.event(h, m.V3_COLLECT, 0, amount * BNB, pool=pool)
        lines = self.lines(monitor)
        self.assertEqual(lines[1:3], ["💧 LP 撤仓 · BSC   MEME / USDT、BNB / USDT · V3", "100 USDT  ≈ $100"])
        self.assertIn("费率 0.3%、0.05%", lines[3])

    def test_repeated_adds_are_merged_after_a_minute(self):
        monitor = self.lp()
        self.tool_add(110, (USDT, 100), (MEME, 10))
        self.assertTrue(monitor.tick())
        self.assertEqual([lines[1][:7] for lines in self.cards()], ["💧 LP 加仓"])   # 第一次马上提醒
        for block, paid, back in ((165, (USDT, 230), (MEME, 1800)), (170, (MEME, 1790), (USDT, 160)),
                                  (175, (USDT, 160), (MEME, 90))):
            self.tool_add(block, paid, back)
        other = self.fake.tx(176, OTHER, ME, 2)
        self.fake.head = 190
        self.assertTrue(monitor.tick())
        self.assertEqual(len(self.rec.messages), 2)   # 加仓先攒着，不影响其他提醒
        self.assertIn(other, self.rec.messages[1])
        for adds in monitor._adds.values():
            adds.update({key: at - m.MERGE_SECONDS for key, at in adds.items()})
        monitor.deliver()
        self.assertEqual(len(self.rec.messages), 3)
        lines = self.cards()[2]
        self.assertEqual(lines[1:4], ["💧 LP 加仓（合并 3 笔） · BSC   MEME / USDT · V3",
                                      "净付出 230 USDT，退回 100 MEME", "实际入池 4.8 USDT"])
        monitor.deliver()
        self.assertEqual(len(self.rec.messages), 3)

    def test_waiting_adds_go_out_before_a_withdrawal(self):
        monitor = self.lp()
        for block in (110, 170):
            self.fake.head = block + 12
            self.tool_add(block, (USDT, 100), (MEME, 10))
            self.assertTrue(monitor.tick())
        self.assertEqual(len(self.rec.messages), 1)
        h = self.fake.tx(190, ME, self.NPM, tokens=[(USDT, self.PAIR, ME, 90)])
        self.event(h, m.V3_BURN, 0, 90 * BNB)
        self.event(h, m.V3_COLLECT, 0, 90 * BNB)
        self.nft(h, self.DEC, 7, 0, 90 * BNB)
        self.nft(h, self.COL, 7, 0, 90 * BNB)
        self.fake.head = 210
        self.assertTrue(monitor.tick())
        self.assertEqual([lines[1][:7] for lines in self.cards()], ["💧 LP 加仓", "💧 LP 加仓", "💧 LP 撤仓"])


for _name in [n for n in dir(LiquidityTest) if n.startswith("test_")]:   # 只借用辅助方法，不重复跑父类的测试
    if _name not in vars(PositionTest):
        setattr(PositionTest, _name, None)


class HttpTest(unittest.TestCase):
    """用真实的本地 HTTP 服务验证重试、长连接、代理、密钥保护和 Telegram 请求格式。"""

    def setUp(self):
        test = self
        # requests: [(路径, 请求体)]；clients: 每次请求来自哪个连接；heads: 请求头
        self.requests, self.replies, self.clients, self.heads = [], [], [], []
        self.drop_after_reply = False

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                test.requests.append((self.path, json.loads(body)))
                test.clients.append(self.client_address[1])
                test.heads.append(self.headers)
                code, reply, *headers = test.replies.pop(0)
                raw = reply.encode() if isinstance(reply, str) else json.dumps(reply).encode()
                self.send_response(code)
                for name, value in [("Content-Length", str(len(raw))), *headers]:
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(raw)
                self.close_connection = self.close_connection or test.drop_after_reply

            def do_CONNECT(self):
                test.requests.append((self.command, self.path))
                test.heads.append(self.headers)
                self.send_error(502)

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.01},
                         daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.host = f"127.0.0.1:{self.server.server_port}"
        self.url = f"http://{self.host}"
        self.http = m.Http(attempts=3, backoff=0.001)
        self.addCleanup(self.http.close)
        # 不受运行测试的机器上代理设置的影响
        environ = mock.patch.dict(os.environ)
        environ.start()
        self.addCleanup(environ.stop)
        for name in [n for n in os.environ if n.lower().endswith("_proxy")]:
            del os.environ[name]

    def failure(self, url, *replies):
        self.replies = list(replies)
        with self.assertRaises(m.SourceError) as caught:
            self.http.json(url, {})
        return str(caught.exception)

    def test_retry_counts_every_attempt_then_gives_up(self):
        attempts = []
        self.replies = [(429, {}), (503, {}), (200, {"ok": 1})]
        self.assertEqual(self.http.json(self.url, {}, lambda: attempts.append(1)), {"ok": 1})
        self.assertEqual(len(attempts), 3)
        self.failure(self.url, *[(500, {})] * 3)

    def test_client_errors_and_redirects_are_not_retried(self):
        for code in (400, 403, 302, 308):
            self.requests.clear()
            self.assertIn(f"HTTP {code}", self.failure(self.url, (code, {}, ("Location", "/x"))))
            self.assertEqual(len(self.requests), 1)

    def test_connection_is_reused(self):
        self.replies = [(200, {}), (500, {}), (200, {}), (404, {}), (200, {})]
        self.http.json(self.url, {})
        self.http.json(self.url + "/other?x=1", {})
        with self.assertRaises(m.SourceError):
            self.http.json(self.url, {})
        self.http.json(self.url, {})
        self.assertEqual(len(set(self.clients)), 1)
        self.assertEqual(self.requests[1][0], "/other?x=1")

    def test_connection_closed_by_peer_is_replaced_transparently(self):
        attempts, self.http.attempts, self.drop_after_reply = [], 1, True
        for i in range(3):
            self.replies = [(200, {"n": i})]
            self.assertEqual(self.http.json(self.url, {}, lambda: attempts.append(1)), {"n": i})
            time.sleep(0.005)  # 等对方真正关闭连接
        self.assertEqual((len(attempts), len(self.requests), len(set(self.clients))), (3, 3, 3))

    def test_long_idle_connection_is_not_reused(self):
        self.replies, self.http.IDLE_SECONDS = [(200, {})] * 2, 0
        self.http.json(self.url, {})
        self.http.json(self.url, {})
        self.assertEqual(len(set(self.clients)), 2)

    def test_failure_on_fresh_connection_counts_as_failure(self):
        attempts = []
        self.server.shutdown()
        self.server.server_close()
        with self.assertRaisesRegex(m.SourceError, "ConnectionRefused|请求失败"):
            self.http.json(self.url, {}, lambda: attempts.append(1))
        self.assertEqual(len(attempts), 3)

    def test_threads_share_pacing_but_not_connections(self):
        self.replies, self.http.min_interval, starts = [(200, {})] * 9, 0.01, []

        def work():
            for _ in range(3):
                self.http.json(self.url, {}, lambda: starts.append(time.monotonic()))
            self.http.close()

        threads = [threading.Thread(target=work) for _ in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        starts.sort()
        self.assertEqual((len(starts), len(set(self.clients))), (9, 3))
        self.assertGreater(starts[-1] - starts[0], 0.07)

    def test_waits_as_long_as_the_server_asks(self):
        telegram = {"ok": False, "error_code": 429, "parameters": {"retry_after": 7}}
        for reply, want in (((429, {}, ("Retry-After", "5")), 5), ((429, telegram), 7),
                            ((429, {"parameters": {"retry_after": 999}}), 60),
                            ((429, {"parameters": None}), 0.001), ((429, "busy"), 0.001)):
            self.replies = [reply, (200, {})]
            with mock.patch.object(m.time, "sleep") as sleep:
                self.http.json(self.url, {})
            self.assertEqual(max(c.args[0] for c in sleep.call_args_list), want)

    def test_key_never_appears_in_errors(self):
        key = "SECRETKEY0123456789"
        for path, echo in ((f"/v1/{key}", f"bad path /v1/{key}"), (f"/bot1:{key}/send", f"no 1:{key}"),
                           (f"/?apikey={key}", f"key {key}"), (f"/v1/{key}%2F", f"/v1/{key}/"),
                           (f"/v1/{key}", "x" * 190 + key)):
            for code in (401, 500):
                message = self.failure(self.url + path, *[(code, echo)] * 3)
                self.assertIn(f"HTTP {code}", message)
                self.assertNotIn("SECRET", message)
        for url in (f"http://127.0.0.1:1/{key}", f"http://127.0.0.1:1/{key} x", f"http://a:{key}@",
                    f"http://127.0.0.1:1/{key}\n", f"http://user:{key}/x@127.0.0.1/", f"http:///{key}"):
            self.assertNotIn("SECRET", self.failure(url))

    def test_redact(self):
        for url, want in (("https://user:pass@node.example/v1/KEY?k=1", "node.example"),
                          ("https://node.example:443/", "node.example"),
                          ("http://node.example:8545/KEY", "node.example:8545")):
            self.assertEqual(m.redact(url), want)

    def test_basic_auth_in_node_url(self):
        self.replies = [(200, {})]
        self.http.json(f"http://user:p%40ss@{self.host}/x", {})
        self.assertEqual(self.heads[0]["Authorization"], "Basic dXNlcjpwQHNz")  # user:p@ss
        self.assertEqual(self.heads[0]["Host"], self.host)

    def test_plain_http_goes_through_proxy(self):
        os.environ["http_proxy"] = f"http://me:pw@{self.host}"
        self.replies = [(200, {}), (200, {})]
        self.http.json("http://node.example:8545/v1?k=1", {})
        self.assertEqual(self.requests[0][0], "http://node.example:8545/v1?k=1")
        self.assertEqual(self.heads[0]["Host"], "node.example:8545")
        self.assertEqual(self.heads[0]["Proxy-Authorization"], "Basic bWU6cHc=")
        os.environ["no_proxy"] = "127.0.0.1"
        self.http.json(self.url + "/direct", {})
        self.assertEqual(self.requests[1][0], "/direct")

    def test_https_opens_a_tunnel_through_proxy(self):
        os.environ["https_proxy"] = f"me:pw@{self.host}"  # 也接受不带 http:// 的写法
        message = self.failure("https://node.example/v1/SECRETKEY0123456789")
        self.assertIn("502", message)
        self.assertEqual(self.requests[0], ("CONNECT", "node.example:443"))
        self.assertEqual(self.heads[0]["Proxy-Authorization"], "Basic bWU6cHc=")
        self.assertNotIn("SECRET", message + str(self.requests) + str(self.heads[0]))

    def test_trickling_response_is_cut_off(self):
        class Slow:
            length = None

            def read1(self, size):
                time.sleep(0.002)
                return b"x"

        with self.assertRaises(TimeoutError):
            m.Http(timeout=0.005)._read(Slow())

    def test_telegram(self):
        self.replies = [(200, {"ok": True}), (200, {"ok": False})]
        bot = m.Telegram({"type": "telegram", "token": "T", "chat_id": "42", "api_base": self.url},
                         self.http)
        bot.send("你好")
        path, body = self.requests[0]
        self.assertEqual((path, body["chat_id"], body["text"]), ("/botT/sendMessage", "42", "你好"))
        self.assertEqual(body["parse_mode"], "HTML")
        with self.assertRaises(m.SourceError):
            bot.send("hi")

    def test_telegram_falls_back_to_plain_text(self):
        bot = m.Telegram({"type": "telegram", "token": "T", "chat_id": "42", "api_base": self.url},
                         self.http)
        broken = {"ok": False, "description": "Bad Request: can't parse entities: unsupported start tag"}
        self.replies = [(400, broken), (200, {"ok": True})]
        bot.send("<b>甲</b> &lt;乙&gt;")
        self.assertEqual([body["text"] for _, body in self.requests], ["<b>甲</b> &lt;乙&gt;", "甲 <乙>"])
        self.assertNotIn("parse_mode", self.requests[1][1])
        self.replies = [(400, {"ok": False, "description": "Bad Request: chat not found"})]
        with self.assertRaises(m.SourceError):  # 其他错误不重发
            bot.send("hi")
        self.assertEqual(len(self.requests), 3)

    def test_bark(self):
        self.replies = [(200, {"code": 200}), (200, {"code": 400})]
        bark = m.Bark({"type": "bark", "key": "K", "api_base": self.url,
                       "only_labels": ["高费选手1"]}, self.http)
        bark.send("<b>高费选手1</b> 买入\n第二行")
        path, body = self.requests[0]
        self.assertEqual(path, "/push")
        self.assertEqual((body["device_key"], body["title"], body["group"]),
                         ("K", "高费选手1 买入", "Muse"))
        self.assertEqual(body["body"], "高费选手1 买入\n第二行")
        with self.assertRaises(m.SourceError):
            bark.send("hi")
        self.assertTrue(bark.wants({"高费选手1", "别人"}))
        self.assertFalse(bark.wants({"别人"}))
        self.assertTrue(m.Bark({"type": "bark", "key": "K"}, self.http).wants({"别人"}))


if __name__ == "__main__":
    unittest.main()
