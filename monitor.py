#!/usr/bin/env python3
"""BSC 钱包地址监控：识别所有代币的买入、卖出和转账，推送通知。

只读取公开的链上数据，不需要、也绝不应该配置私钥或助记词。
仅依赖 Python 3.11+ 标准库；Python 3.10 需要另外安装 tomli。

节点分工:
    免费公共节点  盯余额和交易序号，读取地址自己发起的交易（请求多，但不花钱）
    付费节点      只按监控地址查询代币转账，补上由别人发起的部分（请求少，要求可靠）

用法:
    python3 monitor.py check   # 自检：节点、代币信息、费用估算，并发送一条测试通知
    python3 monitor.py once    # 扫描一轮后退出
    python3 monitor.py run     # 持续运行
    python3 monitor.py hidden  # 列出最近 7 天被当作垃圾隐藏的代币，检查有没有误伤
"""
import argparse
import http.client
import itertools
import json
import logging
import os
import re
import signal
import sqlite3
import sys
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

try:
    import tomllib
except ImportError:  # Python 3.10
    try:
        import tomli as tomllib
    except ImportError:
        sys.exit("Python 3.10 需要先安装 tomli：apt install python3-tomli")

log = logging.getLogger("monitor")

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
# WBNB 兑回 BNB 的事件，卖出代币换 BNB 时会出现
WITHDRAWAL_TOPIC = "0x7fcf532c15f0a6db0bd6d0e038bea71d30d808c7d98cb3bf7268a95bf5081b65"
DECIMALS_CALL, SYMBOL_CALL = "0x313ce567", "0x95d89b41"
BALANCE_OF, GET_PAIR, GET_POOL = "0x70a08231", "0xe6a43905", "0x1698ee82"
# 不会带来 BNB 的调用：普通转账、approve、transfer
PLAIN_CALLS = ("0x", "0x095ea7b3", "0xa9059cbb")
TOPIC_BATCH = 100         # 单次日志查询最多带多少个地址
RPC_BATCH = 50            # 单个批量请求最多包含多少个查询
BLOCK_BATCH = 5           # 完整区块约 100KB，单个批量请求最多取这么多个
STALE_SECONDS = 120       # 最新区块比当前时间早这么多，就认为节点卡住了
HISTORY_BLOCKS = 1000     # 免费节点大约保留多少个区块的历史余额
MAX_LOCATE_STEPS = 500    # 定位一个地址的余额变动时最多查询多少次
MAX_MESSAGE_BYTES = 3500  # Telegram 单条消息上限为 4096 字符
LIQUIDITY_TTL = 3600      # 代币流动性的检查结果缓存多久（秒）
HOLD_SECONDS = 120        # 某个环节失败时，新交易最多等多久再通知，以便凑齐买卖双方
PENDING_LIMIT = 500
DB_VERSION = 3


class ConfigError(Exception):
    pass


class SourceError(Exception):
    """数据源不可用，或返回了不完整的数据。"""


class RpcError(SourceError):
    """节点明确返回的 JSON-RPC 错误，例如查询范围过大。"""


class Reverted(RpcError):
    """合约调用被回滚。换节点结果也一样，无需重试。"""


class TooManyChanges(SourceError):
    """余额变动次数太多，不再逐笔定位。"""


# 单个环节里可以容忍的错误：记录下来，下一轮重试
FAILURES = (SourceError, LookupError, ValueError, TypeError, ArithmeticError)


# ---------------------------------------------------------------- 配置

@dataclass
class Token:
    symbol: str
    contract: str
    decimals: int | None          # 读取失败时为 None
    min_amount: Decimal = Decimal(0)
    quote: bool = False           # 计价币：用它换别的代币算买入，换回它算卖出
    min_liquidity: Decimal = Decimal(0)


@dataclass
class Config:
    database: Path
    poll_interval: float
    utc_offset_hours: float
    alert_after_seconds: float
    chain_name: str
    chain_id: int
    confirmations: int
    max_block_range: int
    rescan_blocks: int
    start_block: int | None
    tx_url: str
    address_url: str
    free: list
    free_logs: list
    paid: str
    paid_price: Decimal
    paid_daily_limit: int
    native: Token
    tokens: list      # 可信代币
    v2_factory: str
    v3_factory: str
    v3_fees: list
    watched: dict     # 小写地址 -> 备注名
    notifiers: list


def parse_address(address):
    if not re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
        raise ConfigError(f"无效的地址: {address}")
    return address.lower()


def expand_env(value):
    """把字符串里的 ${变量名} 替换成环境变量，变量不存在时报错。"""
    if isinstance(value, dict):
        return {k: expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [expand_env(v) for v in value]
    if not isinstance(value, str):
        return value

    def replace(match):
        if not os.environ.get(match[1]):
            raise ConfigError(f"配置引用了环境变量 {match[1]}，但它没有设置")
        return os.environ[match[1]]

    return re.sub(r"\$\{(\w+)\}", replace, value)


def _enabled(items):
    return [x for x in items if x.get("enabled", True)]


def _token(raw, contract):
    return Token(raw["symbol"], contract, int(raw["decimals"]),
                 Decimal(str(raw.get("min_amount", 0))), bool(raw.get("quote", False)),
                 Decimal(str(raw.get("min_liquidity", 0))))


def load_config(path):
    path = Path(path)
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ConfigError(f"找不到配置文件 {path}，请先复制 config.example.toml") from None
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(f"配置文件格式错误: {e}") from None
    try:
        chain, nodes, dex = raw["chain"], expand_env(raw["nodes"]), raw["dex"]
        config = Config(
            database=path.parent / raw.get("database", "monitor.db"),
            poll_interval=float(raw.get("poll_interval", 30)),
            utc_offset_hours=float(raw.get("utc_offset_hours", 8)),
            alert_after_seconds=float(raw.get("alert_after_seconds", 600)),
            chain_name=chain["name"], chain_id=int(chain["chain_id"]),
            confirmations=int(chain["confirmations"]),
            max_block_range=int(chain["max_block_range"]),
            rescan_blocks=int(chain["rescan_blocks"]),
            start_block=chain.get("start_block"),
            tx_url=chain["tx_url"], address_url=chain["address_url"],
            free=nodes["free"], free_logs=nodes.get("free_logs", []), paid=nodes.get("paid", ""),
            paid_price=Decimal(str(nodes.get("paid_price_per_request", 0))),
            paid_daily_limit=int(nodes.get("paid_daily_limit", 10000)),
            native=_token({**raw["native"], "quote": True}, ""),
            tokens=[_token(t, parse_address(t["contract"])) for t in _enabled(raw.get("tokens", []))],
            v2_factory=parse_address(dex["v2_factory"]),
            v3_factory=parse_address(dex["v3_factory"]), v3_fees=dex["v3_fees"],
            watched={parse_address(a["address"]): a.get("label", "未命名")
                     for a in _enabled(raw.get("addresses", []))},
            notifiers=[make_notifier(expand_env(n)) for n in _enabled(raw.get("notifiers", []))],
        )
    except KeyError as e:
        raise ConfigError(f"缺少配置项 {e}") from None
    for problem, text in (
            (not config.watched, "没有任何需要监控的地址"),
            (not config.notifiers, "至少要启用一个 notifiers"),
            (len({n.name for n in config.notifiers}) != len(config.notifiers),
             "notifiers 中存在重复的 name"),
            (not config.free, "nodes.free 至少要有一个节点"),
            (not config.paid and not config.free_logs, "需要配置 nodes.paid 或 nodes.free_logs"),
            (config.max_block_range < 1 or min(config.confirmations, config.rescan_blocks) < 0,
             "confirmations、max_block_range 或 rescan_blocks 取值不正确"),
            (config.poll_interval <= 0, "poll_interval 必须大于 0"),
            (not all(re.match(r"https?://", u) for u in
                     [*config.free, *config.free_logs, *([config.paid] if config.paid else [])]),
             "节点地址必须以 http:// 或 https:// 开头")):
        if problem:
            raise ConfigError(text)
    return config


# ---------------------------------------------------------------- HTTP 与节点

def redact(url):
    """日志里只保留域名，路径和参数中可能带有密钥。"""
    return urllib.parse.urlsplit(url).netloc


class Http:
    def __init__(self, min_interval=0.0, attempts=2, backoff=1.0, timeout=20):
        self.min_interval, self.attempts = min_interval, attempts
        self.backoff, self.timeout = backoff, timeout
        self._last = {}

    def json(self, url, body, before=None):
        """before: 每次真正发出请求前调用，用于计费统计。"""
        headers = {"Content-Type": "application/json", "User-Agent": "address-monitor/1.0"}
        data, host = json.dumps(body).encode(), redact(url)
        for attempt in range(1, self.attempts + 1):
            time.sleep(max(0.0, self._last.get(host, 0) + self.min_interval - time.monotonic()))
            wait = self.backoff * 2 ** (attempt - 1)
            if before:
                before()
            try:
                request = urllib.request.Request(url, data, headers)
                with urllib.request.urlopen(request, timeout=self.timeout) as response:
                    return json.load(response)
            except urllib.error.HTTPError as e:
                with e:
                    detail = e.read(200).decode("utf-8", "replace")
                error = f"HTTP {e.code}: {detail}"
                if e.code != 429 and e.code < 500:
                    raise SourceError(f"{host} {error}") from None
                retry_after = e.headers.get("Retry-After", "")
                if retry_after.isdigit():
                    wait = max(wait, min(int(retry_after), 60))
            except http.client.InvalidURL:  # 原始报错会带出地址里的密钥
                raise SourceError(f"{host} 的地址格式不正确，请检查是否多了空格") from None
            except (OSError, ValueError, http.client.HTTPException) as e:
                error = f"{type(e).__name__}: {str(e).replace(url, host)}"
            finally:
                self._last[host] = time.monotonic()
            if attempt < self.attempts:
                time.sleep(wait)
        raise SourceError(f"{host} 请求失败: {error}")


class Nodes:
    """在免费和付费节点之间分配请求，一个节点失败就换下一个。"""

    def __init__(self, config, store, http=None):
        self.config, self.store = config, store
        self.http = http or Http(min_interval=0.1)
        self.paid_error = None   # 付费节点最近一次的错误，成功后清空
        self._turn = 0

    def paid_available(self):
        return bool(self.config.paid) and self.store.usage() < self.config.paid_daily_limit

    def _candidates(self, route):
        paid = [self.config.paid] if self.paid_available() else []
        if route == "logs":
            return paid + self.config.free_logs
        # 轮流使用免费节点分散压力；历史余额等免费节点查不到时才用付费节点
        free = self.config.free
        self._turn = (self._turn + 1) % len(free)
        return free[self._turn:] + free[:self._turn] + paid

    def batch(self, calls, route="free", validate=None):
        """执行一组 (方法, 参数)，按顺序返回结果。必须全部成功，否则换节点。"""
        errors, answered = [], False
        for url in self._candidates(route):
            paid = url == self.config.paid
            try:
                results = self._send(url, calls, paid)
                if validate:
                    validate(results)
            except Reverted:
                raise
            except SourceError as e:
                answered |= isinstance(e, RpcError)
                errors.append(f"{redact(url)}: {e}")
                if paid:
                    self.paid_error = str(e)
                continue
            if paid:
                self.paid_error = None
            return results
        message = "; ".join(errors) or "没有可用的节点（付费节点可能已达到每日上限）"
        raise (RpcError if answered else SourceError)(message)

    def _send(self, url, calls, paid=False):
        results = []
        for start in range(0, len(calls), RPC_BATCH):
            part = calls[start:start + RPC_BATCH]
            body = [{"jsonrpc": "2.0", "id": i, "method": method, "params": params}
                    for i, (method, params) in enumerate(part)]
            reply = self.http.json(url, body if len(part) > 1 else body[0],
                                   (lambda n=len(part): self.store.add_usage(n)) if paid else None)
            replies = reply if isinstance(reply, list) else [reply]
            by_id = {r.get("id"): r for r in replies if isinstance(r, dict)}
            for r in by_id.values():
                if r.get("error"):
                    text = str(r["error"])[:200]
                    raise (Reverted if "revert" in text else RpcError)(text)
            for i in range(len(part)):
                if by_id.get(i, {}).get("result") is None:
                    raise SourceError(f"{part[i][0]} 没有返回结果")
                results.append(by_id[i]["result"])
        return results

    def call(self, method, params, route="free", validate=None):
        return self.batch([(method, params)], route,
                          validate and (lambda results: validate(results[0])))[0]


# ---------------------------------------------------------------- 链上数据

@dataclass
class Transfer:
    tx: str           # 无法确定具体交易时为空
    index: str        # 代币为日志序号，BNB 为 native，合约内部转账为 internal:地址
    block: int
    timestamp: int
    symbol: str
    amount: Decimal
    sender: str       # 合约内部转账的对方地址未知，为空
    recipient: str
    contract: str = ""    # 代币合约，BNB 为空
    visible: bool = True  # 疑似垃圾代币为 False，只记录不提醒


@dataclass(frozen=True)
class State:
    balance: int
    nonce: int


def decode_symbol(data):
    raw = bytes.fromhex(data[2:])
    if len(raw) > 64:
        raw = raw[64:64 + int.from_bytes(raw[32:64], "big")]
    text = unicodedata.normalize("NFKC", raw.rstrip(b"\0").decode("utf-8", "replace"))
    # 垃圾代币常把钓鱼网址写进名称，这里拆掉，避免在 Telegram 里变成可点击的链接
    text = re.sub(r"[./:@\s]+", "·", "".join(c for c in text if c.isprintable()).strip())
    return text[:20]


def word(value):
    """编码成 32 字节的合约参数。"""
    return f"{value:064x}" if isinstance(value, int) else value[2:].rjust(64, "0")


class TokenBook:
    """查询并缓存代币信息，判断未知代币是否有真实的流动性。"""

    def __init__(self, config, nodes, store):
        self.config, self.nodes, self.store = config, nodes, store
        self.listed = {t.contract: t for t in config.tokens}

    def info(self, contract):
        if contract in self.listed:
            return self.listed[contract]
        if cached := self.store.token(contract):
            return Token(cached[0], contract, cached[1])
        try:
            decimals = self._read(contract, DECIMALS_CALL, lambda data: int(data, 16))
            symbol = self._read(contract, SYMBOL_CALL, decode_symbol) or "未知代币"
        except RpcError:  # 节点答复了错误，这次按未知处理，不缓存
            return Token("未知代币", contract, None)
        if decimals is not None and not 0 <= decimals <= 36:
            decimals = None
        self.store.save_token(contract, symbol, decimals)
        return Token(symbol, contract, decimals)

    def _read(self, contract, data, parse):
        try:
            return parse(self._call(contract, data))
        except (Reverted, ValueError):
            return None

    def _call(self, contract, data):
        return self.nodes.call(*self._query(contract, data))

    @staticmethod
    def _query(contract, data):
        return "eth_call", [{"to": contract, "data": data}, "latest"]

    def liquid(self, contract):
        cached = self.store.liquidity(contract)
        if cached is None:
            try:
                cached = self.has_pool(contract)
            except RpcError:
                return False
            self.store.save_liquidity(contract, cached)
        return cached

    def has_pool(self, contract):
        """任意一个 PancakeSwap V2/V3 池子里有足够的计价币，就认为有真实流动性。"""
        quotes = [t for t in self.config.tokens
                  if t.quote and t.min_liquidity > 0 and t.contract != contract]
        calls, owners = [], []
        for quote in quotes:
            pair = word(contract) + word(quote.contract)
            calls.append(self._query(self.config.v2_factory, GET_PAIR + pair))
            calls += [self._query(self.config.v3_factory, GET_POOL + pair + word(fee))
                      for fee in self.config.v3_fees]
            owners += [quote] * (1 + len(self.config.v3_fees))
        if not calls:
            return False
        pools = [(quote, "0x" + result[-40:]) for quote, result in
                 zip(owners, self.nodes.batch(calls)) if int(result, 16)]
        if not pools:
            return False
        balances = self.nodes.batch([self._query(quote.contract, BALANCE_OF + word(pool))
                                     for quote, pool in pools])
        return any(Decimal(int(balance, 16)).scaleb(-quote.decimals) >= quote.min_liquidity
                   for (quote, _), balance in zip(pools, balances))


def parse_log(entry):
    """解析代币转账日志，返回 (合约, 转出方, 转入方, 原始数量)。

    任何合约都能发出格式古怪的日志，因此不符合标准的一律跳过，不能让它中断扫描。
    NFT 转账有 4 个 topics，也会被跳过。金额为 0 的转账是常见的"地址投毒"手法。
    """
    topics, data = entry["topics"], entry["data"][2:66]
    if len(topics) != 3 or topics[0] != TRANSFER_TOPIC or entry.get("removed") or len(data) != 64:
        return None
    sender, recipient = ("0x" + t[-40:].lower() for t in topics[1:])
    amount = int(data, 16)
    if not amount or sender == recipient:
        return None
    return entry["address"].lower(), sender, recipient, amount


class Chain:
    def __init__(self, config, nodes, store):
        self.config, self.nodes, self.store = config, nodes, store
        self.book = TokenBook(config, nodes, store)

    def confirmed_head(self):
        def fresh(block):
            age = time.time() - int(block["timestamp"], 16)
            if age > STALE_SECONDS:
                raise SourceError(f"最新区块是 {int(age)} 秒前的，节点可能卡住了，或本机时间不准")

        block = self.nodes.call("eth_getBlockByNumber", ["latest", False], validate=fresh)
        return int(block["number"], 16) - self.config.confirmations

    # ---- 代币日志：按地址查询，不限代币

    def logs(self, first, last, topics):
        """查询日志。节点拒绝时把区块范围对半拆分再试。"""
        try:
            return self.nodes.call("eth_getLogs", [{
                "fromBlock": hex(first), "toBlock": hex(last), "topics": topics}], "logs")
        except RpcError:
            if first == last:
                raise
            middle = (first + last) // 2
            return self.logs(first, middle, topics) + self.logs(middle + 1, last, topics)

    def token_transfers(self, first, last):
        padded = ["0x" + word(a) for a in self.config.watched]
        entries = {}
        for i in range(0, len(padded), TOPIC_BATCH):
            batch = padded[i:i + TOPIC_BATCH]
            for topics in ([TRANSFER_TOPIC, batch], [TRANSFER_TOPIC, None, batch]):
                for entry in self.logs(first, last, topics):
                    if parse_log(entry) and not self.store.known(
                            entry["transactionHash"], str(int(entry["logIndex"], 16))):
                        entries[int(entry["blockNumber"], 16), int(entry["logIndex"], 16)] = entry
        entries = [entries[key] for key in sorted(entries)]
        # 日志里没有交易发起人，要另外查。按区块和位置查询，不依赖节点的交易索引
        places = list(dict.fromkeys((e["blockNumber"], e["transactionIndex"]) for e in entries))
        origins = dict(zip(places, self.nodes.batch(
            [("eth_getTransactionByBlockNumberAndIndex", list(p)) for p in places]))) if places else {}
        return [self._token(e, origins[e["blockNumber"], e["transactionIndex"]]["from"].lower(),
                            self._log_time(e)) for e in entries]

    def _token(self, entry, origin, timestamp):
        contract, sender, recipient, amount = parse_log(entry)
        token = self.book.info(contract)
        # 任何人都能发假币，并伪造"从你的地址转出"的记录。未知代币必须是监控地址自己
        # 操作的，或者有真实流动性，才会提醒
        own = origin in self.config.watched and origin in (sender, recipient)
        visible = contract in self.book.listed or own or self.book.liquid(contract)
        return Transfer(entry["transactionHash"], str(int(entry["logIndex"], 16)),
                        int(entry["blockNumber"], 16), timestamp, token.symbol,
                        Decimal(amount).scaleb(-(token.decimals or 0)), sender, recipient,
                        contract, visible)

    def _log_time(self, entry):
        stamp = entry.get("blockTimestamp")
        if not stamp:
            stamp = self.nodes.call("eth_getBlockByNumber", [entry["blockNumber"], False])["timestamp"]
        return int(stamp, 16)

    # ---- 钱包：盯余额和交易序号，有变化再定位到具体区块，读取其中的交易

    def states(self, queries):
        """queries: [(地址, 区块)]，按顺序返回对应的 State。"""
        calls = []
        for address, block in queries:
            calls += [("eth_getBalance", [address, hex(block)]),
                      ("eth_getTransactionCount", [address, hex(block)])]
        values = [int(v, 16) for v in self.nodes.batch(calls)] if calls else []
        return [State(*values[i:i + 2]) for i in range(0, len(values), 2)]

    def wallet_transfers(self, intervals):
        """找出每个地址在 (first, last] 之间的 BNB 转账，以及自己发起的代币转账。

        intervals: [(地址, first, 起点状态, last, 终点状态)]
        返回 {地址: 转账列表或异常}，一个地址出错不影响其他地址。
        """
        try:
            located = self._locate(intervals)
        except SourceError as e:
            lasting = isinstance(e, TooManyChanges) or any(
                last - first > HISTORY_BLOCKS for _, first, _, last, _ in intervals)
            if not lasting and not isinstance(e, RpcError):
                return {interval[0]: e for interval in intervals}  # 临时故障，下一轮重试
            if len(intervals) > 1:  # 逐个地址重试，找出真正有问题的那个
                results = {}
                for interval in intervals:
                    results.update(self.wallet_transfers([interval]))
                return results
            address, first, before, last, after = intervals[0]
            if not lasting:
                return {address: e}
            log.warning("%s: 无法定位 %d-%d 之间的明细，只报告余额净变动: %s",
                        address, first, last, e)
            return {address: self._summary(address, last, after.balance - before.balance)}
        results = {interval[0]: [] for interval in intervals}
        blocks, receipts = self._prefetch(located)
        for address, number, before, after in sorted(located, key=lambda x: x[1]):
            if isinstance(results[address], Exception):
                continue
            try:
                if number not in blocks:
                    blocks[number] = self.nodes.call("eth_getBlockByNumber", [hex(number), True])
                results[address] += self._explain(address, number, blocks[number], receipts,
                                                  before, after)
            except FAILURES as e:
                results[address] = e
        return results

    def _prefetch(self, located):
        """批量读取需要的区块和回执。失败也没关系，后面会逐个重试。"""
        blocks, receipts = {}, {}
        try:
            numbers = sorted({number for _, number, _, _ in located})
            for i in range(0, len(numbers), BLOCK_BATCH):
                part = numbers[i:i + BLOCK_BATCH]
                blocks.update(zip(part, self.nodes.batch(
                    [("eth_getBlockByNumber", [hex(n), True]) for n in part])))
            hashes = list(dict.fromkeys(
                tx["hash"] for address, number, _, _ in located
                for tx in self._related(blocks[number], address)))
            receipts.update(zip(hashes, self._receipts(hashes)))
        except SourceError as e:
            log.debug("批量读取失败，改为逐个读取: %s", e)
        return blocks, receipts

    @staticmethod
    def _related(block, address):
        return [t for t in block["transactions"]
                if address in (t["from"].lower(), (t.get("to") or "").lower())]

    def _receipts(self, hashes):
        return self.nodes.batch([("eth_getTransactionReceipt", [h]) for h in hashes]) if hashes else []

    def _locate(self, intervals):
        """二分查找状态发生变化的区块。所有地址同步推进，每一层只需一次批量查询。"""
        found, steps = [], {}
        while intervals:
            pending = []
            for address, low, before, high, after in intervals:
                if before == after:
                    continue
                if high - low == 1:
                    found.append((address, high, before, after))
                    continue
                steps[address] = steps.get(address, 0) + 1
                if steps[address] > MAX_LOCATE_STEPS:
                    raise TooManyChanges(f"变动过于频繁，已查询 {MAX_LOCATE_STEPS} 次")
                pending.append((address, low, before, high, after))
            middles = self.states([(a, (low + high) // 2) for a, low, _, high, _ in pending])
            intervals = []
            for (address, low, before, high, after), state in zip(pending, middles):
                middle = (low + high) // 2
                intervals += [(address, low, before, middle, state),
                              (address, middle, state, high, after)]
        return found

    def _explain(self, address, number, block, receipts, before, after):
        """用区块内的交易解释余额变化，剩余部分就是合约内部转账。"""
        timestamp = int(block["timestamp"], 16)
        related = self._related(block, address)
        missing = [t["hash"] for t in related if t["hash"] not in receipts]
        receipts.update(zip(missing, self._receipts(missing)))
        found, own, rest = [], [], after.balance - before.balance
        for tx in related:
            receipt = receipts[tx["hash"]]
            success = int(receipt["status"], 16) == 1
            value = int(tx["value"], 16) if success else 0
            sender = tx["from"].lower()
            recipient = (tx.get("to") or receipt.get("contractAddress") or "").lower()
            if sender == address:
                rest += value + int(receipt["gasUsed"], 16) * int(receipt["effectiveGasPrice"], 16)
                if success and tx["input"][:10] not in PLAIN_CALLS:
                    own.append((tx["hash"], receipt))
                for entry in receipt["logs"]:
                    parsed = parse_log(entry)
                    if parsed and not self.config.watched.keys().isdisjoint(parsed[1:3]):
                        found.append(self._token(entry, address, timestamp))
            if recipient == address:
                rest -= value
            if value and sender != recipient:
                found.append(self._native(tx["hash"], "native", number, timestamp, value,
                                          sender, recipient))
        if rest:
            # 尽量关联到地址自己发出的交易，例如卖出代币换回 BNB。
            # 同一区块里有多笔时，取其中兑回了 BNB 的那一笔
            if len(own) > 1:
                own = [(h, r) for h, r in own if any(
                    entry["topics"][:1] == [WITHDRAWAL_TOPIC] for entry in r["logs"])]
            found.append(self._native(
                own[0][0] if len(own) == 1 else "", f"internal:{address}:{number}", number, timestamp,
                abs(rest), "" if rest > 0 else address, address if rest > 0 else ""))
        return found

    def _summary(self, address, last, change):
        if not change:
            return []
        return [self._native("", f"summary:{address}:{last}", last, int(time.time()), abs(change),
                             "" if change > 0 else address, address if change > 0 else "")]

    def _native(self, tx, index, block, timestamp, value, sender, recipient):
        return Transfer(tx, index, block, timestamp, self.config.native.symbol,
                        Decimal(value).scaleb(-self.config.native.decimals), sender, recipient)


# ---------------------------------------------------------------- 存储

class Store:
    """扫描进度、交易、待发通知和付费用量都保存在 SQLite 中，重启后从断点继续。"""

    def __init__(self, path):
        self.db = sqlite3.connect(path)
        used = self.db.execute("SELECT 1 FROM sqlite_master WHERE name = 'transfers'").fetchone()
        if used and self.db.execute("PRAGMA user_version").fetchone()[0] != DB_VERSION:
            self.db.close()
            raise ConfigError(f"{path} 是旧版本程序的数据库，请在配置里把 database 改成新的文件名")
        self.db.executescript(f"PRAGMA user_version = {DB_VERSION};" + """
            CREATE TABLE IF NOT EXISTS token_cursor (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                start_block INTEGER NOT NULL, next_block INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS states (
                address TEXT PRIMARY KEY, block INTEGER NOT NULL,
                balance TEXT NOT NULL, nonce INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS transfers (
                id INTEGER PRIMARY KEY, tx TEXT NOT NULL, idx TEXT NOT NULL,
                block INTEGER NOT NULL, timestamp INTEGER NOT NULL, symbol TEXT NOT NULL,
                amount TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
                contract TEXT NOT NULL, visible INTEGER NOT NULL, UNIQUE (tx, idx));
            CREATE TABLE IF NOT EXISTS tokens (
                contract TEXT PRIMARY KEY, symbol TEXT NOT NULL, decimals INTEGER);
            CREATE TABLE IF NOT EXISTS liquidity (
                contract TEXT PRIMARY KEY, ok INTEGER NOT NULL, checked_at INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS deliveries (
                transfer_id INTEGER NOT NULL REFERENCES transfers(id), notifier TEXT NOT NULL,
                sent_at INTEGER, PRIMARY KEY (transfer_id, notifier));
            CREATE INDEX IF NOT EXISTS pending ON deliveries (notifier) WHERE sent_at IS NULL;
            CREATE TABLE IF NOT EXISTS paid_usage (day TEXT PRIMARY KEY, requests INTEGER NOT NULL);
        """)

    def cursor(self):
        return self.db.execute("SELECT start_block, next_block FROM token_cursor").fetchone()

    def init_cursor(self, block):
        with self.db:
            self.db.execute("INSERT INTO token_cursor VALUES (1, ?, ?)", (block, block))

    def known(self, tx, index):
        return self.db.execute("SELECT 1 FROM transfers WHERE tx = ? AND idx = ?",
                               (tx, index)).fetchone() is not None

    def token(self, contract):
        return self.db.execute("SELECT symbol, decimals FROM tokens WHERE contract = ?",
                               (contract,)).fetchone()

    def save_token(self, contract, symbol, decimals):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO tokens VALUES (?, ?, ?)",
                            (contract, symbol, decimals))

    def liquidity(self, contract):
        row = self.db.execute("SELECT ok FROM liquidity WHERE contract = ? AND checked_at > ?",
                              (contract, int(time.time()) - LIQUIDITY_TTL)).fetchone()
        return bool(row[0]) if row else None

    def save_liquidity(self, contract, ok):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO liquidity VALUES (?, ?, ?)",
                            (contract, int(ok), int(time.time())))

    def states(self):
        return {a: (block, State(int(balance), nonce)) for a, block, balance, nonce in
                self.db.execute("SELECT address, block, balance, nonce FROM states")}

    def save(self, transfers, notifiers, next_block=None, states=None):
        """交易、待发通知和扫描进度在同一个事务里提交，中途崩溃也不会漏。

        states: {地址: (区块, State)}
        """
        added = 0
        with self.db:
            for t in transfers:
                row = self.db.execute(
                    "INSERT OR IGNORE INTO transfers (tx, idx, block, timestamp, symbol, amount,"
                    " sender, recipient, contract, visible) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (t.tx, t.index, t.block, t.timestamp, t.symbol, format(t.amount, "f"),
                     t.sender, t.recipient, t.contract, int(t.visible)))
                if row.rowcount:
                    added += 1
                    self.db.executemany("INSERT INTO deliveries VALUES (?, ?, NULL)",
                                        [(row.lastrowid, n) for n in notifiers])
            if next_block is not None:
                self.db.execute("UPDATE token_cursor SET next_block = ?", (next_block,))
            self.db.executemany(
                "INSERT OR REPLACE INTO states VALUES (?, ?, ?, ?)",
                [(a, block, str(s.balance), s.nonce) for a, (block, s) in (states or {}).items()])
        return added

    def pending(self, notifier, before):
        """待发通知，同一笔交易的各条记录排在一起。before: 只取早于这个时间的交易。"""
        rows = self.db.execute(
            "SELECT t.id, t.tx, t.idx, t.block, t.timestamp, t.symbol, t.amount, t.sender,"
            " t.recipient, t.contract, t.visible"
            " FROM deliveries d JOIN transfers t ON t.id = d.transfer_id"
            " WHERE d.notifier = ? AND d.sent_at IS NULL AND t.timestamp <= ?"
            " ORDER BY t.block, t.tx, t.id LIMIT ?", (notifier, before, PENDING_LIMIT))
        return [(r[0], Transfer(*r[1:6], Decimal(r[6]), *r[7:10], bool(r[10]))) for r in rows]

    def mark_sent(self, notifier, ids):
        with self.db:
            self.db.executemany(
                "UPDATE deliveries SET sent_at = ? WHERE notifier = ? AND transfer_id = ?",
                [(int(time.time()), notifier, i) for i in ids])

    def hidden(self, since):
        return self.db.execute(
            "SELECT contract, symbol, COUNT(*), MAX(tx) FROM transfers"
            " WHERE NOT visible AND timestamp > ? GROUP BY contract ORDER BY 3 DESC", (since,)).fetchall()

    def usage(self):
        row = self.db.execute("SELECT requests FROM paid_usage WHERE day = date('now')").fetchone()
        return row[0] if row else 0

    def add_usage(self, count):
        with self.db:
            self.db.execute("INSERT INTO paid_usage VALUES (date('now'), ?) ON CONFLICT (day)"
                            " DO UPDATE SET requests = requests + excluded.requests", (count,))


# ---------------------------------------------------------------- 通知

class Notifier:
    def __init__(self, raw, http=None):
        self.raw, self.name = raw, raw.get("name", raw["type"])
        # Telegram 限制同一个群每分钟约 20 条
        self.http = http or Http(min_interval=3.1, attempts=3)

    def send(self, text):
        raise NotImplementedError


class Console(Notifier):
    def send(self, text):
        print(text + "\n", flush=True)


class Telegram(Notifier):
    def send(self, text):
        base = self.raw.get("api_base", "https://api.telegram.org")
        reply = self.http.json(f"{base}/bot{self.raw['token']}/sendMessage",
                               {"chat_id": self.raw["chat_id"], "text": text,
                                "link_preview_options": {"is_disabled": True}})
        if not reply.get("ok"):
            raise SourceError(f"Telegram 拒绝了消息: {reply}")


NOTIFIERS = {"console": (Console, ()), "telegram": (Telegram, ("token", "chat_id"))}


def make_notifier(raw):
    if raw["type"] not in NOTIFIERS:
        raise ConfigError(f"不支持的通知类型 {raw['type']}，可选: {', '.join(NOTIFIERS)}")
    cls, required = NOTIFIERS[raw["type"]]
    for key in required:
        if key not in raw:
            raise ConfigError(f"通知 {raw['type']} 缺少配置项 {key}")
    return cls(raw)


# ---------------------------------------------------------------- 主流程

def short(amount):
    """大于 1 保留 4 位小数，小于 1 保留 4 位有效数字，不用科学计数法。"""
    text = format(amount, ",.4f" if amount >= 1 else f".{3 - amount.adjusted()}f")
    return text.rstrip("0").rstrip(".") if "." in text else text


class Monitor:
    def __init__(self, config, http=None):
        self.config = config
        self.store = Store(config.database)
        self.nodes = Nodes(config, self.store, http)
        self.chain = Chain(config, self.nodes, self.store)
        self.listed = self.chain.book.listed
        self.names = [n.name for n in config.notifiers]
        self.stop = threading.Event()
        self.failing_since, self.alerted, self.limit_day = {}, set(), None

    # ---- 把链上记录整理成消息

    def describe(self, legs):
        """legs: 同一笔交易里的全部记录。有进有出的合并成一条买卖消息，其余逐条列出。"""
        legs = [t for t in legs if t.visible]
        if not any(map(self.notable, legs)):
            return []
        texts, used, watched = [], set(), self.config.watched
        for address in dict.fromkeys(a for t in legs for a in (t.sender, t.recipient) if a in watched):
            mine = [i for i, t in enumerate(legs) if address in (t.sender, t.recipient)]
            net = {}
            for t in (legs[i] for i in mine):
                net[t.contract] = net.get(t.contract, 0) + (
                    t.amount if t.recipient == address else -t.amount)
            symbols = {t.contract: t.symbol for t in legs}
            got = [(c, symbols[c], amount) for c, amount in net.items() if amount > 0]
            paid = [(c, symbols[c], -amount) for c, amount in net.items() if amount < 0]
            if got and paid:
                texts.append(self.trade(address, got, paid, legs[mine[0]]))
                used.update(mine)
        return texts + [self.transfer(t) for i, t in enumerate(legs)
                        if i not in used and self.notable(t)]

    def notable(self, t):
        token = self.config.native if not t.contract else self.listed.get(t.contract)
        return token is None or t.amount >= token.min_amount

    def trade(self, address, got, paid, sample):
        def is_quote(item):
            return not item[0] or (item[0] in self.listed and self.listed[item[0]].quote)

        def total(items):
            text = "、".join(f"{short(amount)} {symbol}" for _, symbol, amount in items[:5])
            return text + (f" 等 {len(items)} 种" if len(items) > 5 else "")

        bought = [x for x in got if not is_quote(x)]
        sold = [x for x in paid if not is_quote(x)]
        if bought and not sold:
            main, other, lines = bought, paid, [f"🟢 买入 {total(bought)}", f"花费: {total(paid)}"]
            if back := [x for x in got if is_quote(x)]:
                lines.append(f"退回: {total(back)}")
        elif sold and not bought:
            main, other, lines = sold, got, [f"🔴 卖出 {total(sold)}", f"收到: {total(got)}"]
            if extra := [x for x in paid if is_quote(x)]:
                lines.append(f"另付: {total(extra)}")
        else:
            main, other = got + paid, []
            lines = ["🔁 兑换", f"付出: {total(paid)}", f"收到: {total(got)}"]
        if len(main) == len(other) == 1:
            lines.append(f"均价: {short(other[0][2] / main[0][2])} {other[0][1]}")
        lines[0] += f"（{self.config.chain_name}）"
        lines.insert(1, f"钱包: {self.who(address)}")
        lines += [self.contract_line(contract, symbol) for contract, symbol, _ in main[:5]
                  if contract and contract not in self.listed]
        return "\n".join(lines + self.footer(sample))

    def transfer(self, t):
        watched = self.config.watched
        incoming, outgoing = t.recipient in watched, t.sender in watched
        title = "🔁 内部互转" if incoming and outgoing else "📥 转入" if incoming else "📤 转出"
        if t.index.startswith("summary:"):
            title += "（停机或变动频繁期间的净变动，明细请看链接）"
        lines = [f"{title} {short(t.amount)} {t.symbol}（{self.config.chain_name}）",
                 f"从: {self.who(t.sender)}", f"到: {self.who(t.recipient)}"]
        if t.contract and t.contract not in self.listed:
            lines.append(self.contract_line(t.contract, t.symbol))
        return "\n".join(lines + self.footer(t))

    def who(self, address):
        label = self.config.watched.get(address)
        return (address or "合约内部转账") + (f"（{label}）" if label else "")

    def contract_line(self, contract, symbol):
        line = f"合约: {contract}"
        trusted = {t.symbol.casefold() for t in [*self.config.tokens, self.config.native]}
        if symbol.casefold() in trusted:
            line += f"（⚠️ 与 {symbol} 同名，但不是可信名单里的合约）"
        if self.chain.book.info(contract).decimals is None:
            line += "（⚠️ 读不到精度，数量为最小单位）"
        return line

    def footer(self, t):
        when = datetime.fromtimestamp(t.timestamp,
                                      timezone(timedelta(hours=self.config.utc_offset_hours)))
        link = (self.config.tx_url.replace("{tx}", t.tx) if t.tx else
                self.config.address_url.replace("{address}", t.recipient or t.sender))
        return [f"时间: {when:%Y-%m-%d %H:%M:%S}", link]

    # ---- 扫描

    def scan_logs(self, head):
        """从上次的位置扫描到最新确认区块，每一段成功后才推进进度。

        节点偶尔会对日志查询静默返回空列表，因此每轮都重扫最近 rescan_blocks 个区块。
        已记录的交易由数据库唯一键去重，不会重复通知。
        """
        state = self.store.cursor()
        if state is None:
            start = self.config.start_block
            start = head + 1 if start is None else start
            self.store.init_cursor(start)
            log.info("代币日志: 首次运行，从区块 %d 开始监控", start)
            state = (start, start)
        start_block, position = state
        if position > head:
            return
        first = max(start_block, position - self.config.rescan_blocks)
        while first <= head and not self.stop.is_set():
            last = min(first + self.config.max_block_range - 1, head)
            added = self.store.save(self.chain.token_transfers(first, last), self.names,
                                    next_block=max(last + 1, position))
            log.info("代币日志: 已扫描 %d-%d，新记录 %d 条，落后 %d 个区块",
                     first, last, added, head - last)
            first = last + 1

    def scan_wallets(self, head):
        known, addresses = self.store.states(), list(self.config.watched)
        current = dict(zip(addresses, self.chain.states([(a, head) for a in addresses])))
        unchanged, changed, added, errors = {}, [], 0, []
        for address, state in current.items():
            block, old = known.get(address, (head - 1, state))  # 新地址以当前余额为起点
            if block >= head:
                continue
            if old == state:
                unchanged[address] = (head, state)
            else:
                changed.append((address, block, old, head, state))
        for address, found in self.chain.wallet_transfers(changed).items():
            if isinstance(found, Exception):  # 不推进这个地址的进度，也不影响其他地址
                errors.append(f"{address}: {type(found).__name__}: {found}")
            else:
                added += self.store.save(found, self.names,
                                         states={address: (head, current[address])})
        self.store.save([], self.names, states=unchanged)
        log.info("钱包: 已检查 %d 个地址到区块 %d，新记录 %d 条", len(current), head, added)
        if errors:
            raise SourceError("; ".join(errors))

    def deliver(self, before=None):
        for notifier in self.config.notifiers:
            try:
                while self._deliver(notifier, before or int(time.time()) + STALE_SECONDS):
                    pass
            except SourceError as e:
                log.error("通知 %s 发送失败，下一轮会重试: %s", notifier.name, e)

    def _deliver(self, notifier, before):
        """发送一批通知。返回是否还有剩余。"""
        rows = self.store.pending(notifier.name, before)
        groups = [list(g) for _, g in itertools.groupby(rows, key=lambda r: r[1].tx or r[0])]
        more = len(rows) == PENDING_LIMIT
        if more and len(groups) > 1:
            groups.pop()  # 最后一笔交易可能没取完整，留到下一批
        batch, ids, size, quiet = [], [], 0, 0
        for group in groups:
            texts = self.describe([t for _, t in group])
            quiet += not texts
            for text in texts:
                length = len(text.encode()) + 2
                if batch and size + length > MAX_MESSAGE_BYTES:
                    self._flush(notifier, batch, ids)
                    batch, ids, size = [], [], 0
                batch.append(text)
                size += length
            ids += [ident for ident, _ in group]  # 整笔交易都进了消息，才算已发送
        self._flush(notifier, batch, ids)
        if quiet:
            log.info("通知 %s: 过滤了 %d 笔小额或疑似垃圾代币的交易", notifier.name, quiet)
        return more

    def _flush(self, notifier, batch, ids):
        if batch:
            notifier.send("\n\n".join(batch))
        self.store.mark_sent(notifier.name, ids)

    def broadcast(self, text):
        for notifier in self.config.notifiers:
            try:
                notifier.send(text)
            except SourceError as e:
                log.error("通知 %s 发送失败: %s", notifier.name, e)

    def health(self, name, error, impact):
        """记录一个环节的状态，持续失败时告警一次，恢复后再通知一次。"""
        if error is None:
            self.failing_since.pop(name, None)
            if name in self.alerted:
                self.alerted.discard(name)
                self.broadcast(f"✅ 监控恢复：{name}")
            return
        log.error("%s 失败: %s", name, error)
        now = time.monotonic()
        down = now - self.failing_since.setdefault(name, now)
        if name not in self.alerted and down >= self.config.alert_after_seconds:
            self.alerted.add(name)
            self.broadcast(f"⚠️ 监控异常：{name} 已连续失败 {int(down // 60)} 分钟。{impact}")

    def _step(self, name, action, *args):
        error = result = None
        try:
            result = action(*args)
        except FAILURES as e:
            error = f"{type(e).__name__}: {e}"
        self.health(name, error, "期间不会有相应的提醒，恢复后会自动补扫。")
        return error is None, result

    def tick(self):
        """执行一轮扫描，各环节互不影响。返回是否全部成功。"""
        ok, head = self._step("读取最新区块", self.chain.confirmed_head)
        if ok:
            ok &= self._step("代币日志扫描", self.scan_logs, head)[0]
            ok &= self._step("钱包扫描", self.scan_wallets, head)[0]
        if self.config.paid:
            self._check_paid()
        self.deliver(None if ok else int(time.time()) - HOLD_SECONDS)
        return ok

    def _check_paid(self):
        fallback = ("已自动改用免费节点。" if self.config.free_logs else
                    "没有配置备用节点，由别人发起的代币转账暂时不会提醒。")
        if not self.nodes.paid_available():
            today = datetime.now(timezone.utc).date()
            if self.limit_day != today:
                self.limit_day = today
                self.broadcast(f"⚠️ 付费节点今日请求已达上限 {self.config.paid_daily_limit} 次，{fallback}")
            return
        self.health("付费节点", self.nodes.paid_error, f"{fallback}请检查余额和密钥。")

    def run(self):
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: self.stop.set())
        while not self.stop.is_set():
            self.tick()
            self.stop.wait(self.config.poll_interval)
        log.info("已停止，进度已保存")


# ---------------------------------------------------------------- 自检

def daily_paid_requests(config):
    if not config.paid:
        return 0
    batches = -(-len(config.watched) // TOPIC_BATCH)
    return round(86400 / config.poll_interval) * 2 * batches


def check(monitor):
    """逐项自检，返回发现的问题列表。"""
    config, nodes, chain, problems = monitor.config, monitor.nodes, monitor.chain, []
    some_address = next(iter(config.watched))
    print(f"监控 {len(config.watched)} 个地址的 {config.native.symbol} 和所有代币")
    head = None
    for url in config.free:
        try:
            chain_id, latest = nodes._send(url, [("eth_chainId", []), ("eth_blockNumber", [])])
            if int(chain_id, 16) != config.chain_id:
                raise SourceError(f"链 ID 是 {int(chain_id, 16)}，不是 {config.chain_id}")
            head = int(latest, 16) - config.confirmations
            nodes._send(url, [("eth_getBalance", [some_address, hex(head - 80)])])
            print(f"[免费] {redact(url)} 正常，最新区块 {int(latest, 16)}")
        except FAILURES as e:
            problems.append(f"免费节点 {redact(url)}: {e}")
    try:
        codes = nodes.batch([("eth_getCode", [a, "latest"]) for a in config.watched])
        for address, code in zip(config.watched, codes):
            if code != "0x":
                print(f"[注意] {address}（{config.watched[address]}）是合约地址或已委托给合约的钱包。"
                      f"{config.native.symbol} 转入后立即被转走时余额不变，这种情况不会提醒")
    except FAILURES as e:
        problems.append(f"查询地址类型: {e}")
    if head:
        query = {"fromBlock": hex(head - 4), "toBlock": hex(head), "topics": [TRANSFER_TOPIC]}
        targets = [("付费", config.paid)] if config.paid else []
        for kind, url in targets + [("日志备用", u) for u in config.free_logs]:
            try:
                entries = nodes._send(url, [("eth_getLogs", [query])], kind == "付费")[0]
                kinds = len({entry["address"] for entry in entries})
                print(f"[{kind}] {redact(url)} 正常，最近 5 个区块有 {len(entries)} 笔转账，{kinds} 种代币")
                if not kinds:  # 有些节点不报错，只返回空列表，会造成漏单
                    problems.append(f"{redact(url)} 没有返回任何代币转账，可能不支持日志查询，会漏单")
            except FAILURES as e:
                problems.append(f"{kind}节点 {redact(url)}: {e}")
        for token in config.tokens:
            try:
                decimals, symbol = nodes.batch(
                    [("eth_call", [{"to": token.contract, "data": data}, "latest"])
                     for data in (DECIMALS_CALL, SYMBOL_CALL)])
                decimals, symbol = int(decimals, 16), decode_symbol(symbol)
                print(f"[代币] {token.symbol}: 链上名称 {symbol}，精度 {decimals}")
                if decimals != token.decimals:
                    problems.append(f"{token.symbol} 的精度应为 {decimals}，"
                                    f"配置写的是 {token.decimals}，金额会算错")
            except FAILURES as e:
                problems.append(f"代币 {token.symbol}: {e}")
        try:
            quotes = [t for t in config.tokens if t.quote and t.min_liquidity > 0]
            if not any(chain.book.has_pool(t.contract) for t in quotes):
                problems.append("计价币之间查不到流动性，请检查 dex 和 min_liquidity 配置")
            else:
                print("[流动性] PancakeSwap 查询正常")
        except FAILURES as e:
            problems.append(f"流动性查询: {e}")
    if config.paid:
        daily = daily_paid_requests(config)
        print(f"[费用] 付费节点每天约 {daily} 次请求，约 ${daily * config.paid_price:.3f}/天；"
              f"每日上限 {config.paid_daily_limit} 次，今天已用 {monitor.store.usage()} 次")
        if daily > config.paid_daily_limit:
            problems.append(f"预计用量 {daily} 次/天超过每日上限 {config.paid_daily_limit} 次")
    else:
        print("[费用] 没有配置付费节点，全部使用免费节点")
    for notifier in config.notifiers:
        try:
            notifier.send("✅ 地址监控测试消息：通知渠道工作正常。")
            print(f"[通知] {notifier.name} 测试消息已发送")
        except SourceError as e:
            problems.append(f"通知 {notifier.name}: {e}")
    return problems


def main():
    parser = argparse.ArgumentParser(description="BSC 钱包地址监控")
    parser.add_argument("command", choices=["check", "once", "run", "hidden"])
    parser.add_argument("-c", "--config", default="config.toml")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = load_config(args.config)
    except ConfigError as e:
        sys.exit(f"配置错误: {e}")
    try:
        monitor = Monitor(config)
    except ConfigError as e:
        sys.exit(f"配置错误: {e}")
    if args.command == "hidden":
        rows = monitor.store.hidden(time.time() - 7 * 86400)
        print(f"最近 7 天隐藏了 {len(rows)} 种代币。确认是正常代币的，可加入配置的 [[tokens]]")
        for contract, symbol, count, tx in rows:
            print(f"{symbol}  {count} 笔  {contract}  {config.tx_url.replace('{tx}', tx)}")
        return
    if args.command == "check":
        problems = check(monitor)
        for problem in problems:
            print(f"❌ {problem}")
        print("自检未通过" if problems else "✅ 自检通过")
        sys.exit(bool(problems))
    if args.command == "once":
        sys.exit(not monitor.tick())
    monitor.run()


if __name__ == "__main__":
    main()
