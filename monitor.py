#!/usr/bin/env python3
"""EVM 钱包地址监控：识别所有代币的买入、卖出和转账，推送通知。支持 BSC、以太坊、Base 等多条链。

只读取公开的链上数据，不需要、也绝不应该配置私钥或助记词。
仅依赖 Python 3.11+ 标准库；Python 3.10 需要另外安装 tomli。

节点分工:
    免费公共节点  盯余额和交易序号，读取相关交易；快速扫描代币日志（请求多，但不花钱）
    付费节点      定时按监控地址核对代币日志，补上免费节点漏掉的（请求少，要求可靠）

用法:
    python3 monitor.py check   # 自检：节点、代币信息、费用估算，并发送一条测试通知
    python3 monitor.py once    # 扫描一轮后退出
    python3 monitor.py run     # 持续运行
    python3 monitor.py hidden  # 列出最近 7 天被当作垃圾隐藏的代币，检查有没有误伤
"""
import argparse
import base64
import collections
import decimal
import functools
import html
import http.client
import itertools
import json
import logging
import os
import re
import signal
import sqlite3
import ssl
import sys
import threading
import time
import unicodedata
import urllib.parse
import urllib.request
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

try:
    import fcntl
except ImportError:  # Windows 上不检查重复启动
    fcntl = None
try:
    import tomllib
except ImportError:  # Python 3.10
    try:
        import tomli as tomllib
    except ImportError:
        sys.exit("Python 3.10 需要先安装 tomli：apt install python3-tomli")

log = logging.getLogger("monitor")

# 小数默认只有 28 位精度，大额 Meme 币会被舍入。改的是默认值，各个线程都生效
decimal.DefaultContext.prec = 80
decimal.setcontext(decimal.DefaultContext.copy())

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
# WBNB 与 BNB 互换的事件。它们只发这两种事件，不发 Transfer
DEPOSIT_TOPIC = "0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c"
WITHDRAWAL_TOPIC = "0x7fcf532c15f0a6db0bd6d0e038bea71d30d808c7d98cb3bf7268a95bf5081b65"
DECIMALS_CALL, SYMBOL_CALL = "0x313ce567", "0x95d89b41"
BALANCE_OF, GET_PAIR, GET_POOL = "0x70a08231", "0xe6a43905", "0x1698ee82"
# Aerodrome 查询池子的函数：按是否稳定币对，或按价格刻度间距
GET_POOL_STABLE, GET_POOL_TICK = "0x79bc57d5", "0x28af8d0b"
# Multicall3，各条 EVM 链上地址相同。公共节点限制合约查询和批量请求，必须合并成一次调用
OWNER_OF = "0x6352211e"
# V3 仓位合约的事件：增加、减少流动性和领取，第一个参数都是仓位编号
NFT_EVENTS = {"0x3067048beee31b25b2f1681f88dac838c8bba36af25bfb2b7cf7473a5847e35f": "add",
              "0x26f6a048ee9138f2c0ce266f322cb99228e8d619ae2bff30c67f8dcf9d2377b4": "remove",
              "0x40d0efd1a53d60ecbf40971b9daf7dc90178c3aadc7aab1765632738fa8b8f01": "collect"}
MULTICALL, AGGREGATE = "0xca11bde05977b3631167028862be2a173976ca11", "0x82ad56cb"
GET_BALANCE = "0x4d2301cc"
# 流动性池的事件。V3 类（Uniswap、PancakeSwap、Sushi、Aerodrome Slipstream）各家格式相同，V2 类也是
V3_MINT = "0x7a53080ba414158be7ec69b987b5fb7d07dee101fe85488f0853ae16239d0bde"
V3_BURN = "0x0c396cd989a39f4459b5fa1aed6a9a8dcdbc45908acfd67e028cd568da98982c"
V3_COLLECT = "0x70935338e69775456a85ddef226c395fb668b63fa0115f5f20610b388e6ca9c0"
V2_MINT = "0x4c209b5fc8ad50758f13e2e1088ba56a560dff690a1c6fef26394f4c03821c4f"
V2_BURN = "0xdccd412f0b1252819cb1fd330b93224ca42612892bb3f4f789976e6d81936496"
SOLIDLY_BURN = "0x5d624aa9c148153ab3446c1b154f660ee7701e549fe9b62dab7171b1c80e6fa2"
TOKEN0, TOKEN1, POOL_FEE = "0x0dfe1681", "0xd21220a7", "0xddca3f43"
SLOT0 = "0x3850c7bd"      # V3 类池子的当前价格
# 不会带来主币、也不是流动性操作的调用：普通转账、approve、transfer、transferFrom
PLAIN_CALLS = ("0x", "0x095ea7b3", "0xa9059cbb", "0x23b872dd")
TOPIC_BATCH = 100         # 单次日志查询最多带多少个地址
RPC_BATCH = 50            # 单个批量请求最多包含多少个查询
CALL_BATCH = 200          # 一次 Multicall 最多合并多少个合约查询
BLOCK_BATCH = 5           # 完整区块约 100KB，单个批量请求最多取这么多个
SMALL_GAP = 8             # 间隔不超过这么多个区块时，一次查完中间所有区块，不再二分
STALE_SECONDS = 120       # 最新区块比当前时间早这么多，就认为节点卡住了
BENCH_SECONDS = 30        # 免费节点出故障后，至少多久排在最后。故障越久，排得越久
DEAD_SECONDS = 600        # 节点连续故障这么久，就当它已经失效
RECENT_BLOCKS = 100       # 间隔在这以内的地址先处理，不受停机较久的地址拖累
NONCE_SECONDS = 10        # 交易序号多久核对一次，补上余额恰好没变的情况
MAX_SPLITS = 10           # 日志查询最多连续减半多少次
VERIFY_BLOCKS = 500000    # 付费节点最多回头核对多少个免费节点已扫过的区块
VERIFY_STEPS = 20         # 付费节点每轮最多核对多少段，积压较多时分几轮补完
WALLET_BATCH = 10         # 停机较久的地址每次处理多少个，处理完就保存
EXPLAIN_BATCH = 40        # 一次最多在内存里保留多少个完整区块
STALL_SECONDS = 900       # 某条线这么久没有动静，就退出程序，由 systemd 重启
KEEP_DAYS = 90            # 已发送的记录保留多少天
MAX_TICK = 887272         # V3 价格刻度的上限
FULL_TICK = 880000        # 刻度到这里就相当于没有边界。各种费率的全区间略有不同
MAX_LOCATE_STEPS = 500    # 定位一个地址的余额变动时最多查询多少次
MAX_MESSAGE_BYTES = 3500  # Telegram 单条消息上限为 4096 字符
LIQUIDITY_TTL = 3600      # 有流动性的结果缓存多久（秒）
NO_LIQUIDITY_TTL = 300    # 没有流动性的结果缓存多久，新币随时可能加池子
RETRY_SECONDS = 15        # 某个通知渠道发送失败后，多久再试
HOLD_SECONDS = 120        # 一笔交易的记录没凑齐时，入库后最多等多久再通知
MERGE_SECONDS = 60        # 同一仓位在这段时间内的多次加仓合并成一条
MASS_TRANSFERS = 100      # 一笔交易把同一种未知代币转给这么多个地址，视为群发空投
DUST = Decimal("1e-9")    # 低于这个数量的代币视为粉尘
GIVE_UP_SECONDS = 1800    # 一个地址持续定位失败这么久后，放弃明细，改报余额净变动
PENDING_LIMIT = 500
SEPARATE = 5              # 待发的提醒不超过这么多条时，每条单独一条消息；积压较多时合并发送
PRICE_SECONDS = 60        # 主币的美元价格多久更新一次
PRICE_TTL = 900           # 价格超过这么久没更新，就不再显示美元金额
REPORT_SECONDS = 60       # 没有新记录时，多久写一次运行日志
DB_VERSION = 4


class ConfigError(Exception):
    pass


class SourceError(Exception):
    """数据源不可用，或返回了不完整的数据。"""


class Missing(SourceError):
    """节点没有这项数据，可能太新，也可能已经清理。"""


class RpcError(SourceError):
    """节点明确返回的 JSON-RPC 错误。"""


class Reverted(RpcError):
    """合约执行失败。换节点结果也一样，无需重试。"""


class BatchTooLarge(SourceError):
    """节点不接受这么大的批量请求。"""


class RangeTooLarge(RpcError):
    """日志查询的区块跨度或结果太大，缩小范围后可以重试。"""


class HistoryPruned(RpcError):
    """节点已经清理了这么久以前的状态或日志。"""


class TooManyChanges(SourceError):
    """余额变动次数太多，不再逐笔定位。"""


# 单个环节里可以容忍的错误：记录下来，下一轮重试
FAILURES = (SourceError, LookupError, ValueError, TypeError, ArithmeticError, sqlite3.Error)

# 各家节点的报错文字不统一，只能按关键词归类。判断顺序见 classify
BEHIND = re.compile(r"beyond current head|header not found|unknown block|block not found", re.I)
FAILED = re.compile(r"revert|out of gas|gas required exceeds|invalid opcode|InvalidFEOpcode"
                    r"|stack (under|over)flow|EVM error", re.I)
PRUNED = re.compile(r"missing trie node|historical state|state.{0,40}not available|pruned|old data"
                    r"|archive|only the latest|only serves recent|fromBlock must be", re.I)
BATCH = re.compile(r"batch (of more|too|exceeds|larger|size)|batch_too|(in a|max\w*) batch|HTTP 413", re.I)
LIMITED = re.compile(r"\brate\b|too many requests?|limit (exceeded|reached)|RPS limit|\b429\b|quota"
                     r"|credit|capacity|compute units|unauthori[sz]ed|forbidden|authenticate|api key", re.I)
TOO_LARGE = re.compile(r"block range|ranges? over|range.{0,20}too|too (large|wide|big)|more than \d+"
                       r"|too many (results|logs|blocks)|exceed.{0,40}(range|results|blocks|size)"
                       r"|response size|limited to", re.I)
# 结果条数过多只是一时的；跨度过大是节点的规定，要长期记住
RESULTS = re.compile(r"results|response size|\blogs\b", re.I)
DENIED = re.compile(r"unauthori[sz]ed|forbidden|authenticate|api key|quota|credit|HTTP 40[13]", re.I)


def classify(text, code=None):
    """把节点的报错归类成异常。"""
    if FAILED.search(text) or code == 3:
        return Reverted(text)
    if BEHIND.search(text):
        return RpcError(text)
    if PRUNED.search(text):
        return HistoryPruned(text)
    if re.search(r"block range limit|range limit", text, re.I):
        return RangeTooLarge(text)
    if LIMITED.search(text):
        return RpcError(text)
    return (RangeTooLarge if TOO_LARGE.search(text) else RpcError)(text)


# ---------------------------------------------------------------- 配置

@dataclass
class Token:
    symbol: str
    contract: str
    decimals: int | None          # 读取失败时为 None
    min_amount: Decimal = Decimal(0)
    quote: bool = False           # 计价币：用它换别的代币算买入，换回它算卖出
    min_liquidity: Decimal = Decimal(0)

    @property
    def usd(self):
        """与美元等价的稳定币。"""
        return self.quote and ("USD" in self.symbol or self.symbol == "DAI")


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
    pools: list       # DEX 池子的查询方式: [(工厂合约, 函数, [附加参数])]
    watched: dict     # 小写地址 -> 备注名
    contacts: dict    # 不监控、只在消息里显示名字的地址
    notifiers: list
    # poll_interval 是付费节点核对代币日志的间隔，下面两项是免费节点的扫描间隔
    # 有的链（如 Arc）主币变动也会发日志：native_log 是发日志的系统地址；native_mirror 是
    # 主币的 ERC-20 形式，与主币是同一笔余额，它的日志要忽略，否则会重复计算
    native_log: str = ""
    native_mirror: str = ""
    v4: list = field(default_factory=list)   # V4 类 DEX 的官方合约，用来识别流动性操作
    fast_interval: float = 1.0
    log_interval: float = 3.0


def parse_address(address):
    if not re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
        raise ConfigError(f"无效的地址: {address}")
    return address.lower()


def read_env(path):
    """读取 .env，返回 {变量名: 值}。文件不存在时返回空字典。"""
    try:
        text = path.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError) as e:
        log.warning("无法读取 %s，已忽略: %s", path, type(e).__name__)
        return {}
    values = {}
    for line in text.splitlines():
        # 空行和 # 注释不会匹配；值里可以有 =、# 和 &
        if match := re.fullmatch(r"\s*(?:export\s+)?(\w+)\s*=\s*(.*?)\s*", line):
            name, value = match.groups()
            if quoted := re.fullmatch(r"""(['"])(.*?)\1\s*(?:#.*)?""", value):  # 引号后面可以跟注释
                value = quoted[2]
            values[name] = value
    return values


def expand_env(value, env):
    """把字符串里的 ${变量名} 替换成 env 中的值，变量不存在或为空时报错。"""
    if isinstance(value, dict):
        return {k: expand_env(v, env) for k, v in value.items()}
    if isinstance(value, list):
        return [expand_env(v, env) for v in value]
    if not isinstance(value, str):
        return value

    def replace(match):
        if not env.get(match[1]):
            raise ConfigError(f"配置引用了环境变量 {match[1]}，但它没有设置")
        # systemd、bash 和本程序对行尾注释的解析不同，与其各读各的，不如直接报错
        if re.search(r"[\s'\"]", env[match[1]]):
            raise ConfigError(f"环境变量 {match[1]} 的值里有空格或引号。.env 里的注释要单独写一行")
        return env[match[1]]

    return re.sub(r"\$\{(\w+)\}", replace, value)


def _enabled(items):
    return [x for x in items if x.get("enabled", True)]


def _token(raw, contract):
    return Token(raw["symbol"], contract, int(raw["decimals"]),
                 Decimal(str(raw.get("min_amount", 0))), bool(raw.get("quote", False)),
                 Decimal(str(raw.get("min_liquidity", 0))))


def _unique(section, addresses):
    for address in addresses:
        if addresses.count(address) > 1:
            raise ConfigError(f"{section} 中有重复的项: {address}")
    return addresses


def _read_toml(path):
    try:
        return tomllib.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ConfigError(f"找不到配置文件 {path}") from None
    except OSError as e:
        raise ConfigError(f"无法读取配置文件 {path}: {e.strerror}") from None
    except (tomllib.TOMLDecodeError, UnicodeDecodeError) as e:
        raise ConfigError(f"配置文件 {path.name} 格式错误: {e}") from None


def load_configs(path):
    """读取配置，每条链返回一个 Config。

    config.toml 用 chains 列出要监控的链，各链的节点、代币等参数在 chains/<链名>.toml。
    早期版本把一条链的参数直接写在 config.toml 里，仍然支持。
    """
    path = Path(path)
    raw = _read_toml(path)
    # 同目录的 .env 只作补充，系统环境变量里已有的非空值优先
    env = {**read_env(path.parent / ".env"), **{k: v for k, v in os.environ.items() if v}}
    try:
        notifiers = [make_notifier(expand_env(n, env)) for n in _enabled(raw.get("notifiers", []))]
        if "chain" in raw:
            if mixed := [k for k in ("chains", "paid", "extra_tokens") if k in raw]:
                raise ConfigError(f"config.toml 里同时有早期格式的 [chain] 和新格式的 {'、'.join(mixed)}，"
                                  "只能保留一种，见 DEPLOY.md 的更新说明")
            return [_parse_config(path, raw, env, notifiers)]
        chains, configs = raw["chains"], []
        if not isinstance(chains, list):
            raise ConfigError('chains 要写成列表，例如 chains = ["bsc"]')
        if fixed := [k for k in ("nodes", "dex", "native", "tokens") if k in raw]:
            raise ConfigError(f"config.toml 里不能有 {'、'.join(fixed)}，它会替换所有链的设置。"
                              "增加代币请用 [[extra_tokens]]")
        for section, names in (("[paid]", raw.get("paid", {})),
                               ("[[extra_tokens]]", [t["chain"] for t in raw.get("extra_tokens", [])])):
            if unknown := set(names) - set(chains):
                raise ConfigError(f"{section} 指定了没有启用的链: {'、'.join(sorted(unknown))}")
        files = {file.stem: file for folder in (Path(__file__).parent, path.parent)
                 for file in sorted((folder / "chains").glob("*.toml"))}
        for name in _unique("chains", chains):
            if name not in files:
                raise ConfigError(f"没有名为 {name} 的链，可选: {'、'.join(sorted(files)) or '（找不到 chains 目录）'}")
            merged = {**_read_toml(files[name]), **raw, "database": f"{name}.db"}
            merged["addresses"] = [a for a in raw.get("addresses", []) if name in a.get("chains", chains)]
            if paid := raw.get("paid", {}).get(name):
                merged["nodes"] = {**merged["nodes"], "paid": paid}
            merged["tokens"] = merged.get("tokens", []) + [
                t for t in raw.get("extra_tokens", []) if t["chain"] == name]
            if _enabled(merged["addresses"]):
                configs.append(_parse_config(path, merged, env, notifiers))
        for a in _enabled(raw.get("addresses", [])):
            if unknown := set(a.get("chains", [])) - set(chains):
                raise ConfigError(f"地址 {a['address']} 指定了没有启用的链: {'、'.join(sorted(unknown))}")
        if not configs:
            raise ConfigError("没有任何需要监控的地址")
        return configs
    except KeyError as e:
        raise ConfigError(f"缺少配置项 {e}") from None
    except (TypeError, ValueError, ArithmeticError, AttributeError) as e:
        raise ConfigError(f"配置项的类型或取值不正确: {type(e).__name__}: {e}") from None


def _pools(dex):
    """整理各个 DEX 工厂合约的查询方式。"""
    pools = [(address, GET_PAIR, [None]) for address in dex.get("v2", [])]
    pools += [(p["factory"], GET_POOL, p["fees"]) for p in dex.get("v3", [])]
    pools += [(address, GET_POOL_STABLE, [0, 1]) for address in dex.get("solidly", [])]
    pools += [(p["factory"], GET_POOL_TICK, p["spacings"]) for p in dex.get("slipstream", [])]
    if "v2_factory" in dex:  # 早期版本的写法
        pools += [(dex["v2_factory"], GET_PAIR, [None]), (dex["v3_factory"], GET_POOL, dex["v3_fees"])]
    return [(parse_address(factory), selector, list(variants)) for factory, selector, variants in pools]


def _contacts(items):
    for item in items:
        if not item.get("label"):
            raise ConfigError(f"[[contacts]] 里的 {item.get('address', '某一项')} 缺少 label")
    return {parse_address(item["address"]): item["label"] for item in items}


def _parse_config(path, raw, env, notifiers):
    chain, nodes = raw["chain"], expand_env(raw["nodes"], env)
    addresses, tokens = _enabled(raw.get("addresses", [])), _enabled(raw.get("tokens", []))
    watched = _unique("addresses", [parse_address(a["address"]) for a in addresses])
    contracts = _unique("tokens", [parse_address(t["contract"]) for t in tokens])
    config = Config(
        database=path.parent / raw.get("database", "monitor.db"),
        poll_interval=float(raw.get("poll_interval", 60)),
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
        native_log=parse_address(raw["native"]["log"]) if "log" in raw["native"] else "",
        native_mirror=parse_address(raw["native"]["mirror"]) if "mirror" in raw["native"] else "",
        tokens=[_token(t, contract) for t, contract in zip(tokens, contracts)],
        pools=_pools(raw["dex"]), v4=raw["dex"].get("v4", []),
        watched={address: a.get("label", "未命名") for address, a in zip(watched, addresses)},
        contacts=_contacts(raw.get("contacts", [])),
        notifiers=notifiers,
        fast_interval=float(raw.get("fast_interval", 1)),
        log_interval=float(raw.get("log_interval", 3)),
    )
    intervals = (config.fast_interval, config.log_interval, config.poll_interval)
    for problem, text in (
            (not config.watched, "没有任何需要监控的地址"),
            (not config.notifiers, "至少要启用一个 notifiers"),
            (len({n.name for n in config.notifiers}) != len(config.notifiers),
             "notifiers 中存在重复的 name"),
            (not config.free, "nodes.free 至少要有一个节点"),
            (not config.paid and not config.free_logs, "需要配置 nodes.paid 或 nodes.free_logs"),
            (config.max_block_range < 1 or min(config.confirmations, config.rescan_blocks) < 0,
             "confirmations、max_block_range 或 rescan_blocks 取值不正确"),
            (config.start_block is not None and (
                type(config.start_block) is not int or config.start_block < 0), "start_block 必须是区块号"),
            (not -24 < config.utc_offset_hours < 24, "utc_offset_hours 必须在 -24 和 24 之间"),
            (not all(0 < x < float("inf") for x in intervals),
             "fast_interval、log_interval 和 poll_interval 必须大于 0"),
            (not all(re.match(r"https?://", u) for u in
                     [*config.free, *config.free_logs, *([config.paid] if config.paid else [])]),
             "节点地址必须以 http:// 或 https:// 开头")):
        if problem:
            raise ConfigError(text)
    return config


# ---------------------------------------------------------------- HTTP 与节点

BAD_URL = "（格式错误的地址）"


def redact(url):
    """日志里只保留域名和端口，账号、路径和参数中都可能带有密钥。"""
    try:
        parts = urllib.parse.urlsplit(url)
        host, port = parts.hostname, parts.port
    except ValueError:
        return BAD_URL
    if not host:
        return BAD_URL
    return host if port in (None, 443 if parts.scheme == "https" else 80) else f"{host}:{port}"


def scrub(text, url):
    """去掉报错文字里的密钥。对方有时只回显路径，甚至只回显密钥本身。"""
    try:
        parts = urllib.parse.urlsplit(url)
    except ValueError:
        return text.replace(url, "***")
    pieces = re.split(r"[/?&=]", f"{parts.path}?{parts.query}")
    secrets = [url, parts.path.rstrip("/"), parts.query, parts.password or "",
               *(p for piece in pieces if len(piece) >= 16 for p in (piece, piece.removeprefix("bot")))]
    secrets = {form for s in secrets if len(s) > 1 for form in (s, urllib.parse.unquote(s))}
    for secret in sorted(secrets, key=len, reverse=True):
        text = text.replace(secret, "***")
    return text


def basic_auth(parts):
    """把地址里的 用户名:密码@ 转成 Basic 认证头的值，没有则返回 None。"""
    if parts.username is None:
        return None
    pair = f"{parts.username}:{parts.password or ''}"
    return "Basic " + base64.b64encode(urllib.parse.unquote(pair).encode()).decode()


class Http:
    """保持长连接的 JSON 客户端，遵循系统代理设置。可以多线程共用，连接按线程分开保存。"""

    IDLE_SECONDS = 50  # 空闲更久的连接可能已被中途丢弃，不再复用，免得等到超时才发现
    # 对方随时可能关闭空闲的长连接。复用时遇到这些错误，换新连接重发一次
    STALE = (ConnectionError, http.client.CannotSendRequest, http.client.ResponseNotReady,
             ssl.SSLEOFError, ssl.SSLZeroReturnError)

    def __init__(self, min_interval=0.0, attempts=2, backoff=1.0, timeout=10):
        self.min_interval, self.attempts = min_interval, attempts
        self.backoff, self.timeout = backoff, timeout
        self._last, self._lock, self._local = {}, threading.Lock(), threading.local()

    def json(self, url, body, before=None):
        """before: 每次真正发出请求前调用，用于计费统计。"""
        data, host = json.dumps(body).encode(), redact(url)
        if host == BAD_URL or not re.fullmatch(r"https?://[^\x00-\x20\x7f]+", url):
            raise SourceError(f"{host} 无法请求，请检查地址里是否有空格等多余字符")  # 不带原文，以免泄露密钥
        for attempt in range(1, self.attempts + 1):
            self._pace(host)
            wait = self.backoff * 2 ** (attempt - 1)
            if before:
                before()
            try:
                status, headers, raw = self._post(url, data)
                if 200 <= status < 300:
                    return json.loads(raw)
                detail = raw[:2000].decode("utf-8", "replace")
                error = f"HTTP {status}: {scrub(detail, url)[:200]}"
                if status != 429 and status < 500:
                    raise SourceError(f"{host} {error}")
                wait = max(wait, self._retry_after(headers, detail))
            except http.client.InvalidURL:
                raise SourceError(f"{host} 无法请求，请检查地址格式") from None
            except (OSError, ValueError, http.client.HTTPException) as e:
                error = f"{type(e).__name__}: {scrub(str(e), url)}"
            finally:
                with self._lock:
                    self._last[host] = max(self._last.get(host, 0), time.monotonic())
            if attempt < self.attempts:
                time.sleep(wait)
        raise SourceError(f"{host} 请求失败: {error}")

    def close(self):
        """关闭当前线程的所有连接。"""
        pool = vars(self._local).pop("pool", {})
        for connection, *_ in pool.values():
            connection.close()

    def _pace(self, host):
        """同一个域名的请求至少间隔 min_interval，多个线程依次排队。"""
        with self._lock:
            start = max(time.monotonic(), self._last.get(host, 0) + self.min_interval)
            self._last[host] = start
        time.sleep(max(0.0, start - time.monotonic()))

    @staticmethod
    def _retry_after(headers, detail):
        """对方要求等待的秒数。Telegram 把它放在 JSON 里。"""
        value = headers.get("Retry-After", "")
        try:
            if not value.isdigit():
                value = json.loads(detail)["parameters"]["retry_after"]
            return max(0, min(int(value), 60))
        except (ValueError, TypeError, LookupError):
            return 0

    def _post(self, url, data):
        """发送一次请求，返回 (状态码, 响应头, 内容)。"""
        parts = urllib.parse.urlsplit(url)
        key = parts.scheme, parts.hostname, parts.port
        pool = vars(self._local).setdefault("pool", {})
        if key in pool and time.monotonic() - pool[key][3] > self.IDLE_SECONDS:
            pool.pop(key)[0].close()
        while True:
            reused = key in pool
            try:
                if not reused:
                    pool[key] = (*self._connect(parts), 0)
                connection, prefix, extra, _ = pool[key]
                headers = {"Content-Type": "application/json",
                           "User-Agent": "address-monitor/1.0", **extra}
                if auth := basic_auth(parts):
                    headers["Authorization"] = auth
                target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
                connection.request("POST", prefix + target, data, headers)
                response = connection.getresponse()
                result = response.status, response.headers, self._read(response)
            except BaseException as e:
                if key in pool:
                    pool.pop(key)[0].close()
                if reused and isinstance(e, self.STALE):
                    continue
                raise
            if response.will_close:
                pool.pop(key)[0].close()
            else:
                pool[key] = connection, prefix, extra, time.monotonic()
            return result

    def _read(self, response):
        """读完整个响应。timeout 只管单次等待，这里再限制总时长，防止对方一点一点地发，一直占着。"""
        chunks, deadline, left = [], time.monotonic() + 3 * self.timeout, response.length
        # Python 3.10 的 read1 不会自己在 Content-Length 处停下，会一直等到超时，所以要自己数
        while left != 0 and (chunk := response.read1(65536 if left is None else min(left, 65536))):
            chunks.append(chunk)
            left = left if left is None else left - len(chunk)
            if time.monotonic() > deadline:
                raise TimeoutError("响应太慢")
        if left == 0:
            response.length = 0
            response.read()  # 告诉 http.client 已经读完，连接才能复用
        return b"".join(chunks)

    def _connect(self, parts):
        """建立连接，返回 (连接, 请求目标的前缀, 附加请求头)。"""
        secure = parts.scheme == "https"
        kind = http.client.HTTPSConnection if secure else http.client.HTTPConnection
        address = parts.netloc.rpartition("@")[2]
        proxy = urllib.request.getproxies().get(parts.scheme)
        if not proxy or urllib.request.proxy_bypass(address):
            return kind(parts.hostname, parts.port, timeout=self.timeout), "", {}
        proxy = urllib.parse.urlsplit(proxy if "://" in proxy else f"http://{proxy}")
        auth = basic_auth(proxy)
        extra = {"Proxy-Authorization": auth} if auth else {}
        connection = kind(proxy.hostname, proxy.port or 80, timeout=self.timeout)
        if secure:  # 先让代理打通隧道，再与节点建立 TLS，代理看不到地址里的密钥
            connection.set_tunnel(parts.hostname, parts.port or 443, extra)
            return connection, "", {}
        return connection, f"http://{address}", extra


class Nodes:
    """在免费和付费节点之间分配请求，一个节点失败就换下一个。

    线路: free 查余额、区块和合约；free_logs 查日志；paid 只用付费节点。
    """

    def __init__(self, config, store, http=None):
        self.config, self.store = config, store
        # 换节点比在同一个节点上重试更快，所以只试一次
        self.http = http or Http(min_interval=0.05, attempts=1, timeout=5)
        self._turn, self._benched, self._down = 0, {}, {}
        self._sizes = {}                    # 节点 -> 能接受的批量大小
        self._current = threading.local()   # 每个线程、每条线路正在用的节点

    def paid_available(self):
        return bool(self.config.paid) and self.store.usage() < self.config.paid_daily_limit

    def _candidates(self, route, errors, fresh):
        if route != "paid":
            nodes = self.config.free_logs if route == "free_logs" else self.config.free
            # 每轮开始时换一个节点分散压力，同一轮里尽量不换：各节点的进度不同，混用容易查不到新区块
            self._turn += fresh
            turn, now = self._turn % len(nodes), time.monotonic()
            current = None if fresh else getattr(self._current, route, None)
            yield from sorted(nodes[turn:] + nodes[:turn],
                              key=lambda url: (self._benched.get(url, 0) > now, url != current))
        # 历史数据在免费节点上都查不到时，才动用付费节点。临时故障不动用，避免快速轮询时耗光余额
        if route == "paid" or (route == "free" and any(
                isinstance(e, (HistoryPruned, Missing)) for _, e in errors)
                and all(self._gone(url, e) for url, e in errors)):
            if self.paid_available():
                yield self.config.paid

    def _gone(self, url, error):
        """换个时间再问这个节点，多半还是没有数据。"""
        if isinstance(error, (HistoryPruned, Missing)) or self._dead(url):
            return True
        return bool(DENIED.search(str(error))) and "HTTP 429" not in str(error)

    def _dead(self, url):
        return time.monotonic() - self._down.get(url, float("inf")) >= DEAD_SECONDS

    def attempt(self, route, action, fresh=False):
        """依次在各个节点上执行 action(节点)，直到成功。fresh: 新的一轮，换一个节点开始。"""
        errors = []
        for url in self._candidates(route, errors, fresh):
            try:
                result = action(url)
            except Reverted:
                raise
            except SourceError as e:
                errors.append((url, e))
                if type(e) is SourceError or (type(e) is RpcError and LIMITED.search(str(e))):
                    now = time.monotonic()
                    down = now - self._down.setdefault(url, now)
                    self._benched[url] = now + min(max(down, BENCH_SECONDS), DEAD_SECONDS)
            else:
                self._down.pop(url, None)
                setattr(self._current, route, url)
                return result
        kinds = [e for url, e in errors if not self._dead(url)]
        kind = SourceError
        if kinds and all(isinstance(e, HistoryPruned) for e in kinds):
            kind = HistoryPruned  # 只要还有一个节点是临时故障，就不能断定历史已经查不到
        elif any(isinstance(e, RpcError) for e in kinds):
            kind = RpcError
        raise kind("; ".join(f"{redact(url)}: {e}" for url, e in errors)
                   or "没有可用的节点（付费节点可能已达到每日上限）")

    def batch(self, calls, route="free", validate=None, fresh=False):
        """执行一组 (方法, 参数)，按顺序返回结果。必须在同一个节点上全部成功，否则换节点。"""
        def action(url):
            results = self.send(url, calls)
            if validate:
                validate(results)
            return results

        return self.attempt(route, action, fresh)

    def call(self, method, params, route="free"):
        return self.batch([(method, params)], route)[0]

    def send(self, url, calls):
        """在指定节点上执行。节点嫌批量太大时减半，并记住它能接受的大小。"""
        results = []
        while len(results) < len(calls):
            part = calls[len(results):len(results) + self._sizes.get(url, RPC_BATCH)]
            try:
                results += self._post(url, part)
            except BatchTooLarge:
                self._sizes[url] = max(1, len(part) // 2)
        return results

    def _post(self, url, part):
        body = [{"jsonrpc": "2.0", "id": i, "method": method, "params": params}
                for i, (method, params) in enumerate(part)]
        paid = url == self.config.paid
        try:
            reply = self.http.json(url, body if len(part) > 1 else body[0],
                                   (lambda: self.store.add_usage(len(part))) if paid else None)
        except SourceError as e:
            text = str(e)
            if len(part) > 1 and BATCH.search(text):
                raise BatchTooLarge(text) from None
            # 有的节点用 HTTP 4xx 表达"历史已清理"或"跨度过大"
            # 413 是请求本身太长（监控的地址多时会遇到），缩小区块范围没有用，直接换节点
            refused = re.search(r"HTTP 4(?!29|13)\d\d: (.*)", text, re.S)
            error = classify(refused[1]) if refused else None
            raise (type(error)(text) if isinstance(error, (HistoryPruned, RangeTooLarge)) else e) from None
        replies = reply if isinstance(reply, list) else [reply]
        by_id = {r.get("id"): r for r in replies if isinstance(r, dict)}
        for r in by_id.values():
            if error := r.get("error"):
                text = scrub(str(error), url)[:200]
                if len(part) > 1 and BATCH.search(text):
                    raise BatchTooLarge(text)
                raise classify(text, error.get("code") if isinstance(error, dict) else None)
        for i, (method, _) in enumerate(part):
            if by_id.get(i, {}).get("result") is None:
                raise Missing(f"{method} 没有返回结果")
        return [by_id[i]["result"] for i in range(len(part))]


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
    whole: bool = False   # 取自交易回执，同一笔交易的其他记录也已一并取得


@dataclass
class Position:
    """一次流动性操作。数量都是原始单位，不知道时为 0。"""
    action: str           # add 添加、remove 撤出（只算本金）、collect 领取手续费
    version: str          # V2、V3、V4
    token0: str           # 代币合约，主币为空
    token1: str
    amount0: int
    amount1: int
    fee: Decimal | None   # 费率，百分比
    low: Decimal | None   # 价格区间，token0 以 token1 计价，已按精度换算。None 表示没有边界
    high: Decimal | None
    number: str = ""      # 仓位编号，V2 没有
    manager: str = ""     # 仓位合约，编号由它发行
    owned: bool = False   # 仓位在监控地址名下
    opened: bool = False  # 仓位是在这笔交易里新开的
    dex: str = ""


@dataclass
class Liquidity:
    """一笔交易里，监控地址自己发起的流动性操作。"""
    tx: str
    address: str
    positions: list
    shares: list          # LP 份额代币的合约。它们的进出不用显示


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


def encode_calls(calls):
    """编码 Multicall3 的 aggregate3 调用。calls: [(合约, 数据)]。"""
    heads, tails, offset = [], [], 32 * len(calls)
    for contract, data in calls:
        raw = data[2:]
        heads.append(word(offset))
        tails.append(word(contract) + word(1) + word(96) + word(len(raw) // 2)
                     + raw.ljust(-(-len(raw) // 64) * 64, "0"))
        offset += len(tails[-1]) // 2
    return AGGREGATE + word(32) + word(len(calls)) + "".join(heads + tails)


def decode_calls(data):
    """解码 aggregate3 的返回值，得到每个查询的结果，失败的为 None。"""
    raw, found = bytes.fromhex(data[2:]), []

    def at(position):
        return int.from_bytes(raw[position:position + 32], "big")

    start = at(0) + 32
    for i in range(min(at(start - 32), CALL_BATCH)):
        item = start + at(start + 32 * i)
        value = item + at(item + 32)
        found.append("0x" + raw[value + 32:value + 32 + at(value)].hex() if at(item) else None)
    return found


class TokenBook:
    """查询并缓存代币信息，判断未知代币是否有真实的流动性。"""

    def __init__(self, config, nodes, store):
        self.config, self.nodes, self.store = config, nodes, store
        self.listed = {t.contract: t for t in config.tokens}
        if config.native_log:
            self.listed[""] = config.native  # 主币变动也从日志里读

    def infos(self, contracts):
        """返回 {合约: Token}。没见过的代币合并查询，查到一批保存一批。"""
        found, missing = {}, []
        for contract in contracts:
            if contract in self.listed:
                found[contract] = self.listed[contract]
            elif cached := self.store.token(contract):
                found[contract] = Token(cached[0], contract, cached[1])
            else:
                missing.append(contract)
        for i in range(0, len(missing), CALL_BATCH // 2):
            self._learn(missing[i:i + CALL_BATCH // 2], found)
        return found

    def _learn(self, contracts, found):
        try:
            answers = self.read([(contract, data) for contract in contracts
                                 for data in (DECIMALS_CALL, SYMBOL_CALL)])
        except Reverted:  # 有的恶意合约会耗光 gas，拖累整批查询。其他错误是临时的，留给下一轮重试
            if len(contracts) > 1:
                middle = len(contracts) // 2
                self._learn(contracts[:middle], found)
                self._learn(contracts[middle:], found)
                return
            answers = [None, None]
        for contract, decimals, symbol in zip(contracts, answers[::2], answers[1::2]):
            decimals = self._parse(decimals, lambda data: int(data, 16))
            if decimals is not None and not 0 <= decimals <= 36:
                decimals = None
            name = self._parse(symbol, decode_symbol) or "未知代币"
            if symbol != "0x":  # 空结果多半是节点还没同步到这个新合约，这次先用着，下次再查
                self.store.save_token(contract, name, decimals)
            found[contract] = Token(name, contract, decimals)

    @staticmethod
    def _parse(data, parse):
        try:
            return parse(data) if data else None
        except ValueError:
            return None

    def read(self, calls, block="latest"):
        """执行一组只读合约查询 [(合约, 数据)]，被回滚的结果为 None。"""
        found = []
        for i in range(0, len(calls), CALL_BATCH):
            part = calls[i:i + CALL_BATCH]
            answers = decode_calls(self.nodes.call(
                "eth_call", [{"to": MULTICALL, "data": encode_calls(part)}, block]))
            if len(answers) != len(part):
                raise SourceError("Multicall 返回的结果不完整")
            found += answers
        return found

    def liquid(self, contracts):
        """返回其中有真实流动性的合约。查到一批保存一批，中途失败时下一轮接着查。"""
        known = {contract: self.store.liquidity(contract) for contract in contracts}
        missing = [contract for contract, ok in known.items() if ok is None]
        for i in range(0, len(missing), 10):
            part = self.has_pool(missing[i:i + 10])
            self.store.save_liquidity(part)
            known.update(part)
        return {contract for contract, ok in known.items() if ok}

    def has_pool(self, contracts):
        """返回 {合约: 是否有真实流动性}。任意一个 DEX 池子里有足够的计价币就算有。"""
        quotes = [t for t in self.config.tokens if t.quote and t.min_liquidity > 0]
        queries, owners = [], []
        for contract, quote in itertools.product(contracts, quotes):
            if contract == quote.contract:
                continue
            for factory, selector, variants in self.config.pools:
                queries += [(factory, selector + word(contract) + word(quote.contract)
                             + ("" if v is None else word(v))) for v in variants]
                owners += [(contract, quote)] * len(variants)
        pools = [(contract, quote, "0x" + result[-40:]) for (contract, quote), result in
                 zip(owners, self.read(queries)) if (result or "").strip("0x")]
        balances = self.read([(quote.contract, BALANCE_OF + word(pool)) for _, quote, pool in pools])
        rich = {contract for (contract, quote, _), balance in zip(pools, balances)
                if (balance or "").strip("0x")
                and Decimal(int(balance, 16)).scaleb(-quote.decimals) >= quote.min_liquidity}
        return {contract: contract in rich for contract in contracts}


    def native_price(self, wrapped):
        """从链上流动性最大的池子读取主币的美元价格，读不到时返回 None。"""
        coin, best = self.listed.get(wrapped), (0, None)
        if not coin:
            return None
        dollars = [t for t in self.config.tokens if t.usd]
        queries = [(usd, selector, (factory, selector + word(wrapped) + word(usd.contract)
                                    + ("" if v is None else word(v))))
                   for usd in dollars for factory, selector, variants in self.config.pools for v in variants]
        pools = [(usd, selector, "0x" + answer[-40:]) for (usd, selector, _), answer in
                 zip(queries, self.read([q for *_, q in queries])) if (answer or "").strip("0x")]
        answers = self.read([call for usd, _, pool in pools for call in (
            (usd.contract, BALANCE_OF + word(pool)), (wrapped, BALANCE_OF + word(pool)), (pool, SLOT0))])
        for (usd, selector, _), money, coins, slot in zip(pools, answers[::3], answers[1::3], answers[2::3]):
            money, coins = (Decimal(int(x or "0x0", 16)).scaleb(-t.decimals)
                            for x, t in ((money, usd), (coins, coin)))
            if money <= best[0] or money < usd.min_liquidity or not coins:
                continue  # 太小的池子价格不可信
            if selector == GET_PAIR:
                price = money / coins
            elif slot and len(slot) >= 66 and int(slot[2:66], 16):
                # sqrtPriceX96 是 token1/token0 价格的平方根，地址小的是 token0
                ratio = (Decimal(int(slot[2:66], 16)) / 2 ** 96) ** 2
                ratio = ratio if wrapped < usd.contract else 1 / ratio
                price = ratio.scaleb(coin.decimals - usd.decimals)
            else:
                continue
            best = money, price
        return best[1]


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


def parse_wrap(entry, wrapped):
    """解析 BNB 与 WBNB 的互换，返回值与 parse_log 相同，对方地址为 WBNB 合约。"""
    topics, data = entry["topics"], entry["data"][2:66]
    if entry["address"].lower() != wrapped or len(topics) != 2 or len(data) != 64:
        return None
    holder, amount = "0x" + topics[1][-40:].lower(), int(data, 16)
    if not amount or topics[0] not in (DEPOSIT_TOPIC, WITHDRAWAL_TOPIC):
        return None
    parties = (wrapped, holder) if topics[0] == DEPOSIT_TOPIC else (holder, wrapped)
    return (wrapped, *parties, amount)


def paid_fee(receipt, tx):
    """发起人为这笔交易付出的全部手续费。Base 另收一笔 L1 费用，以太坊的 blob 交易另收 blob 费用。"""
    def number(name, default="0x0"):
        return int(receipt.get(name) or default, 16)

    gas = number("gasUsed")
    return (gas * number("effectiveGasPrice", tx.get("gasPrice", "0x0")) + number("l1Fee")
            + number("blobGasUsed") * number("blobGasPrice")
            + gas * number("operatorFeeScalar") * 100 + number("operatorFeeConstant"))  # 目前为 0


def pool_events(logs):
    """汇总 V2、V3 池子的流动性事件，返回 {(池子, 版本, 所有者, 下界, 上界): [存入0, 存入1, 撤出0, 撤出1, 领取0, 领取1]}。

    任何合约都能发出这些事件，格式不对的跳过，真假由 Chain.positions 用实际转账核对。
    """
    # 事件 -> (版本, topics 数量, 数据长度, 数量从第几个开始, 累加到哪一列)
    kinds = {V3_MINT: ("V3", 4, 4, 2, 0), V3_BURN: ("V3", 4, 3, 1, 2), V3_COLLECT: ("V3", 4, 3, 1, 4),
             V2_MINT: ("V2", 2, 2, 0, 0), V2_BURN: ("V2", 3, 2, 0, 4), SOLIDLY_BURN: ("V2", 3, 2, 0, 4)}
    found = {}
    for entry in logs:
        topics, data = entry["topics"], entry["data"][2:]
        version, count, size, at, column = kinds.get(topics[0] if topics else "", ("", 0, 0, 0, 0))
        if not version or len(topics) != count or len(data) != 64 * size:
            continue
        owner, bounds = "", (None, None)
        if version == "V3":
            owner, bounds = topics[1], tuple(
                int.from_bytes(bytes.fromhex(t[2:]), "big", signed=True) for t in topics[2:])
            if max(map(abs, bounds)) > MAX_TICK:
                continue
        totals = found.setdefault((entry["address"].lower(), version, owner, *bounds), [0] * 6)
        for i in (0, 1):
            totals[column + i] += int(data[64 * (at + i):64 * (at + i + 1)], 16)
    return found


# ---- V4 类集中流动性池：Uniswap V4 和 PancakeSwap Infinity

# 两家的添加、撤出、领取都是同一个事件；交易事件的参数略有不同
MODIFY_LIQUIDITY = "0xf208f4912782fd25c7f114ca3723a2d5dd6f3bcc3ac8db5af63baa85f711d5ec"
V4_SWAP = {"uniswap": "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f",
           "infinity": "0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237"}
V4_INITIALIZE = {"uniswap": "0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438",
                 "infinity": "0x426cc62fe6a33a40ba2788c2c87a9c34ee4582b95bc9fa5a7bb7ae70b750b99c"}
POOL_KEYS, POOL_ID_TO_KEY, V4_SLOT0 = "0x86b6be7d", "0x0e2d484a", "0xc815641c"
# TickMath 的常数：1.0001 的 -2^i / 2 次方，Q128 定点数
TICK_RATIOS = (
    0xfffcb933bd6fad37aa2d162d1a594001, 0xfff97272373d413259a46990580e213a,
    0xfff2e50f5f656932ef12357cf3c7fdcc, 0xffe5caca7e10e4e61c3624eaa0941cd0,
    0xffcb9843d60f6159c9db58835c926644, 0xff973b41fa98c081472e6896dfb254c0,
    0xff2ea16466c96a3843ec78b326b52861, 0xfe5dee046a99a2a811c461f1969c3053,
    0xfcbe86c7900a88aedcffc83b479aa3a4, 0xf987a7253ac413176f2b074cf7815e54,
    0xf3392b0822b70005940c7a398e4b70f3, 0xe7159475a2c29b7443b29c7fa6e889d9,
    0xd097f3bdfd2022b8845ad8f792aa5825, 0xa9f746462d870fdf8a65dc1f90e061e5,
    0x70d869a156d2a1b890bb3df62baf32f7, 0x31be135f97d08fd981231505542fcfa6,
    0x9aa508b5b7a84e1c677de54f3e99bc9, 0x5d6af8dedb81196699c329225ee604,
    0x2216e584f5fa1ea926041bedfe98, 0x48a170391f7dc42444e8fa2)
# 解析链上数据时可能遇到的格式错误，一律跳过那一条
MALFORMED = (ValueError, TypeError, LookupError, AttributeError)


def _words(data):
    """把返回值或日志数据拆成 32 字节的整数。"""
    raw = bytes.fromhex(data[2:])
    return [int.from_bytes(raw[i:i + 32], "big") for i in range(0, len(raw) - 31, 32)]


def _signed(value):
    return value - (1 << 256) if value >> 255 else value


def _address(value):
    """地址类型的参数，全 0 代表主币。"""
    if value >> 160:
        raise ValueError("不是地址")
    return f"0x{value:040x}" if value else ""


def sqrt_ratio(tick):
    """tick 对应的 sqrtPriceX96，与合约里的 TickMath 逐位一致。"""
    ratio = 1 << 128
    for i, factor in enumerate(TICK_RATIOS):
        if abs(tick) >> i & 1:
            ratio = ratio * factor >> 128
    if tick > 0:
        ratio = ((1 << 256) - 1) // ratio
    return (ratio + (1 << 32) - 1) >> 32


def liquidity_amounts(price, low, high, delta):
    """流动性变化对应的两种代币数量。price 是 sqrtPriceX96；添加时向上取整，撤出时向下取整。"""
    lower, upper, size = sqrt_ratio(low), sqrt_ratio(high), abs(delta)
    middle = min(max(price, lower), upper)

    def divide(a, b):
        return -(-a // b) if delta > 0 else a // b

    return (divide(divide((size << 96) * (upper - middle), upper), middle),
            divide(size * (middle - lower), 1 << 96))


def tick_price(tick, spacing, shift):
    """tick 对应的价格。到了或接近池子允许的边界就是不设限，返回 None。shift: 两种代币的精度之差。"""
    if shift is None or abs(tick) >= min(MAX_TICK // spacing * spacing, MAX_TICK - 1000):
        return None
    return decimal.Context(prec=30).power(Decimal("1.0001"), tick).scaleb(shift)


def _pool_key(kind, words):
    """返回 (token0, token1, 费率, tick 间距)，池子不存在时返回 None。"""
    if kind == "uniswap":  # currency0, currency1, fee, tickSpacing, hooks
        token0, token1, fee, spacing = words[:4]
    else:                  # currency0, currency1, hooks, poolManager, fee, parameters
        token0, token1, _, _, fee, parameters = words[:6]
        spacing = parameters >> 16 & 0xffffff
    if not token1 or not 0 < spacing <= 0x7fff:
        return None
    return _address(token0), _address(token1), fee, spacing


def read_v4(receipt, managers, read, decimals, logs=None):
    """解析一笔交易里的 V4 流动性操作，按发生的先后顺序返回 [Position]。

    managers: [{"kind": "uniswap" 或 "infinity", "manager": 池子管理合约,
                "positions": 仓位合约, "state": 读取价格的合约}]
    read(查询列表, 区块="latest"): 即 TokenBook.read。
    decimals(合约): 代币精度，主币的合约为空，读不到时返回 None。
    logs(合约, topics, 区块): 可选，查询一个区块的日志，用来找出同一区块里更早的交易，
        价格才能精确到这笔交易发生的那一刻；不提供时按上一个区块结束时的价格估算。

    只认经由官方仓位合约的操作：机器人和自动做市的 hook 也会改动流动性，与钱包无关。
    仓位不一定属于被监控的钱包（例如发射台替项目方存入），要由调用方对照钱包真实的代币进出。
    """
    trusted = {entry["manager"].lower(): entry for entry in managers}
    events, numbers = [], {}
    prices, keys = {}, {}   # prices: (管理合约, 池子) -> [(日志序号, sqrtPriceX96)]
    swapped = set()
    for entry in receipt.get("logs") or []:
        try:
            manager = trusted.get(entry["address"].lower())
            if not manager or not entry["topics"]:
                continue
            kind, topics, words = manager["kind"], entry["topics"], _words(entry["data"])
            pool, index = (entry["address"].lower(), topics[1].lower()), int(entry["logIndex"], 16)
            if topics[0] == V4_SWAP[kind]:
                prices.setdefault(pool, []).append((index, words[2]))
                swapped.add(pool)
            elif topics[0] == V4_INITIALIZE[kind]:
                token0, token1 = (int(topic, 16) for topic in topics[2:4])
                if kind == "uniswap":   # fee, tickSpacing, hooks, sqrtPriceX96, tick
                    keys[pool] = _pool_key(kind, [token0, token1, *words[:2]])
                else:                   # hooks, fee, parameters, sqrtPriceX96, tick
                    keys[pool] = _pool_key(kind, [token0, token1, 0, 0, *words[1:3]])
                prices.setdefault(pool, []).append((index, words[3]))
            elif topics[0] == MODIFY_LIQUIDITY and len(words) >= 4 and (
                    _address(int(topics[2], 16)) == manager["positions"].lower()):
                low, high, delta = map(_signed, words[:3])
                numbers[index] = str(words[3])
                if -MAX_TICK <= low < high <= MAX_TICK and len(pool[1]) == 66:
                    events.append((index, pool, manager, low, high, delta))
        except MALFORMED:
            continue
    # 有的代币每次有人买卖时会自动领取手续费，那是普通买卖，不是钱包在领取
    events = [e for e in events if e[5] or e[1] not in swapped]
    if not events:
        return []
    _read_keys(events, keys, read)
    _read_prices(events, prices, keys, read, logs, int(receipt["blockNumber"], 16))
    found = []
    for index, pool, manager, low, high, delta in sorted(events, key=lambda e: e[0]):
        if not keys.get(pool):
            continue  # 查不到是哪两种代币，留给框架按普通交易显示
        token0, token1, fee, spacing = keys[pool]
        price = max((p for p in prices.get(pool, []) if p[0] < index), default=(0, 0))[1]
        amounts = liquidity_amounts(price, low, high, delta) if price and delta else (0, 0)
        places = decimals(token0), decimals(token1)
        shift = None if None in places else places[0] - places[1]
        found.append(Position(
            "add" if delta > 0 else "remove" if delta < 0 else "collect", "V4", token0, token1, *amounts,
            Decimal(fee) / 10000 if fee <= 10**6 else None,
            tick_price(low, spacing, shift), tick_price(high, spacing, shift),
            number=numbers[index], manager=manager["positions"].lower(),
            dex="Uniswap V4" if manager["kind"] == "uniswap" else "PancakeSwap Infinity"))
    return found


def _read_keys(events, keys, read):
    """补上还不知道的池子参数。这些参数不会变，读最新状态即可。"""
    missing = {pool: manager for _, pool, manager, *_ in events if pool not in keys}
    if not missing:
        return
    answers = read([(manager["positions"], POOL_KEYS + pool[1][2:52].ljust(64, "0"))
                    if manager["kind"] == "uniswap" else (pool[0], POOL_ID_TO_KEY + word(pool[1]))
                    for pool, manager in missing.items()])
    for (pool, manager), answer in zip(missing.items(), answers):
        try:
            keys[pool] = _pool_key(manager["kind"], _words(answer or "0x"))
        except MALFORMED:
            keys[pool] = None


def _read_prices(events, prices, keys, read, logs, block):
    """补上每次操作前一刻的价格，记作日志序号 -1；同一笔交易里有更早的价格时不用查。"""
    missing = {}
    for index, pool, manager, _, _, delta in events:
        if delta and keys.get(pool) and not any(at < index for at, _ in prices.get(pool, [])):
            missing[pool] = manager, index
    for pool, (manager, index) in list(missing.items()):
        if not logs:
            break
        earlier = []
        for entry in logs(pool[0], [V4_SWAP[manager["kind"]], pool[1]], block):
            try:
                if int(entry["logIndex"], 16) < index:
                    earlier.append((int(entry["logIndex"], 16), _words(entry["data"])[2]))
            except MALFORMED:
                continue
        if earlier:
            prices.setdefault(pool, []).append((-1, max(earlier)[1]))
            del missing[pool]
    if not missing:
        return
    try:
        answers = read([(manager.get("state") or pool[0], V4_SLOT0 + word(pool[1]))
                        for pool, (manager, _) in missing.items()], hex(block - 1))
    except HistoryPruned:
        return  # 太久以前的状态已被清理，只能不显示本金
    for pool, answer in zip(missing, answers):
        try:
            prices.setdefault(pool, []).append((-1, _words(answer or "0x")[0]))
        except MALFORMED:
            continue


class Chain:
    def __init__(self, config, nodes, store):
        self.config, self.nodes, self.store = config, nodes, store
        self.book = TokenBook(config, nodes, store)
        # 可信名单里的 WBNB。它与 BNB 等价
        self.wrapped = next((t.contract for t in config.tokens
                             if t.symbol == "W" + config.native.symbol), None)
        self.pools = {}  # 流动性池 -> (token0, token1, 费率)，不是池子的为 None
        self.span = {}   # 节点 -> 单次日志查询能接受的跨度，遇到限制后缩小

    def confirmed_head(self, route="free"):
        """已最终确认的区块不会再被重组。最终确认太慢或停滞时，等 confirmations 个区块。"""
        def fresh(blocks):
            age = time.time() - int(blocks[0]["timestamp"], 16)
            if age > STALE_SECONDS:
                raise SourceError(f"最新区块是 {int(age)} 秒前的，节点可能卡住了，或本机时间不准")

        latest, final = self.nodes.batch(
            [("eth_getBlockByNumber", [tag, False]) for tag in ("latest", "finalized")],
            route, fresh, fresh=True)
        return max(int(final["number"], 16), int(latest["number"], 16) - self.config.confirmations)

    # ---- 代币日志：按地址查询，不限代币

    def logs(self, first, last, topics, route, address=None):
        """查询日志。节点嫌范围太大时逐次减半；是节点规定的跨度就记住，以后不再试错。"""
        found = []

        def action(url):
            nonlocal first
            span, splits = self.span.get(url, self.config.max_block_range), 0
            only = {"address": address} if address else {}
            while first <= last:
                end = min(first + span - 1, last)
                try:
                    part = self.nodes.send(url, [("eth_getLogs", [{
                        "fromBlock": hex(first), "toBlock": hex(end), "topics": topics, **only}])])[0]
                except RangeTooLarge as e:
                    splits += 1
                    if end == first or splits > MAX_SPLITS:
                        raise
                    span = (end - first + 1) // 2
                    if not RESULTS.search(str(e)):
                        self.span[url] = span
                        log.warning("%s 单次查不了 %d 个区块，改为 %d", redact(url), end - first + 1, span)
                else:
                    found.extend(part)
                    first = end + 1

        self.nodes.attempt(route, action)
        return found

    def token_transfers(self, first, last, route):
        watched, entries = list(self.config.watched), {}
        for i in range(0, len(watched), TOPIC_BATCH):
            batch = ["0x" + word(a) for a in watched[i:i + TOPIC_BATCH]]
            for topics in ([[TRANSFER_TOPIC, DEPOSIT_TOPIC, WITHDRAWAL_TOPIC], batch],
                           [TRANSFER_TOPIC, None, batch]):
                for entry in self.logs(first, last, topics, route):
                    if self.parse(entry) and not self.store.known(
                            entry["transactionHash"], str(int(entry["logIndex"], 16))):
                        entries[int(entry["blockNumber"], 16), int(entry["logIndex"], 16)] = entry
        entries = [entries[key] for key in sorted(entries)]
        # 日志里没有交易发起人，要另外查。按区块和位置查询，不依赖节点的交易索引
        origins = self._lookup("eth_getTransactionByBlockNumberAndIndex",
                               [(e["blockNumber"], e["transactionIndex"]) for e in entries])
        blocks = self._lookup("eth_getBlockByNumber",
                              [(e["blockNumber"], False) for e in entries if not e.get("blockTimestamp")])
        return self._tokens([(
            e, self.parse(e), origins[e["blockNumber"], e["transactionIndex"]]["from"].lower(),
            int(e.get("blockTimestamp") or blocks[e["blockNumber"], False]["timestamp"], 16))
            for e in entries])

    def parse(self, entry):
        """解析一条日志，返回 (合约, 转出方, 转入方, 原始数量)，无关的返回 None。主币的合约为空。"""
        parsed = parse_log(entry) or parse_wrap(entry, self.wrapped)
        if parsed and self.config.native_log:
            if parsed[0] == self.config.native_mirror:
                return None
            if parsed[0] == self.config.native_log:
                return ("", *parsed[1:])
        return parsed

    def _lookup(self, method, keys):
        """去重后批量查询，返回 {参数: 结果}。"""
        keys = list(dict.fromkeys(keys))
        return dict(zip(keys, self.nodes.batch([(method, list(k)) for k in keys]))) if keys else {}

    def _tokens(self, items, whole=False):
        """items: [(日志, 解析结果, 交易发起人, 时间戳)]。"""
        # 任何人都能发假币，并伪造"从你的地址转出"的记录。未知代币必须是监控地址自己
        # 操作的，或者有真实流动性，才会提醒
        trusted = [parsed[0] in self.book.listed or (
            origin in self.config.watched and origin in parsed[1:3]) for _, parsed, origin, _ in items]
        liquid = self.book.liquid({item[1][0] for item, ok in zip(items, trusted) if not ok})
        mass = self._mass_airdrops([(item[0]["transactionHash"], item[1][0]) for item, ok in zip(items, trusted)
                                    if not ok and item[1][0] in liquid])
        infos, found = self.book.infos({parsed[0] for _, parsed, _, _ in items}), []
        for (entry, (contract, sender, recipient, amount), _, timestamp), ok in zip(items, trusted):
            token = infos[contract]
            found.append(Transfer(
                entry["transactionHash"], str(int(entry["logIndex"], 16)),
                int(entry["blockNumber"], 16), timestamp, token.symbol,
                Decimal(amount).scaleb(-(token.decimals or 0)), sender, recipient, contract,
                ok or contract in liquid and (entry["transactionHash"], contract) not in mass, whole))
        return found

    def _mass_airdrops(self, pairs):
        """返回 [(交易, 代币)] 中属于群发空投的。垃圾币也会建一个真的池子，只看流动性拦不住。"""
        hashes = list(dict.fromkeys(tx for tx, _ in pairs))
        receipts = dict(zip(hashes, self._receipts(hashes)))
        return {(tx, contract) for tx, contract in pairs if sum(
            entry["address"].lower() == contract and entry["topics"][:1] == [TRANSFER_TOPIC]
            for entry in receipts[tx]["logs"]) >= MASS_TRANSFERS}

    # ---- 钱包：盯余额和交易序号，有变化再定位到具体区块，读取其中的交易

    def balances(self, addresses, block):
        """一次请求查完所有地址的余额，返回 {地址: 余额}。"""
        answers = self.book.read([(MULTICALL, GET_BALANCE + word(a)) for a in addresses], hex(block))
        return {a: int(answer, 16) for a, answer in zip(addresses, answers)}

    def states(self, queries):
        """queries: [(地址, 区块)]，按顺序返回对应的 State。"""
        calls = []
        for address, block in queries:
            calls += [("eth_getBalance", [address, hex(block)]),
                      ("eth_getTransactionCount", [address, hex(block)])]
        values = [int(v, 16) for v in self.nodes.batch(calls)] if calls else []
        return [State(*values[i:i + 2]) for i in range(0, len(values), 2)]

    def wallet_transfers(self, intervals):
        """找出每个地址在 (first, last] 之间的 BNB 转账，以及相关交易里的代币转账。

        intervals: [(地址, first, 起点状态, last, 终点状态)]
        返回 {地址: 转账列表或异常}，一个地址出错不影响其他地址。
        """
        try:
            located = self._locate(intervals)
        except (TooManyChanges, HistoryPruned) as e:
            if len(intervals) > 1:  # 逐个地址重试，找出真正有问题的那个
                results = {}
                for interval in intervals:
                    results.update(self.wallet_transfers([interval]))
                return results
            address, first, before, last, after = intervals[0]
            log.warning("%s: 无法定位 %d-%d 之间的明细，只报告余额净变动: %s",
                        address, first, last, e)
            return {address: self.summary(address, last, after.balance - before.balance)}
        except SourceError as e:  # 临时故障，保留进度，下一轮重试
            return {interval[0]: e for interval in intervals}
        results = {interval[0]: [] for interval in intervals}
        located.sort(key=lambda x: x[1])
        for i in range(0, len(located), EXPLAIN_BATCH):
            part = located[i:i + EXPLAIN_BATCH]
            try:
                natives = self._native_logs(part) if self.config.native_log else {}
            except FAILURES as e:
                results.update({address: e for address, *_ in part})
                continue
            blocks, receipts = self._prefetch(part)
            for address, number, before, after in part:
                if isinstance(results[address], Exception):
                    continue
                try:
                    if number not in blocks:
                        blocks[number] = self.nodes.call("eth_getBlockByNumber", [hex(number), True])
                    results[address] += self._explain(
                        address, number, blocks[number], receipts, before, after,
                        natives.get((address, number), []))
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
        """查找状态发生变化的区块。所有地址同步推进，每一层只需一次批量查询。

        间隔大时二分，间隔小时一次查完中间所有区块，少等几次往返。
        """
        found, steps = [], {}
        while intervals:
            pending, queries = [], []
            for address, low, before, high, after in intervals:
                if before == after:
                    continue
                if high - low == 1:
                    found.append((address, high, before, after))
                    continue
                middles = range(low + 1, high) if high - low <= SMALL_GAP else [(low + high) // 2]
                steps[address] = steps.get(address, 0) + len(middles)
                if steps[address] > MAX_LOCATE_STEPS:
                    raise TooManyChanges(f"变动过于频繁，已查询 {MAX_LOCATE_STEPS} 次")
                pending.append((address, low, before, high, after, middles))
                queries += [(address, block) for block in middles]
            states, intervals = iter(self.states(queries)), []
            for address, low, before, high, after, middles in pending:
                for block in [*middles, high]:
                    state = after if block == high else next(states)
                    intervals.append((address, low, before, block, state))
                    low, before = block, state
        return found

    def _explain(self, address, number, block, receipts, before, after, natives=()):
        """用区块内的交易解释余额变化，剩余部分就是合约内部转账。"""
        timestamp = int(block["timestamp"], 16)
        related = self._related(block, address)
        missing = [t["hash"] for t in related if t["hash"] not in receipts]
        receipts.update(zip(missing, self._receipts(missing)))
        found, items, causes, rest = [], [], [], after.balance - before.balance
        for tx in related:
            receipt = receipts[tx["hash"]]
            success = int(receipt["status"], 16) == 1
            value = int(tx["value"], 16) if success else 0
            sender = tx["from"].lower()
            recipient = (tx.get("to") or receipt.get("contractAddress") or "").lower()
            if sender == address:
                rest += value + paid_fee(receipt, tx)
            if recipient == address:
                rest -= value
            if value and sender != recipient and not self.config.native_log:
                found.append(self._native(tx["hash"], "native", number, timestamp, value,
                                          sender, recipient))
            if success and tx["input"][:10] not in PLAIN_CALLS:
                causes.append((tx["hash"], receipt))
            if success and sender == address and tx["input"][:10] not in PLAIN_CALLS:
                positions, shares = self.positions(receipt, address)
                if positions:
                    found.append(Liquidity(tx["hash"], address, positions, shares))
                if any(p.owned for p in positions):
                    # 挪仓时资金可能不经过钱包。留一条数量为 0 的记录，保证会提醒
                    found.append(self._native(tx["hash"], "lp", number, timestamp, 0, address, ""))
            for entry in receipt["logs"]:
                parsed = self.parse(entry)
                if parsed and not self.config.watched.keys().isdisjoint(parsed[1:3]):
                    items.append((entry, parsed, sender, timestamp))
        if self.config.native_log:  # 主币变动都有日志，不用再推算合约内部转账
            known = {t["hash"] for t in related}
            return found + self._tokens(items, whole=True) + self._tokens([
                (e, self.parse(e), "", timestamp) for e in natives if e["transactionHash"] not in known])
        if rest:
            # 尽量关联到具体交易，例如卖出代币换回 BNB。同一区块里有多笔时，取其中兑回了 BNB
            # 的那一笔；仍不能确定的先留空，发送前再用代币日志关联
            if len(causes) > 1:
                causes = [(h, r) for h, r in causes if self._unwrapped(r) >= rest > 0]
            tx = causes[0][0] if len(causes) == 1 else ""
            found.append(self._native(tx, f"internal:{address}:{number}", number, timestamp,
                                      abs(rest), "" if rest > 0 else address,
                                      address if rest > 0 else "", whole=bool(tx)))
        return found + self._tokens(items, whole=True)

    # ---- 流动性：从交易回执里识别添加、撤出和领取手续费

    def positions(self, receipt, address):
        """返回 (流动性操作, LP 份额代币)。新的池子类型在这里接入，例如 V4 的解码结果直接加进 found。"""
        found, shares = self._pool_positions(receipt["logs"])
        if self.config.v4:
            found += read_v4(receipt, self.config.v4, self.book.read, self._decimals, self._block_logs)
        self._check_owners(found, receipt, address)
        return found, shares

    def _check_owners(self, positions, receipt, address):
        """仓位在钱包名下，才能肯定是钱包自己的操作：发射台也会在用户买币的交易里替项目方建池。"""
        minted, holders = set(), {}
        for entry in receipt["logs"]:
            topics = entry["topics"]
            if len(topics) == 4 and topics[0] == TRANSFER_TOPIC:   # NFT 转移
                key, giver = (entry["address"].lower(), str(int(topics[3], 16))), topics[1][-40:]
                burned = not int(topics[2], 16)
                holders[key] = "0x" + (giver if burned else topics[2][-40:]).lower()
                if not int(giver, 16):
                    minted.add(key)
        missing = list(dict.fromkeys((p.manager, p.number) for p in positions
                                     if p.number and (p.manager, p.number) not in holders))
        if missing:
            calls = [(manager, OWNER_OF + word(int(number))) for manager, number in missing]
            try:
                answers = self.book.read(calls, receipt["blockNumber"])
            except HistoryPruned:
                answers = self.book.read(calls)
            holders.update((key, "0x" + answer[-40:].lower()) for key, answer in zip(missing, answers)
                           if len(answer or "") == 66)
        for p in positions:
            key = p.manager, p.number
            p.owned, p.opened = bool(p.number) and holders.get(key) == address, key in minted

    def _decimals(self, contract):
        return self.book.infos([contract])[contract].decimals if contract else self.config.native.decimals

    def _block_logs(self, contract, topics, block):
        try:
            return self.logs(block, block, topics, "free_logs", contract)
        except SourceError:
            return []  # 只影响本金的精确度，不值得为它重试

    def _pool_positions(self, logs):
        """识别 V2 和 V3 类池子。"""
        events, moved = pool_events(logs), {}
        if not events:
            return [], []
        for token, sender, recipient, amount in filter(None, map(parse_log, logs)):
            for key in ((token, sender, "out"), (token, recipient, "in")):
                moved[key] = moved.get(key, 0) + amount
        self._learn_pools({pool for pool, *_ in events})
        numbers = {}   # (仓位合约, 操作) -> [(编号, 数量)]
        for entry in logs:
            topics, data = entry["topics"], entry["data"][2:]
            if len(topics) == 2 and topics[0] in NFT_EVENTS and len(data) == 192:
                numbers.setdefault((entry["address"].lower(), NFT_EVENTS[topics[0]]), []).append((
                    str(int(topics[1], 16)), [int(data[64:128], 16), int(data[128:], 16)]))
        found, shares = [], set()
        for (pool, version, owner, low, high), totals in events.items():
            if not self.pools.get(pool):
                continue
            token0, token1, fee = self.pools[pool]
            added, burned, taken = totals[:2], totals[2:4], totals[4:]
            # 事件可以伪造，池子里必须真的有这么多代币进出。留 1% 余量给转账扣税的代币
            if any(amount * 100 > moved.get((token, pool, way), 0) * 101 for amounts, way in ((added, "in"), (taken, "out"))
                   for token, amount in zip((token0, token1), amounts)):
                continue
            if version == "V2":
                shares.add(pool)
                parts = [("add", added), ("remove", taken)]
            else:
                # 撤出时先记账（Burn）再一起取走（Collect），多取的部分就是手续费
                # 撤出后还没领取的，taken 是 0，本金以 burned 为准
                principal = [min(b, t) for b, t in zip(burned, taken)] if any(taken) else burned
                parts = [("add", added), ("remove", principal),
                         ("collect", [max(t - p, 0) for t, p in zip(taken, principal)])]
            prices = [None if tick is None or abs(tick) >= FULL_TICK else self._tick_price(tick, token0, token1)
                      for tick in (low, high)]
            manager = "0x" + owner[-40:].lower() if owner else ""
            for action, amounts in parts:
                if any(amounts):
                    known = numbers.get((manager, action), [("", amounts)])
                    found.append(Position(
                        action, version, token0, token1, *amounts, fee, *prices, manager=manager,
                        number=next((n for n, x in known if x == amounts), known[0][0])))
        return found, sorted(shares)

    def _learn_pools(self, pools):
        """读取没见过的池子由哪两种代币组成。"""
        missing = sorted(pool for pool in pools if pool not in self.pools)
        for pool in missing:
            try:
                *tokens, fee = self.book.read([(pool, data) for data in (TOKEN0, TOKEN1, POOL_FEE)])
            except Reverted:  # 恶意合约耗光 gas
                tokens, fee = (None, None), None
            if all(len(t or "") == 66 for t in tokens):
                tokens = ["0x" + t[-40:] for t in tokens]
                fee = Decimal(int(fee, 16)) / 10000 if len(fee or "") == 66 else None
                self.pools[pool] = (*tokens, fee if fee is not None and fee < 100 else None)
                self.book.infos(tokens)  # 顺便记下名称和精度
            elif "0x" in tokens:
                self.pools.pop(pool, None)  # 节点可能还没同步到这个新池子，下次再查
            else:
                self.pools[pool] = None

    def _tick_price(self, tick, token0, token1):
        infos = self.book.infos([token0, token1])
        return Decimal("1.0001") ** tick * Decimal(10) ** (
            (infos[token0].decimals or 0) - (infos[token1].decimals or 0))

    def _native_logs(self, located):
        """一次查完这些地址在这段区块里的主币变动，返回 {(地址, 区块): [日志]}。"""
        addresses = ["0x" + word(a) for a in dict.fromkeys(a for a, *_ in located)]
        numbers, found = [number for _, number, _, _ in located], {}
        for topics in ([TRANSFER_TOPIC, addresses], [TRANSFER_TOPIC, None, addresses]):
            for entry in self.logs(min(numbers), max(numbers), topics, "free", self.config.native_log):
                for address in (self.parse(entry) or ())[1:3]:
                    found.setdefault((address, int(entry["blockNumber"], 16)), {})[entry["logIndex"]] = entry
        return {key: list(entries.values()) for key, entries in found.items()}

    def _unwrapped(self, receipt):
        """交易里一共有多少 WBNB 兑回了 BNB。有的链用转给零地址表示兑回。"""
        return sum(p[3] for p in (parse_wrap(e, self.wrapped) or parse_log(e) for e in receipt["logs"])
                   if p and p[0] == self.wrapped and p[2] in (self.wrapped, "0x" + "0" * 40))

    def summary(self, address, last, change):
        if not change:
            return []
        return [self._native("", f"summary:{address}:{last}", last, int(time.time()), abs(change),
                             "" if change > 0 else address, address if change > 0 else "")]

    def _native(self, tx, index, block, timestamp, value, sender, recipient, whole=True):
        return Transfer(tx, index, block, timestamp, self.config.native.symbol,
                        Decimal(value).scaleb(-self.config.native.decimals), sender, recipient,
                        whole=whole)


# ---------------------------------------------------------------- 存储

def lock_database(path):
    """防止重复启动：两个程序共用一个数据库会重复推送。返回的文件要一直开着。"""
    try:
        handle = open(f"{path}.lock", "w")
    except OSError as e:
        raise ConfigError(f"无法创建锁文件 {path}.lock: {e}") from None
    if fcntl:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            raise ConfigError(f"已经有一个程序在使用 {path}，不能重复启动") from None
    return handle


class Store:
    """扫描进度、交易、待发通知和付费用量都保存在 SQLite 中，重启后从断点继续。

    几个线程共用一个连接，所有读写都要先拿到锁。
    """

    def __init__(self, path):
        self.lock = threading.RLock()
        try:
            self._open(path)
        except sqlite3.Error as e:
            raise ConfigError(f"无法打开数据库 {path}: {e}") from None

    def _open(self, path):
        self.db = sqlite3.connect(path, timeout=5, check_same_thread=False)
        used = self.db.execute("SELECT 1 FROM sqlite_master WHERE name = 'transfers'").fetchone()
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if used and version not in (3, DB_VERSION):
            self.db.close()
            raise ConfigError(f"{path} 是旧版本程序的数据库，请在配置里把 database 改成新的文件名")
        if self.db.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            self.db.execute("PRAGMA journal_mode = WAL")  # 运行期间也能同时执行 check 和 hidden
        self.db.execute("PRAGMA synchronous = NORMAL")
        if version != DB_VERSION:
            self.db.execute("BEGIN IMMEDIATE")  # 拿到写锁后再看一次，可能刚被另一个程序升级过
            version = self.db.execute("PRAGMA user_version").fetchone()[0]
            self.db.execute("ROLLBACK")
            if version != DB_VERSION:
                self._create(migrate=version == 3)

    def _create(self, migrate):
        """新建数据库，或把版本 3 原地升级，进度和记录都保留。"""
        upgrade = """
            ALTER TABLE transfers ADD COLUMN created_at INTEGER NOT NULL DEFAULT 0;
            ALTER TABLE transfers ADD COLUMN whole INTEGER NOT NULL DEFAULT 1;
        """ if migrate else ""
        self.db.executescript("BEGIN IMMEDIATE;" + upgrade + f"""
            CREATE TABLE IF NOT EXISTS token_cursor (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                start_block INTEGER NOT NULL, next_block INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS paid_cursor (
                id INTEGER PRIMARY KEY CHECK (id = 1), next_block INTEGER NOT NULL);
            INSERT OR IGNORE INTO paid_cursor SELECT 1, next_block FROM token_cursor;
            CREATE TABLE IF NOT EXISTS states (
                address TEXT PRIMARY KEY, block INTEGER NOT NULL,
                balance TEXT NOT NULL, nonce INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS transfers (
                id INTEGER PRIMARY KEY, tx TEXT NOT NULL, idx TEXT NOT NULL,
                block INTEGER NOT NULL, timestamp INTEGER NOT NULL, symbol TEXT NOT NULL,
                amount TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
                contract TEXT NOT NULL, visible INTEGER NOT NULL,
                created_at INTEGER NOT NULL DEFAULT 0, whole INTEGER NOT NULL DEFAULT 1,
                UNIQUE (tx, idx));
            CREATE INDEX IF NOT EXISTS transfer_blocks ON transfers (block);
            CREATE TABLE IF NOT EXISTS tokens (
                contract TEXT PRIMARY KEY, symbol TEXT NOT NULL, decimals INTEGER);
            CREATE TABLE IF NOT EXISTS liquidity (
                contract TEXT PRIMARY KEY, ok INTEGER NOT NULL, checked_at INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS deliveries (
                transfer_id INTEGER NOT NULL REFERENCES transfers(id), notifier TEXT NOT NULL,
                sent_at INTEGER, PRIMARY KEY (transfer_id, notifier));
            CREATE INDEX IF NOT EXISTS pending ON deliveries (notifier) WHERE sent_at IS NULL;
            CREATE TABLE IF NOT EXISTS positions (
                tx TEXT NOT NULL, address TEXT NOT NULL, data TEXT NOT NULL, PRIMARY KEY (tx, address));
            CREATE TABLE IF NOT EXISTS paid_usage (day TEXT PRIMARY KEY, requests INTEGER NOT NULL);
            PRAGMA user_version = {DB_VERSION};
            COMMIT;
        """)

    def _all(self, sql, args=()):
        with self.lock:
            return self.db.execute(sql, args).fetchall()

    def _one(self, sql, args=()):
        return next(iter(self._all(sql, args)), None)

    @contextmanager
    def _write(self):
        with self.lock, self.db:
            yield self.db

    def cursor(self):
        return self._one("SELECT start_block, next_block FROM token_cursor")

    def init_cursor(self, block):
        with self._write() as db:
            db.execute("INSERT INTO token_cursor VALUES (1, ?, ?)", (block, block))
            db.execute("INSERT INTO paid_cursor VALUES (1, ?)", (block,))

    def paid_cursor(self):
        return self._one("SELECT next_block FROM paid_cursor")[0]

    def known(self, tx, index):
        return self._one("SELECT 1 FROM transfers WHERE tx = ? AND idx = ?", (tx, index)) is not None

    def token(self, contract):
        return self._one("SELECT symbol, decimals FROM tokens WHERE contract = ?", (contract,))

    def save_token(self, contract, symbol, decimals):
        with self._write() as db:
            db.execute("INSERT OR REPLACE INTO tokens VALUES (?, ?, ?)", (contract, symbol, decimals))

    def liquidity(self, contract):
        now = int(time.time())
        row = self._one("SELECT ok FROM liquidity WHERE contract = ? AND checked_at > "
                        "CASE WHEN ok THEN ? ELSE ? END",
                        (contract, now - LIQUIDITY_TTL, now - NO_LIQUIDITY_TTL))
        return bool(row[0]) if row else None

    def save_liquidity(self, results):
        with self._write() as db:
            db.executemany("INSERT OR REPLACE INTO liquidity VALUES (?, ?, ?)",
                           [(contract, int(ok), int(time.time())) for contract, ok in results.items()])

    def states(self):
        return {a: (block, State(int(balance), nonce)) for a, block, balance, nonce in
                self._all("SELECT address, block, balance, nonce FROM states")}

    def save(self, transfers, notifiers, next_block=None, paid_block=None, states=None):
        """交易、待发通知和扫描进度在同一个事务里提交，中途崩溃也不会漏。

        states: {地址: (区块, State)}
        """
        added = 0
        with self._write() as db:
            for t in transfers:
                if isinstance(t, Liquidity):
                    db.execute("INSERT OR REPLACE INTO positions VALUES (?, ?, ?)", (
                        t.tx, t.address, json.dumps([[asdict(p) for p in t.positions], t.shares], default=str)))
                    continue
                row = db.execute(
                    "INSERT OR IGNORE INTO transfers (tx, idx, block, timestamp, symbol, amount,"
                    " sender, recipient, contract, visible, created_at, whole)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (t.tx, t.index, t.block, t.timestamp, t.symbol, format(t.amount, "f"),
                     t.sender, t.recipient, t.contract, int(t.visible), int(time.time()), int(t.whole)))
                if row.rowcount:
                    added += 1
                    db.executemany("INSERT INTO deliveries VALUES (?, ?, NULL)",
                                   [(row.lastrowid, n) for n in notifiers])
                elif t.whole:  # 日志先扫到了，现在又从回执里确认了一遍
                    db.execute("UPDATE transfers SET whole = 1 WHERE tx = ? AND idx = ?", (t.tx, t.index))
            if next_block is not None:
                db.execute("UPDATE token_cursor SET next_block = MAX(next_block, ?)", (next_block,))
            if paid_block is not None:
                db.execute("UPDATE paid_cursor SET next_block = MAX(next_block, ?)", (paid_block,))
            db.executemany(
                "INSERT OR REPLACE INTO states VALUES (?, ?, ?, ?)",
                [(a, block, str(s.balance), s.nonce) for a, (block, s) in (states or {}).items()])
        return added

    _FIELDS = ("t.id, t.created_at, t.tx, t.idx, t.block, t.timestamp, t.symbol, t.amount, t.sender,"
               " t.recipient, t.contract, t.visible, t.whole FROM transfers t")

    @staticmethod
    def _load(row):
        """返回 (编号, 入库时间, Transfer)。"""
        return row[0], row[1], Transfer(*row[2:7], Decimal(row[7]), *row[8:11],
                                        bool(row[11]), bool(row[12]))

    def pending(self, notifier, after):
        """待发通知，同一笔交易的各条记录排在一起。after: 上一页末尾的 (区块, 交易, 编号)。"""
        return [self._load(row) for row in self._all(
            f"SELECT {self._FIELDS} JOIN deliveries d ON d.transfer_id = t.id"
            " WHERE d.notifier = ? AND d.sent_at IS NULL AND (t.block, t.tx, t.id) > (?, ?, ?)"
            " ORDER BY t.block, t.tx, t.id LIMIT ?", (notifier, *after, PENDING_LIMIT))]

    def orphans(self):
        """还没发送、也不知道属于哪笔交易的合约内部转账。"""
        return [self._load(row) for row in self._all(
            f"SELECT DISTINCT {self._FIELDS} JOIN (SELECT transfer_id FROM deliveries"
            " WHERE sent_at IS NULL) d ON t.id = d.transfer_id"
            " WHERE t.tx = '' AND t.idx LIKE 'internal:%'")]

    def adopt(self, ident, t):
        """同一区块里，这个地址恰好只有一笔可信的代币交易时，把内部转账归到那一笔。

        已经读过回执的交易（whole）不算：定位时已经判断过，不是它带来的。
        """
        address = t.recipient or t.sender
        rows = self._all(
            "SELECT DISTINCT tx FROM transfers WHERE block = ? AND contract != '' AND visible"
            " AND NOT whole AND tx != '' AND ? IN (sender, recipient) LIMIT 2", (t.block, address))
        if len(rows) == 1:
            with self._write() as db:
                db.execute("UPDATE transfers SET tx = ? WHERE id = ?", (rows[0][0], ident))

    def positions(self, tx):
        """返回 {地址: (流动性操作, LP 份额代币)}。"""
        found = {}
        for address, data in self._all("SELECT address, data FROM positions WHERE tx = ?", (tx,)):
            positions, shares = json.loads(data)
            for p in positions:
                p.update({key: p[key] and Decimal(p[key]) for key in ("fee", "low", "high")})
            found[address] = [Position(**p) for p in positions], shares
        return found

    def mark_sent(self, notifier, ids):
        if ids:
            with self._write() as db:
                db.executemany(
                    "UPDATE deliveries SET sent_at = ? WHERE notifier = ? AND transfer_id = ?",
                    [(int(time.time()), notifier, i) for i in ids])

    def prune(self, before):
        """清理很久以前、已经发送的记录。"""
        with self._write() as db:
            db.execute("DELETE FROM transfers WHERE created_at < ? AND timestamp < ? AND id NOT IN"
                       " (SELECT transfer_id FROM deliveries WHERE sent_at IS NULL)", (before, before))
            db.execute("DELETE FROM positions WHERE tx NOT IN (SELECT tx FROM transfers)")
            db.execute("DELETE FROM deliveries WHERE sent_at < ?"
                       " AND transfer_id NOT IN (SELECT id FROM transfers)", (before,))

    def forget(self, watched, notifiers):
        """清理不再监控的地址的进度，免得以后重新加入时补报旧交易。返回已停用渠道的未发送条数。"""
        with self._write() as db:
            for address in set(self.states()) - set(watched):
                db.execute("DELETE FROM states WHERE address = ?", (address,))
        return {name: count for name, count in self._all(
            "SELECT notifier, COUNT(*) FROM deliveries WHERE sent_at IS NULL GROUP BY notifier")
            if name not in notifiers}

    def hidden(self, since):
        return self._all(
            "SELECT contract, symbol, COUNT(*), MAX(tx) FROM transfers"
            " WHERE NOT visible AND timestamp > ? GROUP BY contract ORDER BY 3 DESC", (since,))

    def usage(self):
        row = self._one("SELECT requests FROM paid_usage WHERE day = date('now')")
        return row[0] if row else 0

    def add_usage(self, count):
        with self._write() as db:
            db.execute("INSERT INTO paid_usage VALUES (date('now'), ?) ON CONFLICT (day)"
                       " DO UPDATE SET requests = requests + excluded.requests", (count,))


# ---------------------------------------------------------------- 通知

def plain(text):
    """去掉 HTML 标记，用于不支持格式的渠道。"""
    return html.unescape(re.sub(r"<[^>]+>", "", text))


class Notifier:
    def __init__(self, raw, http=None):
        self.raw, self.name = raw, raw.get("name", raw["type"])
        self.http = http
        labels = raw.get("only_labels") or []
        if not isinstance(labels, list) or not all(isinstance(x, str) for x in labels):
            raise ConfigError(f"通知 {raw['type']} 的 only_labels 必须是标签列表")
        self.only_labels = set(labels)

    def wants(self, labels):
        """only_labels 为空时全收；否则只收这些标签地址的交易。"""
        only = getattr(self, "only_labels", None)
        return not only or bool(only & set(labels))

    def send(self, text):
        raise NotImplementedError


class Console(Notifier):
    def send(self, text):
        print(plain(text) + "\n", flush=True)


class Telegram(Notifier):
    def __init__(self, raw, http=None):
        # 私聊每秒可发 1 条；群和频道每分钟约 20 条
        private = re.fullmatch(r"\d+", str(raw["chat_id"]))
        super().__init__(raw, http or Http(min_interval=1.05 if private else 3.1,
                                          attempts=3, timeout=30))

    def send(self, text):
        base = self.raw.get("api_base", "https://api.telegram.org")
        message = {"chat_id": self.raw["chat_id"], "text": text, "parse_mode": "HTML",
                   "link_preview_options": {"is_disabled": True}}
        url = f"{base}/bot{self.raw['token']}/sendMessage"
        try:
            reply = self.http.json(url, message)
        except SourceError as e:
            if "can't parse" not in str(e):
                raise
            del message["parse_mode"]  # 格式有误时改发纯文字，不能让一条消息堵住后面的
            reply = self.http.json(url, {**message, "text": plain(text)})
        if not isinstance(reply, dict) or not reply.get("ok"):
            raise SourceError(f"Telegram 拒绝了消息: {reply}")


class Bark(Notifier):
    def __init__(self, raw, http=None):
        super().__init__(raw, http or Http(min_interval=0.5, attempts=3, timeout=30))

    def send(self, text):
        base = self.raw.get("api_base", "https://api.day.app")
        body = plain(text)
        title = body.split("\n", 1)[0].strip()[:60] or "地址监控"
        message = {"device_key": self.raw["key"], "title": title, "body": body,
                   "group": self.raw.get("group", "Muse")}
        reply = self.http.json(f"{base}/push", message)
        if not isinstance(reply, dict) or reply.get("code") != 200:
            raise SourceError(f"Bark 拒绝了消息: {reply}")


NOTIFIERS = {"console": (Console, ()), "telegram": (Telegram, ("token", "chat_id")),
             "bark": (Bark, ("key",))}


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


def dollars(amount):
    """美元金额，保留两位小数；不到 1 美元的保留 4 位有效数字。"""
    if amount < 1:
        return "$" + short(amount)
    return "$" + format(amount, ",.2f").removesuffix(".00")


def brief(value):
    """缩短地址和哈希。"""
    return f"{value[:8]}…{value[-4:]}"


def link(url, text):
    return f'<a href="{html.escape(url)}">{html.escape(text, quote=False)}</a>'


class Monitor:
    """三条线各自循环，互不阻塞：

    钱包      免费节点，约 1 秒一轮，发现 BNB 变动和地址自己的买卖
    代币日志  免费节点快扫，付费节点定时核对，发现由别人发起的代币转账
    发送      一笔交易的记录凑齐后立即推送
    """

    def __init__(self, config, http=None):
        self.config = config
        self.store = Store(config.database)
        self.nodes = Nodes(config, self.store, http)
        self.chain = Chain(config, self.nodes, self.store)
        self.listed = self.chain.book.listed
        self.names = [n.name for n in config.notifiers]
        self.stop, self.crashed = threading.Event(), False
        # 地址 -> (已核对到的区块, State)
        self.states = {a: s for a, s in self.store.states().items() if a in config.watched}
        # 地址 -> 余额已检查到的区块。余额每轮都查，交易序号隔一阵才查，所以比 states 更新
        self.checked = {a: block for a, (block, _) in self.states.items()}
        self.failing_since, self.alerted, self.limit_day = {}, set(), None
        self.notices = {name: collections.deque(maxlen=20) for name in self.names}
        self._saved_at = self._paid_due = self._nonce_due = float("-inf")
        self._head = None                   # 上一轮钱包扫描到的区块
        self.started, self.caught_up = int(time.time()), False
        self._unmarked = {name: [] for name in self.names}   # 已发出、但还没能写进数据库的编号
        self._adds = {n.name: {} for n in config.notifiers}   # 渠道 -> {仓位: 上次提醒加仓的时间}
        self._partial = {}                  # (渠道, 交易) -> 多张卡片的交易已经发出几张
        self._muted = {}                    # 发送失败的渠道 -> 什么时候再试
        self.beats, self._pruned_at = {}, float("-inf")
        # 主币的美元价格，以及何时更新的、何时再更新
        self.price, self._priced_at, self._price_due = None, float("-inf"), float("-inf")
        self._reported, self._stuck = {}, {}

    # ---- 把链上记录整理成消息

    def token_of(self, contract):
        """可信代币或 BNB 的配置，未知代币返回 None。"""
        return self.listed.get(contract) if contract else self.config.native

    def is_dust(self, contract, amount):
        token = self.token_of(contract)
        return amount < max(token.min_amount / 1000 if token else DUST, DUST)

    def notable(self, t):
        if t.index == "lp":
            return False  # 只是流动性操作的标记，没有实际进出
        token = self.token_of(t.contract)
        return t.amount >= token.min_amount if token else not self.is_dust(t.contract, t.amount)

    def describe(self, legs):
        """legs: 同一笔交易里的全部记录。有进有出的合并成一条买卖消息，其余逐条列出。"""
        watched = self.config.watched
        legs = [t for t in legs if t.visible and (t.sender in watched or t.recipient in watched)]
        if not any(self.notable(t) or t.index == "lp" for t in legs):
            return []
        texts, used, carded, liquidity = [], set(), set(), {}
        for tx in dict.fromkeys(t.tx for t in legs):
            for address, (positions, shares) in self.store.positions(tx).items():
                known = liquidity.setdefault(address, ([], []))
                known[0].extend(positions)
                known[1].extend(shares)
        symbols = {t.contract: t.symbol for t in legs}
        for address in dict.fromkeys(a for t in legs for a in (t.sender, t.recipient) if a in watched):
            mine = [i for i, t in enumerate(legs) if address in (t.sender, t.recipient)]
            net = {}
            for t in (legs[i] for i in mine):
                net[t.contract] = net.get(t.contract, 0) + (
                    t.amount if t.recipient == address else -t.amount)
            # 夹带的粉尘不能让一笔单向转账变成买卖
            net = {c: amount for c, amount in net.items() if not self.is_dust(c, abs(amount))}
            got = [(c, symbols[c], amount) for c, amount in net.items() if amount > 0]
            paid = [(c, symbols[c], -amount) for c, amount in net.items() if amount < 0]
            cards = self.liquidity(address, got, paid, *liquidity[address], [legs[i] for i in mine]
                                   ) if address in liquidity else []
            if got and paid and not cards:
                cards = [self.trade(address, got, paid, legs[mine[0]])]
            if cards:
                texts += cards
                used.update(mine)
                carded.add(address)
        # 转给另一个监控地址的那部分，对方没有自己的卡片时要单独列出
        return texts + [self.transfer(t) for i, t in enumerate(legs) if self.notable(t) and (
            i not in used or (watched.keys() & {t.sender, t.recipient}) - carded)]

    def worth(self, contract, amount=1):
        """按美元估值。只认稳定币和主币，其他代币返回 None。"""
        token = self.token_of(contract)
        if token and token.usd:
            return Decimal(amount)
        if contract in ("", self.chain.wrapped) and self.price and (
                time.monotonic() - self._priced_at < PRICE_TTL):
            return amount * self.price
        return None

    def refresh_price(self):
        """更新主币的美元价格。失败了只影响美元金额的显示。"""
        try:
            price = None if self.config.native.usd else self.chain.book.native_price(self.chain.wrapped)
            if price:
                self.price, self._priced_at = price, time.monotonic()
        except FAILURES as e:
            log.debug("[%s] 无法更新主币价格: %s", self.config.chain_name, e)

    def offset(self, got, paid):
        """BNB 和 WBNB 等价。一进一出时先互相抵扣，例如花 1 BNB、退回 0.4 WBNB，实际花费 0.6。"""
        same = ("", self.chain.wrapped)
        back, spent = ([x for x in side if x[0] in same] for side in (got, paid))
        if not back or not spent:
            return got, paid
        rest = sum(x[2] for x in spent) - sum(x[2] for x in back)
        net = ([x for x in got if x[0] not in same], [x for x in paid if x[0] not in same])
        if rest > 0:
            net[1].append((*spent[0][:2], rest))
        elif rest < 0:
            net[0].append((*back[0][:2], -rest))
        return net if all(net) else (got, paid)  # 纯粹的 BNB、WBNB 互换不抵扣

    def rank(self, item):
        """稳定币 < 主币 < 其他代币。用低的换高的算买入，反过来算卖出。"""
        token = self.token_of(item[0])
        if item[0] in ("", self.chain.wrapped) and not self.config.native.usd:
            return 1
        return 0 if token and token.quote else 2

    @staticmethod
    def total(items):
        text = " + ".join(f"{short(amount)} {html.escape(symbol, quote=False)}"
                          for _, symbol, amount in items[:4])
        return text + (f" 等 {len(items)} 种" if len(items) > 4 else "")

    def value(self, items):
        each = [self.worth(contract, amount) for contract, _, amount in items]
        return None if None in each else sum(each)

    def trade(self, address, got, paid, sample):
        """一笔有进有出的交易。got、paid: [(合约, 名称, 数量)]。"""
        rank, total, value = self.rank, self.total, self.value
        got, paid = self.offset(got, paid)
        high, low = max(map(rank, got)), max(map(rank, paid))
        title = "🟢 <b>买入</b>" if high > low else "🔴 <b>卖出</b>" if high < low else "🔁 <b>兑换</b>"
        # main 是买卖的标的，other 是付出或收到的钱，rest 是与 other 方向相反的找零
        side, other = (got, paid) if high >= low else (paid, got)
        main = [x for x in side if rank(x) == max(high, low)]
        rest = [x for x in side if x not in main]
        money, change = value(other), value(rest)
        cost = None if None in (money, change) else money - change
        lines, extra = [f"{total(paid)} → {total(got)}"], []
        if high == low:
            cost = value(paid) or value(got)
            if len(got) == len(paid) == 1 and {got[0][0], paid[0][0]} != {"", self.chain.wrapped}:
                extra.append(f"汇率 1 {html.escape(paid[0][1], quote=False)} = "
                             f"{short(got[0][2] / paid[0][2])} {html.escape(got[0][1], quote=False)}")
        elif len(main) == 1 and cost and cost > 0:
            extra.append(f"均价 {dollars(cost / main[0][2])}")
        elif len(main) == len(other) == 1 and not rest:  # 没有美元价格时用计价币表示
            extra.append(f"均价 {short(other[0][2] / main[0][2])} {html.escape(other[0][1], quote=False)}")
        if cost and cost > 0:
            lines[0] += f"  ≈ {dollars(cost)}"
        lines += extra + [self.contract_line(contract, symbol) for contract, symbol, _ in (
            got + paid if high == low else main)[:4] if contract and contract not in self.listed]
        return self.card(title, address, lines, sample)

    def coin(self, contract):
        """返回 (合约, 名称, 精度)。WBNB 和主币的 ERC-20 形式都按主币算。"""
        token = self.token_of(contract)
        symbol, decimals = (token.symbol, token.decimals) if token else (
            self.store.token(contract) or ("未知代币", None))
        if contract in ("", self.chain.wrapped, self.config.native_mirror):
            contract, symbol = "", self.config.native.symbol
        return contract, symbol, decimals or 0

    def liquidity(self, address, got, paid, positions, shares, legs):
        """流动性操作的消息，返回列表。无法确定时返回空列表，按普通交易显示。

        钱包的实际进出与池子的记录对不上时，例如只用一种代币存取，或通过金库存入，
        只显示钱包实际付出和收到的。
        """
        def merge(items):
            """[(合约, 名称, 数量)] 合并同一种币，去掉粉尘。"""
            sums = {}
            for contract, symbol, amount in items:
                sums[contract] = symbol, sums.get(contract, (symbol, 0))[1] + amount
            return {c: (symbol, amount) for c, (symbol, amount) in sums.items()
                    if not self.is_dust(c, abs(amount))}

        def amounts(positions):
            """池子记录的数量，合并成 {合约: (名称, 数量)}。"""
            return merge([(contract, symbol, Decimal(raw).scaleb(-decimals)) for p in positions
                          for token, raw in ((p.token0, p.amount0), (p.token1, p.amount1))
                          for contract, symbol, decimals in [self.coin(token)]])

        def listing(sums, sign=1):
            items = [(c, symbol, sign * amount) for c, (symbol, amount) in sums.items() if sign * amount > 0]
            return sorted(items, key=self.rank, reverse=True)

        net = merge([(*self.coin(c)[:2], sign * amount) for side, sign in ((got, 1), (paid, -1))
                     for c, _, amount in side if c not in shares])
        positions = self._v4_fees(positions, net)
        put = amounts([p for p in positions if p.action == "add"])
        taken = amounts([p for p in positions if p.action != "add"])

        def matches(c):
            """池子的记录与钱包的净进出一致，而且代币真的经过钱包：替金库复投时净额也可能对得上。"""
            change, added, removed = (side.get(c, ("", 0))[1] for side in (net, put, taken))
            sent, received = (sum(t.amount for t in legs if self.coin(t.contract)[0] == c
                                  and getattr(t, way) == address) for way in ("sender", "recipient"))
            near = (added + removed) / 100
            return abs(change - removed + added) <= near and (
                not c or (sent >= added - near and received >= removed - near))   # 主币只有净额，不查

        exact = all(map(matches, {**put, **taken}))
        others = {c: x for c, x in net.items() if c not in put and c not in taken}
        gained, spent = listing(net), listing(net, -1)
        # V2 没有编号，钱包收到或交回了 LP 份额就是自己的操作
        owned = any(p.owned for p in positions) or any(c in shares for c, _, _ in got + paid)
        count = len({t.tx for t in legs})
        actions = {p.action for p in positions}
        if owned and {"add", "remove"} <= actions:
            return [self._moved(address, positions, listing(taken), listing(put), gained, spent, legs)]
        cards, lines = [], []
        if exact and net:
            for action in ("remove", "collect", "add"):
                ps = [p for p in positions if p.action == action]
                items = listing(amounts(ps))
                if action == "collect" and "remove" in actions or not items:
                    continue  # 撤仓时一并领取的手续费，写在撤仓那一条里
                if action == "add" and len(actions) == 1:
                    items = [x for x in spent if x[0] in put]   # 以钱包实际付出的为准
                cards.append((action, ps, items))
        else:
            action = "add" if "add" in actions and (spent or owned) else "remove" if "remove" in actions else "collect"
            if action == "add" and not owned and (
                    not any(amount * 2 >= put[c][1] for c, _, amount in spent if c in put)
                    # V2 按比例存入，付出远多于池子收到的，是代币合约在转账时顺便加池
                    or all(p.version == "V2" for p in positions) and any(
                        amount > put[c][1] * 3 for c, _, amount in spent if c in put)
                    or any(amount * 10 > put.get(c, ("", 0))[1] for c, _, amount in gained)):
                return []  # 池子里的币不是钱包付的，或者钱包拿到很多币：多半是发射台在发币、买币时建池
            if action not in actions or not (spent or gained or owned):
                return []
            ps, moved = [p for p in positions if p.action == action], listing(put if action == "add" else taken)
            if not net and not moved:
                return []  # 例如领取手续费时没有可领的
            if not net:
                where = "资金没有经过钱包" if action == "add" else "钱包没有收到，可能还没领取，或转给了别的地址"
                lines = [f"{self.total(moved)}{self._about(moved)}", where]
            elif action == "add":
                lines = [f"净付出 {self.total(spent)}" + (
                    f"，退回 {self.total(gained)}" if gained else self._about(spent))
                         if spent else f"退回 {self.total(gained)}"]
                lines += [f"实际入池 {self.total(moved)}"] if moved else []
            else:
                lines = [f"净收回 {self.total(gained)}{self._about(gained)}" if gained else ""]
                lines += [f"另付 {self.total(spent)}"] if spent else []
            cards = [(action, ps, None)]
        texts = []
        for i, (action, ps, items) in enumerate(cards):
            if items is not None:
                lines = [self.total(items) + self._about(items, ps[0].version)]
                fees = listing(amounts([p for p in positions if p.action == "collect"])) if action == "remove" else []
                lines += [f"含手续费 {self.total(fees)}{self._about(fees)}"] if fees else []
                if i == len(cards) - 1:
                    lines += [f"另得 {self.total(extra)}"] if (extra := listing(others)) else []
                    lines += [f"另付 {self.total(extra)}"] if (extra := listing(others, -1)) else []
            title = {"add": "LP 开仓" if any(p.opened for p in ps) else "LP 加仓",
                     "remove": "LP 撤仓", "collect": "领取手续费"}[action]
            title += f"（合并 {count} 笔）" if count > 1 else ""
            texts.append(self._lp_card(title, address, list(filter(None, lines)), ps, legs[-1 if count > 1 else 0]))
        return texts

    def _moved(self, address, positions, taken, put, gained, spent, legs):
        """挪仓：在同一笔交易里撤出旧仓位、存入新仓位。"""
        lines = [f"撤出 {self.total(taken)}{self._about(taken)}" if taken else "",
                 f"投入 {self.total(put)}{self._about(put)}" if put else "",
                 f"净收回 {self.total(gained)}" if gained else "", f"净付出 {self.total(spent)}" if spent else ""]
        old, new = ([p for p in positions if (p.action == "add") == added] for added in (False, True))
        return self._lp_card("LP 挪仓", address, list(filter(None, lines)), new, legs[0], old)

    def _lp_card(self, title, address, lines, positions, sample, old=()):
        """流动性卡片。positions 决定显示的币对、费率和区间，old 是挪仓前的仓位。"""
        def pair(p):
            return sorted((self.coin(t) for t in (p.token0, p.token1)), key=self.rank, reverse=True)

        def names(p):
            return " / ".join(html.escape(symbol, quote=False) for _, symbol, _ in pair(p))

        first = positions[0]
        before, heading = ("、".join(dict.fromkeys(map(names, ps))) for ps in (old, positions))
        if before and before != heading:
            heading = f"{before} → {heading}"
        numbers = [list(dict.fromkeys(f"#{p.number}" for p in ps if p.number)) for ps in (old, positions)]
        steps = [" ".join(n) for n in numbers if n]
        terms = [f"仓位 {' → '.join(dict.fromkeys(steps))}"] if steps else []
        fees = dict.fromkeys(f"{format(p.fee.normalize(), 'f')}%" for p in positions if p.fee)
        terms += [f"费率 {'、'.join(fees)}"] if fees else []
        if first.version != "V2":
            ranges = list(dict.fromkeys(map(self._range, positions)))
            terms.append(("" if ranges[0] == "全区间" else "区间 ") + ranges[0] if len(ranges) == 1 else
                         f"{len(ranges)} 个价格区间")
        lines += [" | ".join(terms)] if terms else []
        coins = dict.fromkeys((c, symbol) for p in positions for c, symbol, _ in pair(p))
        lines += [self.contract_line(c, symbol) for c, symbol in list(coins)[:4] if c and c not in self.listed]
        return self.card(f"💧 <b>{title}</b>", address, lines, sample, f"   {heading} · {first.dex or first.version}")

    def _v4_fees(self, positions, net):
        """V4 撤出时会自动带出手续费，事件里没有金额。钱包比本金多收到的就是手续费。"""
        mine = [p for p in positions if p.version == "V4"]
        if not any(p.action != "add" for p in mine) or len({(p.token0, p.token1, p.fee) for p in mine}) > 1:
            return positions
        sample, extra = next(p for p in mine if p.action != "add"), []
        for token, side in ((sample.token0, "amount0"), (sample.token1, "amount1")):
            contract, _, decimals = self.coin(token)
            raw = int(net.get(contract, ("", 0))[1].scaleb(decimals)) if contract in net else 0
            extra.append(raw + sum(getattr(p, side) * (1 if p.action == "add" else -1) for p in mine))
        removed = [p for p in mine if p.action == "remove"]
        if min(extra) < 0 and any(-x * 100 > sum(getattr(p, side) for p in removed)
                                  for x, side in zip(extra, ("amount0", "amount1")) if x < 0):
            return positions  # 与钱包的进出对不上
        action = "collect"
        if removed and not any(p.amount0 or p.amount1 for p in removed):
            action = "remove"  # 不知道当时的价格，分不清本金和手续费，合在一起显示
        rest = [p for p in positions if (p.amount0 or p.amount1) and p.action != "collect" or p.version != "V4"]
        return rest + [replace(sample, action=action, amount0=max(extra[0], 0), amount1=max(extra[1], 0))]

    def _about(self, items, version=""):
        """折合美元。V2 池子两边价值相等，知道一边就能算出总额。"""
        value = self.value(items)
        if value is None and version == "V2" and len(items) == 2:
            value = next((2 * v for v in (self.value([x]) for x in items) if v), None)
        return f"  ≈ {dollars(value)}" if value else ""

    def _range(self, p):
        """价格区间，按人习惯的方向：以稳定币或主币计价。"""
        if p.low is None and p.high is None:
            return "全区间"
        base, quote, low, high = self.coin(p.token0), self.coin(p.token1), p.low, p.high
        if self.rank(base) < self.rank(quote):
            base, quote = quote, base
            low, high = (1 / x if x else None for x in (high, low))
        token = self.token_of(quote[0])
        sign, unit = ("$", "") if token and token.usd else ("", f" {html.escape(quote[1], quote=False)}")
        exact = low, high
        for digits in range(3, 9):  # 一般 4 位有效数字就够，两端太接近时再加
            low, high = (x and format(Decimal(f"{x:.{digits}e}").normalize(), ",f") for x in exact)
            if low != high:
                break
        text = f"{low}–{high}" if low and high else f"{low} 以上" if low else f"{high} 以下"
        return f"{sign}{text}{unit}"

    def transfer(self, t):
        watched = self.config.watched
        incoming, outgoing = t.recipient in watched, t.sender in watched
        title = ("🔁 <b>内部互转</b>" if incoming and outgoing else
                 "🔵 <b>转入</b>" if incoming else "🟠 <b>转出</b>")
        lines = [f"{short(t.amount)} {html.escape(t.symbol, quote=False)}"]
        if value := self.worth(t.contract, t.amount):
            lines[0] += f"  ≈ {dollars(value)}"
        if t.index.startswith("summary:"):
            lines.append("停机或变动频繁期间的净变动，明细请看链接")
        elif outgoing:
            lines.append(f"收款方 {self.who(t.recipient)}")
        else:
            lines.append(f"付款方 {self.who(t.sender)}")
        if t.contract and t.contract not in self.listed:
            lines.append(self.contract_line(t.contract, t.symbol))
        return self.card(title, t.sender if outgoing else t.recipient, lines, t)

    def card(self, title, address, lines, sample, tail=""):
        """一条完整的提醒：谁、做了什么、内容、时间和链接。tail 接在链名后面。"""
        when, now = (datetime.fromtimestamp(at, timezone(timedelta(hours=self.config.utc_offset_hours)))
                     for at in (sample.timestamp, time.time()))
        clock = f"{when:%H:%M:%S}" if when.date() == now.date() else f"{when:%m-%d %H:%M:%S}"
        proof = (f"哈希 {link(self.config.tx_url.replace('{tx}', sample.tx), brief(sample.tx))}" if sample.tx
                 else link(self.config.address_url.replace("{address}", address), "查看明细"))
        return "\n".join([self.who(address, bold=True), f"{title} · {html.escape(self.config.chain_name, quote=False)}{tail}", *lines,
                          f"{clock} | {proof}"])

    def who(self, address, bold=False):
        if not address:
            return "合约内部转账"
        label = html.escape(self.config.watched.get(address) or self.config.contacts.get(address, ""), quote=False)
        page = self.config.address_url.split("#")[0].replace("{address}", address)
        return (f"<b>{label}</b>  " if bold and label else f"{label} " if label else "") + link(page, brief(address))

    def contract_line(self, contract, symbol):
        line = f"合约 <code>{contract}</code>"
        trusted = {t.symbol.casefold() for t in [*self.config.tokens, self.config.native]}
        if symbol.casefold() in trusted:
            line += f"\n⚠️ 与 {html.escape(symbol, quote=False)} 同名，但不是可信名单里的合约"
        if (self.store.token(contract) or (None, None))[1] is None:
            line += "\n⚠️ 读不到精度，数量为最小单位"
        return line

    # ---- 扫描

    def scan_logs(self, route):
        """从上次的位置扫描到最新确认区块，每一段成功后才推进进度。

        免费节点偶尔会静默返回空列表，因此每轮都重扫最近 rescan_blocks 个区块。付费节点有
        自己的进度，会把免费节点扫过的范围再核对一遍。已记录的交易由数据库唯一键去重。
        """
        # 用日志节点自己的进度，免得它还没同步到就去查。付费节点不为此多花请求
        head = self.chain.confirmed_head("free" if route == "paid" else route)
        state = self.store.cursor()
        if state is None:
            start = self.config.start_block
            start = head + 1 if start is None else start
            self.store.init_cursor(start)
            log.info("[%s] 代币日志: 首次运行，从区块 %d 开始监控", self.config.chain_name, start)
            state = (start, start)
        start_block, position = state
        if route == "paid":
            verified = self.store.paid_cursor()
            if verified < position - VERIFY_BLOCKS:
                log.warning("[%s] 付费核对: 跳过太久以前的区块 %d-%d，这一段只有免费节点扫过",
                            self.config.chain_name, verified, position - VERIFY_BLOCKS - 1)
            position = max(verified, position - VERIFY_BLOCKS)
        if position > head:
            return
        first, added, steps = max(start_block, position - self.config.rescan_blocks), 0, 0
        while first <= head and not self.stop.is_set():
            steps += 1
            if route == "paid" and steps > VERIFY_STEPS:
                break  # 剩下的下一轮继续，不耽误免费节点快扫
            self.beat()
            last = min(first + self.config.max_block_range - 1, head)
            try:
                found = self.chain.token_transfers(first, last, route)
            except HistoryPruned:  # 所有节点都明确表示已经没有这么早的日志
                recent = head - self.config.rescan_blocks
                if first < position:
                    first = position  # 重扫的部分可以不要
                elif self.config.paid or first >= recent:
                    raise  # 有付费节点时留给它补
                else:
                    log.warning("代币日志: 跳过已经查不到的区块 %d-%d", first, recent - 1)
                    self.broadcast(f"⚠️ 停机较久，免费节点已查不到 {self.config.chain_name} "
                                   f"区块 {first}-{recent - 1} 的代币日志。"
                                   "期间由别人发起的代币转账没有记录，地址自己的买卖不受影响。")
                    first = recent
                continue
            done = max(last + 1, position)
            added += self.store.save(found, self.names, next_block=done,
                                     paid_block=done if route == "paid" else None)
            first = last + 1
        self.report("付费核对" if route == "paid" else "代币日志", added, f"已扫描到区块 {first - 1}")

    def scan_wallets(self):
        head, addresses = self.chain.confirmed_head(), list(self.config.watched)
        now = time.monotonic()
        if head == self._head and not self._stuck and now < self._nonce_due:
            return  # 还没有新区块
        # 每轮只查余额，一次请求就够。转出一定会扣手续费，余额几乎必变；交易序号隔一阵核对一次，
        # 补上余额恰好没变的情况，例如刚转入就原数转出
        if now >= self._nonce_due or any(a not in self.states for a in addresses):
            suspects = addresses
        else:
            balances = self.chain.balances(addresses, head)
            suspects = [a for a in addresses if balances[a] != self.states[a][1].balance]
        current = dict(zip(suspects, self.chain.states([(a, head) for a in suspects])))
        if suspects is addresses:
            self._nonce_due = now + max(NONCE_SECONDS, len(addresses) / 10)
        changed, done, added, errors = [], [a for a in addresses if a not in current], 0, []
        for address, state in current.items():
            block, old = self.states.get(address, (head - 1, state))  # 新地址以当前余额为起点
            if old == state:
                if block < head:
                    self.states[address] = (head, state)
                done.append(address)
            elif block < head:
                changed.append((address, block, old, head, state))
        # 停机较久的地址单独处理，查历史失败时不影响其他地址
        recent = [x for x in changed if head - x[1] <= RECENT_BLOCKS]
        old = [x for x in changed if head - x[1] > RECENT_BLOCKS]
        groups = [recent] + [old[i:i + WALLET_BATCH] for i in range(0, len(old), WALLET_BATCH)]
        for address, result in (item for group in groups if group and not self.stop.is_set()
                                for item in self.chain.wallet_transfers(group).items()):
            self.beat()
            if isinstance(result, Exception):
                if now - self._stuck.setdefault(address, now) < GIVE_UP_SECONDS:
                    # 不推进这个地址的进度，也不影响其他地址
                    errors.append(f"{address}: {type(result).__name__}: {result}")
                    continue
                log.warning("%s: 持续定位失败，只报告余额净变动: %s", address, result)
                result = self.chain.summary(
                    address, head, current[address].balance - self.states[address][1].balance)
            self._stuck.pop(address, None)
            progress = {address: (head, current[address])}
            added += self.store.save(result, self.names, states=progress)
            self.states.update(progress)
            done.append(address)
        for address in done:
            self.checked[address] = max(head, self.checked.get(address, 0))
        if now - self._saved_at >= 10:  # 没有变化的进度不必每秒写盘
            self.store.save([], self.names, states=self.states)
            self._saved_at = now
        self.report("钱包", added, f"已检查 {len(addresses)} 个地址到区块 {head}")
        self._head, self.caught_up = head, True
        if errors:
            raise SourceError("; ".join(errors))

    def report(self, name, added, text):
        """有新记录时写日志，没有时每分钟写一次，避免刷屏。"""
        now = time.monotonic()
        if added or now - self._reported.get(name, float("-inf")) >= REPORT_SECONDS:
            self._reported[name] = now
            log.info("[%s] %s: %s，新记录 %d 条", self.config.chain_name, name, text, added)

    # ---- 发送

    def deliver(self, notifier=None):
        """发送告警，以及已经凑齐的交易。每个渠道由各自的线程调用，互不影响；不指定时依次发送。"""
        if notifier is None:
            for each in self.config.notifiers:
                self.deliver(each)
            return
        if time.monotonic() < self._muted.get(notifier.name, 0):
            return
        # 先记下两边的进度，后面都以它为准，避免边扫边发时把一笔交易拆开
        progress = {a: self.checked[a] for a in self.config.watched if a in self.checked}
        cursor = self.store.cursor()
        scanned, now = cursor[1] - 1 if cursor else -1, time.time()
        # 刚启动时，等钱包补扫完一轮再开始计时，否则停机前存下的半笔交易会被单独发出
        waiting = not self.caught_up and now - self.started < 5 * HOLD_SECONDS

        def ready(created_at, t):
            checked = min((progress.get(a, -1) for a in (t.sender, t.recipient)
                           if a in self.config.watched), default=t.block)
            if t.block <= checked and (t.whole or t.block <= scanned):
                return True
            return not waiting and max(created_at, self.started) <= now - HOLD_SECONDS

        try:
            self._save_sent(notifier.name)
            for ident, created_at, t in self.store.orphans():
                if ready(created_at, t):
                    self.store.adopt(ident, t)
            notices = self.notices[notifier.name]
            if getattr(notifier, "only_labels", None):
                notices.clear()  # 只看特定地址的渠道不收系统告警
            while notices and not self.stop.is_set():
                notice = notices.popleft()
                try:
                    notifier.send(notice)
                except SourceError:
                    notices.appendleft(notice)
                    raise
            self._deliver(notifier, ready)
        except (SourceError, sqlite3.Error) as e:
            self._muted[notifier.name] = time.monotonic() + RETRY_SECONDS
            self.log_failure(f"通知 {notifier.name}", f"发送失败，稍后重试: {e}")

    def _deliver(self, notifier, ready):
        after, quiet = (-1, "", 0), 0
        while not self.stop.is_set() and (rows := self.store.pending(notifier.name, after)):
            groups = [list(g) for _, g in itertools.groupby(rows, key=lambda r: r[2].tx or r[0])]
            full = len(rows) == PENDING_LIMIT
            if full and len(groups) > 1:
                groups.pop()  # 最后一笔交易可能没取完整，留到下一页
            ident, _, t = groups[-1][-1]
            after = (t.block, t.tx, ident)
            groups.sort(key=lambda group: (group[0][2].block, group[0][0]))  # 同一区块内按入库先后
            cards = []   # [(文字, 所属交易, 随它一起标记为已发送的编号)]
            groups, adds = self._merge_adds(notifier.name, [
                group for group in groups if all(ready(created_at, t) for _, created_at, t in group)])
            for group in groups:
                ids = [ident for ident, _, _ in group]
                labels = {self.config.watched[a] for _, _, t in group
                          for a in (t.sender, t.recipient) if a in self.config.watched}
                if not getattr(notifier, "wants", lambda _: True)(labels):
                    quiet += 1
                    self._unmarked[notifier.name] += ids  # 不属于这个渠道，标记已处理免得堵队列
                    continue
                try:
                    texts = self.describe([t for _, _, t in group])
                except sqlite3.Error:
                    raise  # 数据库暂时读不了，下次再发
                except Exception:  # 一笔无法显示的交易不能堵住后面的
                    log.exception("无法整理交易 %s", group[0][2].tx)
                    texts = [f"⚠️ 有一笔 {self.config.chain_name} 交易无法正常显示\n"
                             + link(self.config.tx_url.replace("{tx}", group[0][2].tx), "查看交易")]
                if texts:
                    # 整笔交易的卡片都发完，才算已发送。上次发到一半的，接着发剩下的
                    skip = min(self._partial.get((notifier.name, ids[0]), 0), len(texts) - 1)
                    cards += [(text, ids[0], []) for text in texts[skip:-1]] + [(texts[-1], ids[0], ids)]
                else:
                    quiet += 1
                    self._unmarked[notifier.name] += ids
            self._save_sent(notifier.name)
            self._send_cards(notifier, cards)
            self._adds[notifier.name].update(dict.fromkeys(adds, time.monotonic()))
            if not full:
                break
        if quiet:
            log.info("[%s] 通知 %s: 过滤了 %d 笔小额或疑似垃圾代币的交易",
                     self.config.chain_name, notifier.name, quiet)

    def _merge_adds(self, name, groups):
        """同一仓位短时间内多次加仓：第一次马上提醒，其余的攒够一分钟再合并成一条。

        返回 (现在要发送的交易, 其中的加仓)。中途撤仓或挪仓时，攒着的先发出去，保持先后次序。
        """
        result, waiting, now = [], {}, time.monotonic()
        recent = self._adds[name] = {k: at for k, at in self._adds[name].items() if now - at < MERGE_SECONDS}
        for group in groups:
            keys = {(address, p.manager, p.number): p.action
                    for address, (positions, _) in self.store.positions(group[0][2].tx).items()
                    for p in positions if p.owned}
            if len(keys) == 1 and set(keys.values()) == {"add"}:
                waiting.setdefault(next(iter(keys)), []).extend(group)
                continue
            result += [waiting.pop(key) for key in keys if key in waiting] + [group]
        ready = [key for key in waiting if key not in recent]
        result += [waiting[key] for key in ready]
        return sorted(result, key=lambda group: (group[0][2].block, group[0][0])), ready

    def _send_cards(self, notifier, cards):
        """平时一条提醒一条消息；积压较多时合并，免得超出渠道的发送频率。"""
        messages, size = [], 0
        for card in cards:
            length = len(card[0].encode()) + 2
            if not messages or len(cards) <= SEPARATE or size + length > MAX_MESSAGE_BYTES:
                messages.append([])
                size = 0
            messages[-1].append(card)
            size += length
        for message in messages:
            if self.stop.is_set():
                return
            notifier.send("\n\n".join(text for text, _, _ in message))
            for _, group, ids in message:
                key = notifier.name, group
                if ids:
                    self._partial.pop(key, None)
                    self._unmarked[notifier.name] += ids
                else:  # 这笔交易还有卡片没发。记下发到第几张，失败重试时不重复
                    self._partial[key] = self._partial.get(key, 0) + 1
            self._save_sent(notifier.name)

    def _save_sent(self, name):
        """记下已经发送的编号。数据库写不进去时先留在内存里，写成功之前不再发新消息，避免重复。"""
        self.store.mark_sent(name, self._unmarked[name])
        self._unmarked[name] = []

    # ---- 状态和告警

    def broadcast(self, text):
        text = html.escape(text, quote=False)
        for notices in self.notices.values():
            notices.append(text)

    def log_failure(self, name, error):
        """同一个环节持续失败时，每分钟只写一次日志。"""
        now = time.monotonic()
        if now - self._reported.get(("失败", name), float("-inf")) >= REPORT_SECONDS:
            self._reported["失败", name] = now
            log.error("[%s] %s: %s", self.config.chain_name, name, error)

    def health(self, name, error, impact):
        """记录一个环节的状态，持续失败时告警一次，恢复后再通知一次。"""
        if error is None:
            self.failing_since.pop(name, None)
            if name in self.alerted:
                self.alerted.discard(name)
                self.broadcast(f"✅ 监控恢复：{name}（{self.config.chain_name}）")
            return
        self.log_failure(name, error)
        now = time.monotonic()
        down = now - self.failing_since.setdefault(name, now)
        if name not in self.alerted and down >= self.config.alert_after_seconds:
            self.alerted.add(name)
            self.broadcast(f"⚠️ 监控异常：{name}（{self.config.chain_name}）"
                           f"已连续失败 {int(down // 60)} 分钟。{impact}")

    def _step(self, name, impact, action, *args):
        error = None
        try:
            action(*args)
        except FAILURES as e:
            error = f"{type(e).__name__}: {e}"
        self.health(name, error, impact)
        return error is None

    # ---- 三条线

    def wallet_round(self):
        return self._step("钱包扫描", "期间不会有 BNB 变动和买卖提醒，恢复后会自动补扫。", self.scan_wallets)

    def log_round(self, paid=True):
        """免费节点快扫，paid 为真时用付费节点核对，任意一边成功就不会漏。

        付费节点先扫：停机较久时，免费节点会直接推进到最新，付费节点就不知道还有哪些没核对了。
        """
        done = []
        if paid and self.config.paid:
            done.append(self._paid_round())
        if self.config.free_logs:
            impact = (f"付费节点仍会每 {self.config.poll_interval:g} 秒扫描一次。" if self.config.paid else
                      "由别人发起的代币转账暂时不会提醒，恢复后会自动补扫。")
            done.append(self._step("代币日志扫描", impact, self.scan_logs, "free_logs"))
        return any(done) or not done

    def _paid_round(self):
        fallback = ("免费节点仍在扫描。" if self.config.free_logs else
                    "没有配置备用节点，由别人发起的代币转账暂时不会提醒。")
        if not self.nodes.paid_available():
            today = datetime.now(timezone.utc).date()
            if self.limit_day != today:
                self.limit_day = today
                self.broadcast(f"⚠️ {self.config.chain_name} 付费节点今日请求已达上限 "
                               f"{self.config.paid_daily_limit} 次。{fallback}")
            return False
        return self._step("付费节点", f"{fallback}请检查余额和密钥。", self.scan_logs, "paid")

    def tick(self):
        """依次执行一轮，用于 once 和测试。返回是否全部成功。"""
        ok = self.log_round()
        ok &= self.wallet_round()
        self.deliver()
        return ok

    def _timed_logs(self):
        now = time.monotonic()
        due = now >= self._paid_due
        if due:
            self._paid_due = now + self.config.poll_interval
        if now - self._priced_at >= PRICE_SECONDS and now >= self._price_due:
            self._price_due = now + PRICE_SECONDS
            self.refresh_price()
        self.log_round(paid=due)
        if now - self._pruned_at >= 86400:
            self._pruned_at = now
            self.store.prune(int(time.time()) - KEEP_DAYS * 86400)

    def beat(self):
        """记录当前线程还在正常推进，供 run 检查有没有卡死。"""
        self.beats[threading.current_thread().name] = time.monotonic()

    def _loop(self, action, interval):
        try:
            while not self.stop.is_set():
                started = time.monotonic()
                self.beat()
                action()
                self.stop.wait(max(0.05, started + interval - time.monotonic()))
        except BaseException:  # 一条线意外退出时整个程序退出，由 systemd 重启，不能悄悄少一条
            log.exception("程序出现意外错误，即将退出")
            self.crashed = True
            self.stop.set()

    def start(self):
        """启动三条线，返回线程列表。"""
        config = self.config
        logs = config.log_interval if config.free_logs else config.poll_interval
        log.info("[%s] 开始监控 %d 个地址: 钱包每 %g 秒检查一次，代币日志每 %g 秒扫描一次%s",
                 config.chain_name, len(config.watched), config.fast_interval, logs,
                 f"，付费节点每 {config.poll_interval:g} 秒核对一次" if config.paid else "")
        for name, count in self.store.forget(config.watched, self.names).items():
            log.warning("[%s] 有 %d 条通知属于已停用的渠道 %s，不会发送", config.chain_name, count, name)
        lanes = [("钱包", self.wallet_round, config.fast_interval), ("代币日志", self._timed_logs, logs)]
        lanes += [(f"通知 {n.name}", functools.partial(self.deliver, n), 0.3) for n in config.notifiers]
        threads = [threading.Thread(target=self._loop, args=(action, interval), daemon=True,
                                    name=f"{config.chain_name} {name}") for name, action, interval in lanes]
        for thread in threads:
            thread.start()
        return threads

    def stalled(self):
        """返回很久没有动静的线程名。"""
        return [name for name, at in list(self.beats.items()) if time.monotonic() - at > STALL_SECONDS]

    def run(self):
        run([self])


def run(monitors):
    """同时运行多条链，直到收到停止信号。任何一条线意外退出，整个程序退出，由 systemd 重启。"""
    stop = threading.Event()
    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: stop.set())
    threads = [thread for monitor in monitors for thread in monitor.start()]
    while not stop.wait(0.5) and not any(monitor.stop.is_set() for monitor in monitors):
        if stalled := [name for monitor in monitors for name in monitor.stalled()]:
            log.error("以下线路已经卡死，即将退出: %s", "、".join(stalled))
            monitors[0].crashed = True
            break
    for monitor in monitors:
        monitor.stop.set()
    deadline = time.monotonic() + 30
    for thread in threads:
        thread.join(max(0, deadline - time.monotonic()))
    for monitor in monitors:
        try:
            monitor.store.save([], monitor.names, states=monitor.states)
        except sqlite3.Error as e:
            log.error("[%s] 无法保存进度: %s", monitor.config.chain_name, e)
    if any(monitor.crashed for monitor in monitors):
        sys.exit(1)
    log.info("已停止，进度已保存")


# ---------------------------------------------------------------- 自检

def daily_paid_requests(config):
    if not config.paid:
        return 0
    batches = -(-len(config.watched) // TOPIC_BATCH)
    return round(86400 / config.poll_interval) * 2 * batches


def check(monitor):
    """逐项检查一条链，返回发现的问题列表。"""
    config, nodes, chain, problems = monitor.config, monitor.nodes, monitor.chain, []
    some, head, healthy, broken = list(config.watched)[:TOPIC_BATCH], None, 0, []
    print(f"===== {config.chain_name}：监控 {len(config.watched)} 个地址的 {config.native.symbol} 和所有代币")
    for url in config.free:
        try:
            chain_id, latest, final = nodes.send(url, [
                ("eth_chainId", []), ("eth_getBlockByNumber", ["latest", False]),
                ("eth_getBlockByNumber", ["finalized", False])])
            if int(chain_id, 16) != config.chain_id:
                problems.append(f"免费节点 {redact(url)} 的链 ID 是 {int(chain_id, 16)}，不是 {config.chain_id}")
                continue
            latest, final = int(latest["number"], 16), int(final["number"], 16)
            head = max(final, latest - config.confirmations)
            nodes.send(url, [("eth_call", [{"to": MULTICALL, "data": encode_calls(
                [(MULTICALL, GET_BALANCE + word(some[0]))])}, hex(head)])])
            print(f"[免费] {redact(url)} 正常，最新区块 {latest}，处理到第 {head} 块")
            healthy += 1
        except FAILURES as e:
            broken.append(f"免费节点 {redact(url)}: {e}")
    if healthy < min(2, len(config.free)):  # 公共节点时好时坏，还有备用的就不算问题
        problems += broken + [f"只有 {healthy} 个免费节点可用"]
    if head is None:
        return problems
    healthy = 0
    try:
        codes = nodes.batch([("eth_getCode", [a, "latest"]) for a in config.watched])
        for address, code in zip(config.watched, codes):
            if code != "0x":
                print(f"[注意] {address}（{config.watched[address]}）是合约地址或已委托给合约的钱包。"
                      f"{config.native.symbol} 转入后立即被转走时余额不变，这种情况不会提醒")
    except FAILURES as e:
        problems.append(f"查询地址类型: {e}")
    span = config.max_block_range
    topics = [TRANSFER_TOPIC, ["0x" + word(a) for a in some]]
    for kind, url in [("付费", config.paid)] * bool(config.paid) + [
            ("免费日志", u) for u in config.free_logs]:
        try:
            for blocks in (1, 20):  # 只查 1 个区块，免得超出节点的返回条数上限；空区块多的链再放宽
                entries = nodes.send(url, [("eth_getLogs", [{
                    "fromBlock": hex(head - blocks + 1), "toBlock": hex(head),
                    "topics": [TRANSFER_TOPIC]}])])[0]
                if entries:
                    break
            else:  # 有些节点不报错，只返回空列表，会造成漏单
                raise SourceError("没有返回任何代币转账，可能不支持日志查询，会漏单")
            try:
                nodes.send(url, [("eth_getLogs", [{
                    "fromBlock": hex(head - span + 1), "toBlock": hex(head), "topics": topics}])])
                note = f"单次可查 {span} 个区块"
            except RangeTooLarge as e:  # 运行时会自动缩小，不影响使用
                note = f"单次查不了 {span} 个区块，运行时会自动缩小（{e}）"
            except HistoryPruned as e:  # 平时只查最近的区块，停机较久后才用得到更早的
                note = f"只能查较近的区块，停机较久时要靠其他节点补扫（{e}）"
            print(f"[{kind}] {redact(url)} 正常，最近 {blocks} 个区块有 {len(entries)} 笔转账，{note}")
            healthy += 1
        except FAILURES as e:
            (problems if kind == "付费" else broken).append(f"{kind}节点 {redact(url)}: {e}")
    if not healthy:
        problems.append("没有可用的日志节点，由别人发起的代币转账不会提醒")
    for text in broken:
        print(f"[提示] 暂时不可用，会自动换用其他节点。{text}")
    for token in config.tokens:
        try:
            decimals, symbol = chain.book.read(
                [(token.contract, data) for data in (DECIMALS_CALL, SYMBOL_CALL)])
            decimals, symbol = int(decimals or "", 16), decode_symbol(symbol or "0x")
            print(f"[代币] {token.symbol}: 链上名称 {symbol}，精度 {decimals}")
            if decimals != token.decimals:
                problems.append(f"{token.symbol} 的精度应为 {decimals}，"
                                f"配置写的是 {token.decimals}，金额会算错")
        except FAILURES as e:
            problems.append(f"代币 {token.symbol}: {e}")
    try:
        quotes = [t.contract for t in config.tokens if t.quote and t.min_liquidity > 0]
        if not any(chain.book.has_pool(quotes).values()):
            problems.append("计价币之间查不到流动性，请检查 dex 和 min_liquidity 配置")
        else:
            print("[流动性] DEX 查询正常")
    except FAILURES as e:
        problems.append(f"流动性查询: {e}")
    if not config.native.usd:
        monitor.refresh_price()
        print(f"[价格] {config.native.symbol} 约 {dollars(monitor.price)}" if monitor.price else
              f"[提示] 读不到 {config.native.symbol} 的美元价格，消息里不显示美元金额")
    if config.paid:
        daily = daily_paid_requests(config)
        print(f"[费用] 付费节点每天约 {daily} 次请求，约 ${daily * config.paid_price:.3f}/天；"
              f"每日上限 {config.paid_daily_limit} 次，今天已用 {monitor.store.usage()} 次")
        if daily > config.paid_daily_limit:
            problems.append(f"预计用量 {daily} 次/天超过每日上限 {config.paid_daily_limit} 次，"
                            "请调大 poll_interval")
    else:
        print("[费用] 没有配置付费节点，全部使用免费节点")
    return problems


def check_notifiers(notifiers):
    problems = []
    for notifier in notifiers:
        try:
            notifier.send("✅ 地址监控测试消息：通知渠道工作正常。")
            print(f"[通知] {notifier.name} 测试消息已发送")
        except SourceError as e:
            problems.append(f"通知 {notifier.name}: {e}")
    return problems


def main():
    parser = argparse.ArgumentParser(description="EVM 钱包地址监控")
    parser.add_argument("command", choices=["check", "once", "run", "hidden"])
    parser.add_argument("-c", "--config", default="config.toml")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        configs = load_configs(args.config)
        guards = [lock_database(c.database) for c in configs if args.command in ("run", "once")]
        monitors = [Monitor(c) for c in configs]
    except ConfigError as e:
        sys.exit(f"配置错误: {e}")
    if args.command == "hidden":
        for monitor in monitors:
            rows = monitor.store.hidden(time.time() - 7 * 86400)
            print(f"{monitor.config.chain_name} 最近 7 天隐藏了 {len(rows)} 种代币。"
                  "确认是正常代币的，在 config.toml 里加一段 [[extra_tokens]]")
            for contract, symbol, count, tx in rows:
                print(f"{symbol}  {count} 笔  {contract}  {monitor.config.tx_url.replace('{tx}', tx)}")
        return
    if args.command == "check":
        problems = [f"{m.config.chain_name} {text}" for m in monitors for text in check(m)]
        problems += check_notifiers(configs[0].notifiers)
        for problem in problems:
            print(f"❌ {problem}")
        print("自检未通过" if problems else "✅ 自检通过")
        sys.exit(bool(problems))
    try:
        if args.command == "once":
            for monitor in monitors:
                monitor.refresh_price()
            sys.exit(not all([monitor.tick() for monitor in monitors]))
        run(monitors)
    finally:
        for guard in guards:
            guard.close()


if __name__ == "__main__":
    main()
