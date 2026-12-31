# 部署说明

写给负责部署的人或 AI 助手。适用于带 systemd 的 Linux 服务器（Ubuntu 22.04 及以上、Debian 12 及以上）。

## 目标

让 `monitor.py run` 作为系统服务长期运行，开机自启，异常退出后自动重启。

## 必须遵守

- 程序只读取公开的链上数据。**任何步骤都不需要私钥或助记词**，也不要向用户索要。
- `ANKR_RPC_URL`、`TELEGRAM_TOKEN` 等同于密码。只写入服务器上的 `.env`，由用户自己填写；
  不要让用户发到聊天里，不要打印到日志，不要提交到 Git。
- 同一个数据库只能运行一个程序，不要重复启动。
- 程序只向外发请求，**不需要开放任何端口**，也不需要改防火墙的入站规则。
- 不要改动服务器上的其他服务。

## 需要用户提供

| 内容 | 填在哪里 | 是否必须 |
|---|---|---|
| 要跟踪的钱包地址和备注名 | `config.toml` 的 `[[addresses]]` | 必须 |
| 要监控哪些链 | `config.toml` 的 `chains` | 默认全部 |
| Ankr 的完整地址（含密钥），每条链不同 | `.env`，例如 BSC 是 `ANKR_RPC_URL` | 可选，可以之后再接 |
| Telegram 机器人 token 和 chat id | `.env` | 可选，可以之后再接 |

## 步骤

以下命令在本项目目录中执行。

### 1. 检查环境

```bash
python3 --version
```

需要 3.10 及以上。如果是 3.10，再安装 tomli：

```bash
sudo apt-get install -y python3-tomli
```

### 2. 创建专用用户和目录

```bash
id addrmon >/dev/null 2>&1 || sudo useradd --system --no-create-home --shell /usr/sbin/nologin addrmon
sudo install -d -o addrmon -g addrmon -m 750 /opt/address-monitor
```

### 3. 复制程序

```bash
sudo install -o root -g addrmon -m 640 monitor.py /opt/address-monitor/
sudo install -d -o root -g addrmon -m 750 /opt/address-monitor/chains
sudo install -o root -g addrmon -m 640 chains/*.toml /opt/address-monitor/chains/
```

### 4. 准备配置（已存在则不覆盖）

```bash
sudo test -e /opt/address-monitor/config.toml || sudo install -o root -g addrmon -m 640 config.example.toml /opt/address-monitor/config.toml
sudo test -e /opt/address-monitor/.env || sudo install -o root -g addrmon -m 640 .env.example /opt/address-monitor/.env
```

编辑 `/opt/address-monitor/config.toml`：

- 把示例地址换成用户提供的地址，每个地址一段 `[[addresses]]`。
- `chains` 里只保留用户要监控的链。某个地址只看部分链时，在它下面加 `chains = ["base"]` 这样的一行。
- 接入 Ankr：在 `[paid]` 里去掉对应链那一行开头的 `# `。
- 接入 Telegram：把 `type = "telegram"` 那一段的 `enabled` 改为 `true`。

启用了哪一项，就请用户在服务器上编辑 `/opt/address-monitor/.env` 填好对应的值。没启用的留空即可。

### 5. 自检

```bash
sudo -u addrmon bash -c 'cd /opt/address-monitor && python3 monitor.py check'
```

程序会自动读取同目录的 `.env`。最后一行必须是 `✅ 自检通过`，否则按 `❌` 的提示处理后重试，**不要跳过**。启用了 Telegram 时，用户应该收到一条测试消息。

### 6. 安装并启动服务

```bash
sudo install -m 644 address-monitor.service /etc/systemd/system/
```

```bash
sudo systemctl daemon-reload
```

```bash
sudo systemctl enable --now address-monitor
```

### 7. 确认运行正常

等待一分钟后查看：

```bash
systemctl is-active address-monitor
```

```bash
sudo journalctl -u address-monitor -n 30 --no-pager
```

应该看到每条链的 `开始监控`，以及每条链的 `代币日志: 已扫描到区块 …` 和 `钱包: 已检查 … 个地址`。没有新交易时每分钟各出现一次，属于正常。
偶尔的 `ERROR` 会自动重试；同一个错误持续出现才需要处理。

## 日常维护

- **修改配置后**：重新执行第 5 步，然后运行 `sudo systemctl restart address-monitor`。
- **更新程序**：见下一节。
- **备份**：每条链一个数据库，例如 `/opt/address-monitor/bsc.db`，保存着扫描进度和交易记录。先停止服务再复制。
  删除它会从当前区块重新开始。
- **查看被隐藏的代币**：把第 5 步命令里的 `check` 换成 `hidden`。
- **停止**：`sudo systemctl disable --now address-monitor`。

## 更新程序

在项目目录中执行。`config.toml`、`.env` 和各个 `.db` 都会保留，数据库会自动升级。停机几十秒不会漏单，启动后会补扫。

```bash
git pull
```

```bash
sudo systemctl stop address-monitor
```

```bash
sudo cp /opt/address-monitor/monitor.py /opt/address-monitor/monitor.py.bak
sudo bash -c 'cd /opt/address-monitor && for f in *.db; do cp "$f" "$f.bak"; done'
sudo install -o root -g addrmon -m 640 monitor.py /opt/address-monitor/
sudo install -d -o root -g addrmon -m 750 /opt/address-monitor/chains
sudo install -o root -g addrmon -m 640 chains/*.toml /opt/address-monitor/chains/
```

然后重新执行第 5 步自检，通过后启动，再按第 7 步确认：

```bash
sudo systemctl start address-monitor
```

### 需要退回旧版本时

自检一直不通过、又不能马上解决时，用备份退回。直接复制覆盖，会保留原文件的权限：

```bash
sudo systemctl stop address-monitor
sudo cp /opt/address-monitor/monitor.py.bak /opt/address-monitor/monitor.py
sudo bash -c 'cd /opt/address-monitor && rm -f *.db-wal *.db-shm && for f in *.db; do [ ! -e "$f.bak" ] || cp "$f.bak" "$f"; done'
sudo systemctl start address-monitor
```

换过配置格式的，启动前把 `config.toml.old` 也复制回 `config.toml`。新版本已经运行过一段时间的，这段时间的提醒可能会重复。
**不要**按报错提示换新的数据库文件名，那样会丢掉扫描进度。

### 从只支持 BSC 的早期版本更新

旧的 `config.toml`（里面有 `[chain]` 和 `[nodes]` 这两段）不改也能运行，但只监控 BSC。启用过 `paid` 的，先把
`poll_interval` 改为 60：它现在只决定付费节点多久核对一次，不影响提醒快慢；不改可能会因为预计费用过高而无法通过自检。

要监控多条链，在上面安装完新程序之后、**启动服务之前**，把配置换成新格式：

1. 确认服务已停止：`sudo systemctl stop address-monitor`。全部改完之前不要启动。
2. 备份旧配置：`sudo cp /opt/address-monitor/config.toml /opt/address-monitor/config.toml.old`。
3. 用新的示例覆盖（会保留文件权限）：`sudo cp config.example.toml /opt/address-monitor/config.toml`。
4. 按 `config.toml.old` 的内容修改 `config.toml`：
   - 搬过来：所有 `[[addresses]]`、`[[notifiers]]`（包括 `enabled = true`）、`utc_offset_hours`、`alert_after_seconds`。
     删掉示例地址。
   - 启用过 `paid` 的，在 `[paid]` 里去掉 `bsc = "${ANKR_RPC_URL}"` 前面的 `#`。`poll_interval` 保持 60。
   - 自己增加过的 `[[tokens]]`，改写成 `[[extra_tokens]]`，并加上 `chain = "bsc"`。
   - 不要搬 `[chain]`、`[nodes]`、`[native]`、`[dex]` 和其余 `[[tokens]]`。改过的 `min_amount` 不会保留。
5. 旧的 `database` 如果不是 `bsc.db`，把数据库文件改名为 `bsc.db`，这样 BSC 的进度和记录会接着用。
6. `.env` 不用改。以后要给其他链接付费节点时，再加 `ANKR_ETHEREUM_URL`、`ANKR_BASE_URL` 这样的行。
7. 重新执行第 5 步自检，通过后运行 `sudo systemctl start address-monitor`，再按第 7 步确认。

## 常见问题

| 现象 | 处理 |
|---|---|
| `环境变量 … 的值里有空格或引号` | `.env` 里的注释要单独写一行，不能跟在值后面 |
| `配置引用了环境变量 …，但它没有设置` | `.env` 里对应的值是空的，或配置里启用了还没准备好的项目 |
| `已经有一个程序在使用 …，不能重复启动` | 服务已经在运行。不要手动执行 `run` 或 `once` |
| `[提示] 暂时不可用，会自动换用其他节点` | 不用处理。公共节点随时可能限流或下线，可用的足够多时不影响自检 |
| 付费节点自检失败 | 检查地址是否完整、是不是这条链的地址。如果 Ankr 不支持不限代币的查询，先把 `[paid]` 里那行注释掉，用免费节点运行 |
| Telegram 发送失败 | 确认服务器能访问 `api.telegram.org`（中国大陆的服务器通常不行），并且用户给机器人发过消息 |
| `最新区块是 … 秒前的` | 检查服务器时间是否准确：`timedatectl` |
| `是旧版本程序的数据库` | 在 `config.toml` 里把 `database` 改成新的文件名 |
