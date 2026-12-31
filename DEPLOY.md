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
| Ankr 的 BSC 完整地址（含密钥） | `.env` 的 `ANKR_RPC_URL` | 可选，可以之后再接 |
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
```

### 4. 准备配置（已存在则不覆盖）

```bash
sudo test -e /opt/address-monitor/config.toml || sudo install -o root -g addrmon -m 640 config.example.toml /opt/address-monitor/config.toml
sudo test -e /opt/address-monitor/.env || sudo install -o root -g addrmon -m 640 .env.example /opt/address-monitor/.env
```

编辑 `/opt/address-monitor/config.toml`：

- 把示例地址换成用户提供的地址，每个地址一段 `[[addresses]]`。
- 接入 Ankr：去掉 `# paid = "${ANKR_RPC_URL}"` 开头的 `# `。
- 接入 Telegram：把 `type = "telegram"` 那一段的 `enabled` 改为 `true`。

启用了哪一项，就请用户在服务器上编辑 `/opt/address-monitor/.env` 填好对应的值。没启用的留空即可。

### 5. 自检

```bash
sudo -u addrmon bash -c 'set -a; . /opt/address-monitor/.env; set +a; cd /opt/address-monitor && python3 monitor.py check'
```

最后一行必须是 `✅ 自检通过`，否则按 `❌` 的提示处理后重试，**不要跳过**。启用了 Telegram 时，用户应该收到一条测试消息。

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

应该看到 `代币日志: 已扫描 …` 和 `钱包: 已检查 … 个地址` 反复出现，并且没有持续的 `ERROR`。偶尔一次失败会自动重试，属于正常。

## 日常维护

- **修改配置后**：重新执行第 5 步，然后运行 `sudo systemctl restart address-monitor`。
- **更新程序**：重新执行第 3、5 步，再重启服务。`config.toml`、`.env` 和 `bsc.db` 都会保留。
- **备份**：`/opt/address-monitor/bsc.db` 保存着扫描进度和交易记录。删除它会从当前区块重新开始。
- **查看被隐藏的代币**：把第 5 步命令里的 `check` 换成 `hidden`。
- **停止**：`sudo systemctl disable --now address-monitor`。

## 常见问题

| 现象 | 处理 |
|---|---|
| `配置引用了环境变量 …，但它没有设置` | `.env` 里对应的值是空的，或配置里启用了还没准备好的项目 |
| 付费节点自检失败 | 检查 `ANKR_RPC_URL` 是否完整。如果 Ankr 不支持不限代币的查询，先把 `paid` 那行注释掉，用免费节点运行 |
| Telegram 发送失败 | 确认服务器能访问 `api.telegram.org`（中国大陆的服务器通常不行），并且用户给机器人发过消息 |
| `最新区块是 … 秒前的` | 检查服务器时间是否准确：`timedatectl` |
| `是旧版本程序的数据库` | 在 `config.toml` 里把 `database` 改成新的文件名 |
