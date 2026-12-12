# futu-opend-nt

> This independent project is not affiliated with, endorsed by, or supported by Nautech Systems Pty Ltd or the NautilusTrader project.
>
> 本项目独立维护，与 Nautech Systems Pty Ltd 及 NautilusTrader 项目均无隶属或关联关系，也未获得双方的背书或支持。

**更名提示** 自 0.6.0 起，原 `nautilus-futu` 更名为 `futu-opend-nt`。已有用户请参阅[迁移说明](#迁移说明)。

Futu OpenD adapter for [NautilusTrader](https://github.com/nautechsystems/nautilus_trader) — 通过富途 OpenD 网关接入港股、美股、沪深港通等市场的量化交易适配器。

## 特性

- **独立安装包** — 不依赖 NautilusTrader 主仓库，自主控制版本发布
- **Rust 协议层** — 用 Rust 实现 Futu OpenD TCP 二进制协议（含 RSA/AES 加密），高性能低延迟
- **无 protobuf 冲突** — 不依赖 `futu-api` Python 包，Rust 侧用 prost 处理 protobuf
- **完整交易生命周期** — 下单 / 改单 / 撤单 / 条件单，订单与成交推送映射为 Nautilus 事件，支持对账
- **美股期权组合（仅模拟）** — 用一张 `OptionSpread` 订单提交 2 到 4 条腿
- **行情** — 真实买卖一档报价（来自盘口）、逐笔成交、L2 盘口、K 线推送（完成 K 线 / 可选修订）、分页历史 K 线
- **连接管理** — 行情与交易共用一条 TCP 连接，断线检测、自动重连并恢复订阅，请求超时保护

## 支持市场

| 市场 | 行情 | 交易 | 备注 |
|------|------|------|------|
| 港股 (HKEX) | ✅ | ✅ | 正股 / ETF / 窝轮 / 牛熊 / 期权 |
| 美股 (NYSE / NASDAQ) | ✅ | ✅ | 支持盘前盘后成交 |
| 沪深 (SSE / SZSE) | ✅ | ✅ | 交易需开通沪深港通（TrdMarket_HKCC），结算币种 CNH |
| 新加坡 (SGX) | ✅ | — | 期货行情 |

## 前置条件

- Python >= 3.12
- [Futu OpenD](https://openapi.futunn.com/futu-api-doc/opend/opend-cmd.html) 网关运行中（默认 `127.0.0.1:11111`）
- Rust 工具链（从源码安装时需要）

## 安装

从 PyPI 安装（若对应平台的安装包尚未发布，请使用下方的源码安装方式）：

```bash
python -m pip install futu-opend-nt
```

从源码安装：

```bash
git clone https://github.com/loadstarCN/futu-opend-nt.git
cd futu-opend-nt
pip install .
```

### 迁移说明

1. 将依赖文件中的 `nautilus-futu` 改为 `futu-opend-nt`，从 PyPI 首发版本 `0.6.1` 开始更新版本约束和锁文件。
2. 将代码和配置中的 `nautilus_futu` 替换为 `futu_opend_nt`，例如 `from futu_opend_nt.config import FutuDataClientConfig`。保留 `nautilus_trader` 的导入路径。
3. 在新环境中安装并验证策略。若复用原环境，确认迁移成功且没有其他项目依赖旧包后，再运行 `python -m pip uninstall nautilus-futu`。

已有 Git 克隆可运行 `git remote set-url origin https://github.com/loadstarCN/futu-opend-nt.git` 更新远端地址。

## 快速上手

### 集成 NautilusTrader

```python
from nautilus_trader.config import InstrumentProviderConfig, TradingNodeConfig
from nautilus_trader.live.node import TradingNode
from futu_opend_nt.config import FutuDataClientConfig, FutuExecClientConfig
from futu_opend_nt.factories import FutuLiveDataClientFactory, FutuLiveExecClientFactory

config = TradingNodeConfig(
    data_clients={
        "FUTU": FutuDataClientConfig(
            host="127.0.0.1",
            port=11111,
            instrument_provider=InstrumentProviderConfig(load_ids=frozenset({"00700.HKEX", "AAPL.NYSE"})),
        ),
    },
    exec_clients={
        "FUTU": FutuExecClientConfig(
            host="127.0.0.1",
            port=11111,          # 与 data client 相同 → 共用一条 TCP 连接
            trd_env=0,           # 0=模拟, 1=真实
            trd_market=1,        # 默认交易市场：1=港股, 2=美股, 4=沪深港通
            account_type="CASH", # 或 "MARGIN"
            unlock_pwd_md5="",   # 真实交易需要填写
        ),
    },
)

node = TradingNode(config=config)
node.add_data_client_factory("FUTU", FutuLiveDataClientFactory)
node.add_exec_client_factory("FUTU", FutuLiveExecClientFactory)
node.build()
node.run()
```

品种 ID 使用交易所作为 venue（`00700.HKEX`、`AAPL.NASDAQ`、`600519.SSE`），
适配器默认把这些 venue 路由到 FUTU 客户端，并把 FUTU 账户注册为所有 venue 的账户，
无需额外配置 `routing`。

OpenD 使用同一个美股市场代码。显式加载和订阅 `AAPL.NASDAQ` 会保留该 ID，兼容旧策略的 `AAPL.NYSE` 仍然可用。没有指定交易所时默认使用 `NYSE`。同一账户中建议对同一标的始终使用同一个 ID，避免持仓对账时产生歧义。

### 策略中可用的操作

```python
self.subscribe_quote_ticks(instrument_id)        # 买卖一档（来自盘口推送）
self.subscribe_trade_ticks(instrument_id)        # 逐笔成交
self.subscribe_order_book_deltas(instrument_id)  # L2 盘口（最多 10 档）
self.subscribe_bars(BarType.from_str("00700.HKEX-1-MINUTE-LAST-EXTERNAL"))
self.request_bars(bar_type, start=..., end=...)  # 历史 K 线（自动分页）

self.submit_order(self.order_factory.limit(...))            # 限价
self.submit_order(self.order_factory.market(...))           # 市价
self.submit_order(self.order_factory.stop_limit(...))       # 止损限价
self.submit_order(self.order_factory.trailing_stop_market(...))  # 跟踪止损
self.modify_order(order, price=...)
self.cancel_all_orders(instrument_id)
```

支持的订单类型：`LIMIT`、`MARKET`、`STOP_MARKET`、`STOP_LIMIT`、`MARKET_IF_TOUCHED`、
`LIMIT_IF_TOUCHED`、`TRAILING_STOP_MARKET`、`TRAILING_STOP_LIMIT`；有效期 `DAY` / `GTC`。
美股盘前盘后成交通过 `FutuExecClientConfig.fill_outside_rth` 或订单 tag `FUTU_RTH:1` 开启。

### 美股期权组合（仅模拟）

从 0.7.0 起支持美股期权组合。协议按富途 SDK 10.9.6908 的
[组合下单接口](https://openapi.futunn.com/futu-api-doc/en/trade/place-combo-order.html)
实现。请选择支持期权的美国市场模拟账户。若有多个账户，请在配置中指定 `acc_id` 并匹配 `account_type`。

以下配置只构建品种 ID 和客户端配置，不连接网关。示例合约代码需换成 OpenD 当前期权链中的有效代码。

```python
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.model.identifiers import InstrumentId, new_generic_spread_id
from futu_opend_nt.config import FutuDataClientConfig, FutuExecClientConfig

legs = [
    (InstrumentId.from_str("AAPL270115C195000.NASDAQ"), 1),
    (InstrumentId.from_str("AAPL270115C200000.NASDAQ"), -2),
    (InstrumentId.from_str("AAPL270115C205000.NASDAQ"), 1),
]
spread_id = new_generic_spread_id(legs)
data_config = FutuDataClientConfig(
    instrument_provider=InstrumentProviderConfig(load_ids=frozenset({str(spread_id)})),
)
exec_config = FutuExecClientConfig(trd_env=0, trd_market=2)
```

把两个配置放入上面的 `TradingNodeConfig`。启动后可用 `self.cache.instrument(spread_id)` 取得
[`OptionSpread`](https://nautilustrader.io/docs/latest/concepts/instruments/option_spread/)。
适配器会先加载各腿合约，要求同一交易所、标的、美元计价及相同合约乘数。报价、盘口、逐笔和 K 线请分别订阅各腿。

- 只支持一张 `LIMIT`、`TimeInForce.DAY` 的组合单。数量是正整数份数，腿比例是非零整数。例如买入 3 份上述组合对应各腿数量 `+3、-6、+3`。禁止重复合约、盘前盘后、只减仓、只挂单及按金额下单。失败或超时均不会拆腿或重发。
- 限价按每份组合的净价填写。适配器约定买入沿用定义的腿方向和净价，卖出反转全部腿并对净价取负。回报按原组合方向还原，允许零和负净价。该约定已通过本地协议测试，仍需在实际 OpenD 模拟账户核对。
- 组合单使用 `orderIDEx` 关联下单、查询、推送和改撤单。成交只按组合累计数量和均价计算，重复更新不重复记账。不会据此生成各腿成交价、手续费或独立持仓，持仓以网关对账结果为准。

### 直接使用 Rust 客户端

```python
from futu_opend_nt._rust import PyFutuClient

client = PyFutuClient()
client.connect("127.0.0.1", 11111, "nautilus", 100)

quotes = client.get_security_snapshot([(1, "00700")])   # 含 bid/ask
bars = client.get_history_kl(1, "00700", rehab_type=1, kl_type=2,
                             begin_time="2025-01-01", end_time="2025-12-31")  # 自动分页

channel = client.start_push([3013])                       # 盘口推送
client.subscribe([(1, "00700")], [2], True)
msg = client.poll_push(channel, 1000)                     # 断线时抛 ConnectionError
client.disconnect()
```

## 配置说明

| 配置项 | 说明 |
|--------|------|
| `rsa_key_path` | 与 OpenD 共用的 RSA 私钥（PEM），设置后握手 RSA 加密、后续 AES 加密 |
| `request_timeout` | 单个请求等待 OpenD 应答的秒数，默认 15 |
| `reconnect` / `reconnect_interval` | 断线自动重连及间隔 |
| `handle_revised_bars` | 为 True 时把未完成 K 线的每次更新以 `is_revision=True` 推送 |
| `order_book_depth` | 盘口档位上限（港股/美股 10，A 股 5） |
| `allow_synthetic_quotes` | 默认 `False`。仅在明确接受估算报价时设为 `True`，允许用最新价、价差和当日累计成交量构造报价。估算量不代表一档可成交数量。 |
| `acc_id` | 默认为 0，仅自动选择唯一匹配交易环境及市场的活跃账户。有多个匹配账户时必须显式指定。 |
| `account_type` | `CASH` 或 `MARGIN`，需与富途账户类型一致 |
| `set_specific_venue` | 把 FUTU 账户注册为所有 venue 的账户（同节点跑其它适配器时关闭） |
| `account_refresh_interval` | 定时刷新资金秒数（0 关闭；订单/成交推送后总会刷新） |

品种加载：`InstrumentProviderConfig(load_all=True, filters={...})` 支持
`{"venues": ["HKEX"]}`、`{"markets": [1, 11]}`、`{"plates": [(1, "HK.BK1001")]}`、
`{"option_chains": [{"instrument_id": "00700.HKEX", "begin": "2026-10-01", "end": "2026-12-31"}]}`。

## 订单与账户恢复

- **模拟交易** 根据订单推送的累计成交数量和均价推算增量成交。同一数量的重复推送不会再次计入。两次更新之间的多笔成交会合并，无法还原每笔原始成交。富途的[成交推送](https://openapi.futunn.com/futu-api-doc/trade/update-order-fill.html)和[当日成交查询](https://openapi.futunn.com/futu-api-doc/trade/get-order-fill-list.html)仅支持实盘。
- **实盘交易** 使用逐笔成交推送。成交先于订单 ID 映射时，客户端最多暂存 1,024 条，等待 60 秒。超出窗口时需通过对账确认。
- **下单结果未知** 时，客户端按订单备注查询，未确认时依次等待 1、3、6 秒重查。不会自动重发。仍未确认时请先核对 OpenD 委托和成交，再决定是否重新下单。自定义客户端订单 ID 必须唯一、无空白字符，UTF-8 长度不超过 64 字节。
- **资金与重连** 首次资金查询失败会中止连接；后续刷新失败保留上次余额。重连时重新校验账户、恢复交易推送、刷新余额并提交订单、成交和持仓对账报告，期间暂停新委托。行情按订阅项重试。

## 注意事项

- 港股普通股票可用 `futu_opend_nt.parsing.instruments.hk_tick_size(price)` 查询最小价位。默认采用 2026 年 8 月 3 日起的普通股票价位表。标准 ETF 传 `table="etp"`，结构性产品传 `table="structured"`。具体适用范围见[港交所交易所规则第二附表](https://www.hkex.com.hk/-/media/HKEX-Market/Services/Rules-and-Forms-and-Fees/Rules/SEHK/Whole_SEHK_e.pdf)。特殊价位表和历史回测需另行核对。
- Futu 的人民币币种为 `CNH`，沪深品种与资金均使用 `CNH`。
- 历史 K 线受富途 30 天额度限制，`request_bars` 无 `limit` 时按时间范围全部拉取。
- 成交手续费不在成交推送中，`OrderFilled.commission` 为 0，可用 `PyFutuClient.get_order_fee` 查询。

## 项目结构

```
futu-opend-nt/
├── crates/futu/           # Rust 核心
│   ├── proto/             # Futu OpenD .proto 文件
│   └── src/
│       ├── protocol/      # TCP 协议：包头、编解码、RSA/AES
│       ├── client/        # 连接、握手、心跳、消息分发、超时
│       ├── quote/         # 行情：订阅、快照、历史K线（分页）
│       ├── trade/         # 交易：账户、下单、查询
│       ├── generated/     # Protobuf 生成的 Rust 类型
│       └── python/        # PyO3 绑定（含 poll_push_async）
├── futu_opend_nt/         # Python NautilusTrader 适配器
│   ├── connection.py      # 共享连接管理（引用计数、重连代数）
│   ├── data.py            # FutuLiveDataClient
│   ├── execution.py       # FutuLiveExecutionClient
│   ├── providers.py       # FutuInstrumentProvider
│   ├── parsing/           # 数据类型转换
│   └── _rust.pyi          # Rust 扩展类型存根
├── tests/python/          # 单元测试 + 假 OpenD 端到端测试
└── examples/
```

## 开发

```bash
# 创建并激活虚拟环境
python -m venv .venv
# Linux / macOS
source .venv/bin/activate
# Windows
.venv\Scripts\activate

# 安装开发依赖
pip install -r requirements-dev.txt

# 开发模式构建（自动编译 Rust 并安装 Python 包）
maturin develop

# Rust 测试 / lint
cargo test
cargo clippy --all-targets -- -D warnings

# Python 测试 / lint
pytest tests/python -v
ruff check futu_opend_nt tests

# 从 proto 重新生成 Rust 类型（需要 protoc）
cargo build --features regenerate-protos
```
