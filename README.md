# futu-opend-nt

> This independent project is not affiliated with, endorsed by, or supported by Nautech Systems Pty Ltd or the NautilusTrader project.
>
> 本项目独立维护，与 Nautech Systems Pty Ltd 及 NautilusTrader 项目均无隶属或关联关系，也未获得双方的背书或支持。

> **项目已更名 · Project renamed**
>
> 原 `nautilus-futu` 仓库和 PyPI 包现统一使用 [`futu-opend-nt`](https://pypi.org/project/futu-opend-nt/)。旧包已从 PyPI 移除，已安装的副本不会自动迁移。请更新依赖、锁文件和导入路径，详见[迁移说明](#迁移说明)。
>
> The same project continues as **futu-opend-nt**. The old PyPI package has been removed. Install with `python -m pip install -U futu-opend-nt`, replace `nautilus_futu` imports with `futu_opend_nt`, and refresh your lockfile. Keep `nautilus_trader` imports unchanged.

Futu OpenD adapter for [NautilusTrader](https://github.com/nautechsystems/nautilus_trader) — 通过富途 OpenD 网关接入港股、美股、沪深港通等市场的量化交易适配器。

> **1.0.0rc1 是预发布版本。** 已通过真实 OpenD 核实港股模拟委托的提交、改价、带挂单重连及撤单。盘中连续行情和中断恢复仍待验证。详见[验收清单](https://github.com/loadstarCN/futu-opend-nt/blob/v1.0.0rc1/docs/1.0-readiness.md)。

## 特性

- **独立安装包** — 不依赖 NautilusTrader 主仓库，自主控制版本发布
- **Rust 协议层** — 用 Rust 实现 Futu OpenD TCP 二进制协议（含 RSA/AES 加密），高性能低延迟
- **无 protobuf 冲突** — 不依赖 `futu-api` Python 包，Rust 侧用 prost 处理 protobuf
- **完整交易生命周期** — 下单 / 改单 / 撤单 / 条件单，订单与成交推送映射为 Nautilus 事件，支持对账
- **美股期权组合（实验性，仅模拟）** — 用一张 `OptionSpread` 订单提交 2 到 4 条腿
- **行情** — 真实买卖一档报价（来自盘口）、逐笔成交、L2 盘口、K 线推送（完成 K 线 / 可选修订）、分页历史 K 线
- **连接管理** — 行情与交易共用一条 TCP 连接，断线检测、自动重连并恢复订阅，请求超时保护

## 支持市场

下表列出适配器已实现的接口和路由。实际可用范围取决于 OpenD 版本、行情权限、账户和交易环境。实盘独有的逐笔成交和费用字段仍待用脱敏样本核实。

| 市场 | 行情 | 交易 | 备注 |
|------|------|------|------|
| 港股 (HKEX) | ✅ | ✅ | 正股 / ETF / 窝轮 / 牛熊 / 期权 |
| 美股 (NYSE / NASDAQ) | ✅ | ✅ | 适配器仅为有权限的实盘开放盘前盘后委托 |
| 沪深 (SSE / SZSE) | ✅ | ✅ | 交易需开通沪深港通（TrdMarket_HKCC），结算币种 CNH |
| 新加坡 (SGX) | ✅ | — | 期货行情 |
| CME 比特币期货 | 实验性 | — | 只接受 BTC、MBT 的具体月份合约，需单独配置行情路由 |

## 前置条件

- 标准 CPython 3.12、3.13 或 3.14。[1.0.0rc1 安装包](https://pypi.org/project/futu-opend-nt/1.0.0rc1/#files) 覆盖以上三个版本。Intel Mac 仅验证了原生传输层。
- NautilusTrader 1.x（最低 1.222.0）。Python 3.14 可搭配 [1.231.0](https://pypi.org/project/nautilus-trader/1.231.0/)。原生期权事件取决于 NautilusTrader 的接口版本。
- [Futu OpenD](https://openapi.futunn.com/futu-api-doc/opend/opend-cmd.html) 网关运行中（默认 `127.0.0.1:11111`）
- Rust 工具链（从源码安装时需要）

## 安装

在独立虚拟环境中从 PyPI 安装本页介绍的候选版，并核对版本号。

```bash
python -m pip install "futu-opend-nt==1.0.0rc1"
python -I -c "from futu_opend_nt import __version__; print(__version__)"
```

如需稳定版，可在新环境中省略版本号。稳定版 [0.7.0](https://pypi.org/project/futu-opend-nt/0.7.0/#files) 提供 CPython 3.12 和 3.13 的安装包。

```bash
python -m pip install futu-opend-nt
```

如需从源码构建同一版本，请检出发布标签。

```bash
git clone --single-branch --branch v1.0.0rc1 https://github.com/loadstarCN/futu-opend-nt.git
cd futu-opend-nt
python -m pip install .
python -I -c "from futu_opend_nt import __version__; print(__version__)"
```

### 迁移说明

为便于区分独立适配器和 NautilusTrader 官方项目，我们从 `0.6.0` 起更名。新名称在 PyPI 上的首个版本为 `0.6.1`。代码、提交历史和 Issue 仍在[同一仓库](https://github.com/loadstarCN/futu-opend-nt)维护。[GitHub 会保留原有 Star 并重定向旧链接](https://docs.github.com/en/repositories/creating-and-managing-repositories/renaming-a-repository)，只收藏过仓库的用户无需操作。

| 使用位置 | 旧名称 | 新名称 |
|---|---|---|
| GitHub | `loadstarCN/nautilus-futu` | `loadstarCN/futu-opend-nt` |
| PyPI、依赖文件 | `nautilus-futu` | `futu-opend-nt` |
| Python 导入、配置中的模块路径 | `nautilus_futu` | `futu_opend_nt` |

**已安装旧包的用户** 请先修改 `requirements.txt` 或 `pyproject.toml`，重新生成锁文件，并更新 CI 和容器构建中的安装命令。保留 `nautilus_trader` 导入和 `FUTU` 客户端标识。可在新虚拟环境中验证安装，无需启动 OpenD。

```bash
python -m pip install -U futu-opend-nt
python -c "import futu_opend_nt; from futu_opend_nt.config import FutuDataClientConfig; print(futu_opend_nt.__version__)"
```

如果复用原环境，验证迁移成功并确认其他项目不再依赖旧包后，可运行 `python -m pip uninstall nautilus-futu`。后续更新请始终使用新包名。

**已有 Git 克隆的用户** 无需重新克隆。先用 `git remote -v` 确认指向本仓库的远端名。若为 `origin`，按现有协议选择一条命令。若 `origin` 指向自己的 fork，请只更新指向本仓库的远端（通常是 `upstream`）。

```bash
# HTTPS
git remote set-url origin https://github.com/loadstarCN/futu-opend-nt.git
# SSH
git remote set-url origin git@github.com:loadstarCN/futu-opend-nt.git
```

如需接收[新版本通知](https://docs.github.com/en/subscriptions-and-notifications/get-started/configuring-notifications)，可在 [GitHub 仓库](https://github.com/loadstarCN/futu-opend-nt)选择 **Watch → Custom → Releases**。迁移遇到问题时，欢迎到 [Issues](https://github.com/loadstarCN/futu-opend-nt/issues) 反馈，请先隐去账号和密钥等敏感信息。

### 从 0.7.0 升级到 1.0.0rc1

- 保留 Python 3.12 和 3.13，新增标准 CPython 3.14。可在源码仓库中运行 `python examples/full_example.py --all` 检查应用导入和节点构建，全程离线。
- `FutuDataClientConfig` 保留 0.7.0 的位置参数顺序。新增选项建议按名称传入，例如 `us_session="ALL"`、`publish_bar_updates=True`。省略时沿用网关默认行情时段，不发送未完成 K 线的本地通知。
- 配置项在创建时校验。请明确指定模拟或实盘环境、账户类型、所需交易市场和连接参数。模拟客户端不会调用交易解锁接口。重连状态见[观察会话恢复](#观察会话恢复)。
- **模拟证券委托请显式设置 `time_in_force=TimeInForce.DAY`**。NautilusTrader 默认的 `GTC` 在模拟账户会被本地拒绝。实盘限价委托仍可使用 `GTC`。
- `load_plate_async`、`load_option_chain_async` 和批量静态资料查询遇到网关错误会抛出异常。请分别处理查询失败和成功返回空列表。一次 `load_all_async` 配置的市场、板块和期权链查询全部成功后才写入合约缓存。
- 行情连接发生变化或数据客户端重启后，未完成的旧查询会被丢弃。收到 `futu_error=query_failed` 可在连接恢复后重新查询。未支持的市场和组合合约的直接行情请求返回 `futu_error=unsupported`。
- 升级前检查 [K 线周期和成交量上限](#k-线周期)。旧版 OpenD 可能缺少某些周期。大成交量的长周期 K 线也可能超出当前 NautilusTrader 构建的数量范围。
- [无法传递给网关的委托约束](#策略中可用的操作)会在本地明确拒绝。订单超时意味着结果待核实，请通过[订单与账户恢复](#订单与账户恢复)了解回查和成交更正的处理方式。

## 快速上手

### 先在本地验证

安装当前构建后，在仓库目录运行下面的示例。第一条命令完全离线，演示合约配置、订单参数转换、行情及模拟执行客户端注册，再释放 `TradingNode`。第二条命令只连接 OpenD 查询一份快照，不订阅、不查询历史或交易账户。

```bash
python examples/full_example.py --all
python examples/live_market_data.py --instrument 00700.HKEX
```

行情示例的 `--subscribe-seconds 65` 会占用一个基础行情订阅，正常退出前会申请退订。`--history 2026-12-07 2026-12-11` 会查询前复权日线，可能占用历史额度。中途退出时未满足最短订阅时间，网关可能延后释放额度。要查看完整的模拟下单、修改、部分成交及撤单流程，可运行 `python -m pytest tests/python/test_simulated_gateway.py -q`。测试只使用临时端口和构造的账户数据。

### 集成 NautilusTrader

下面的代码会启动节点并读取模拟账户，需先登录本机 OpenD。仅接行情时，省略 `exec_clients` 和 `add_exec_client_factory`。

```python
import asyncio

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
            unlock_pwd_md5="",   # 留空不调用解锁接口，模拟环境始终跳过解锁
        ),
    },
)

node = TradingNode(config=config, loop=asyncio.new_event_loop())
try:
    node.add_data_client_factory("FUTU", FutuLiveDataClientFactory)
    node.add_exec_client_factory("FUTU", FutuLiveExecClientFactory)
    node.build()
    node.run()
finally:
    node.dispose()
```

品种 ID 使用交易所作为 venue（`00700.HKEX`、`AAPL.NASDAQ`、`600519.SSE`），
适配器默认把这些 venue 路由到 FUTU 客户端，并把 FUTU 账户注册为所有 venue 的账户，
无需额外配置 `routing`。

OpenD 使用同一个美股市场代码。显式加载和订阅 `AAPL.NASDAQ` 会保留该 ID，兼容旧策略的 `AAPL.NYSE` 仍然可用。没有指定交易所时默认使用 `NYSE`。同一账户中建议对同一标的始终使用同一个 ID，避免持仓对账时产生歧义。

### CME 比特币期货行情（实验性）

按月份指定合约，例如 `BTC2612.CME`、`MBT2612.CME`。请换成仍在交易的合约。股票代码 `BTC` 和主连代码不能代替月份合约。下方配置仅为行情客户端增加 CME 路由，交易客户端仍使用原有的证券路由。

```python
from nautilus_trader.config import InstrumentProviderConfig, RoutingConfig
from futu_opend_nt.config import FutuDataClientConfig
from futu_opend_nt.constants import FUTU_QUOTE_VENUES

data_config = FutuDataClientConfig(
    routing=RoutingConfig(venues=FUTU_QUOTE_VENUES),
    instrument_provider=InstrumentProviderConfig(load_ids=frozenset({"MBT2612.CME"})),
    rehab_type=0,
)
```

可先用 `futu-opend-nt doctor --quotes-only --instrument MBT2612.CME --market-state --json` 检查，无需订阅或查询账户。市场状态为开盘时，仍可能缺少 [CME 行情权限](https://openapi.futunn.com/futu-api-doc/intro/authority.html)。`future_info` 表示无法确认[合约详情](https://openapi.futunn.com/futu-api-doc/quote/get-future-info.html)，`snapshot` 表示快照查询失败。合约乘数和最小报价单位来自合约详情，静态资料的整数手数无法表示微型合约的乘数。缺少详情时不构造合约。美股行情时段设置不会传给这些期货合约。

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

普通[模拟证券委托](https://openapi.futunn.com/futu-api-doc/qa/trade.html)支持 `LIMIT`、`MARKET`，有效期只支持 `DAY`。实盘另有 `STOP_MARKET`、`STOP_LIMIT`、`MARKET_IF_TOUCHED`、`LIMIT_IF_TOUCHED`、`TRAILING_STOP_MARKET`、`TRAILING_STOP_LIMIT`，并可按市场选择 `DAY` 或 `GTC`。

美股实盘可通过 `FutuExecClientConfig.fill_outside_rth` 或订单 tag `FUTU_RTH:1` 申请盘前盘后成交。`FUTU_RTH:0` 可为单笔委托关闭此设置。富途部分美股融资融券模拟账户支持盘前盘后，当前适配器只为美股模拟单开放常规时段。

**单笔美股交易时段（实验性）** 富途已将 `fill_outside_rth` 列为弃用。旧调用仍按原格式发送。已加载的美股股票 `LIMIT` 单可用 `tags=["FUTU_SESSION:RTH"]` 单独指定交易时段。下表是适配器允许的组合，实际权限和可交易标的由网关决定。

| 标签值 | 适用时段 | 适配器接受的期限 | 账户 |
|---|---|---|---|
| `RTH` | 盘中 | `DAY` | 模拟 |
| `RTH` | 盘中 | `DAY`、`GTC` | 实盘 |
| `ETH` | 盘前、盘中、盘后 | `DAY`、`GTC` | 实盘 |
| `ALL` | 含夜盘的全部时段 | `DAY`、`GTC` | 实盘 |
| `OVERNIGHT` | 仅夜盘 | `DAY` | 实盘 |

不要同时设置 `FUTU_RTH` 或 `fill_outside_rth=True`。行情配置 `us_session` 不改变订单。适配器以[富途更新日志](https://openapi.futunn.com/futu-api-doc/changelog/changelog.html)列出的全时段支持版本 9.4.5408 为下限。连接到 9.4 时，首次显式指定委托时段会只读查询全局状态以核实构建号。成功结果只在该连接有效。版本过低或无法核实就不发单。底层订单查询、历史订单和推送保留 `session` 返回码，缺失时为 `None`。本功能已通过本地协议测试，未用实盘委托验收。

**委托约束** 单笔委托到达适配器时，数量必须是证券数量或合约张数。仍按金额计量的 `quote_quantity`、只减仓 `reduce_only`、只挂单 `post_only`、指定展示量、尚未释放的本地模拟触发单，以及无法映射的触发价格来源或跨合约触发条件，都会在本地拒绝。美股时段标签可用 `FUTU_RTH:0` 或 `FUTU_RTH:1`，互相矛盾或格式错误的值会导致拒单。

执行客户端仅发送正整数股数或张数，收到的碎股持仓和成交仍保留小数。普通单限价和触发价须为正。根据[下单](https://openapi.futunn.com/futu-api-doc/trade/place-order.html)及[改单](https://openapi.futunn.com/futu-api-doc/trade/modify-order.html)的接口约束，超出下表精度的数值会在本地拒绝。末尾补零不占有效小数位。通过校验仍需满足交易所的报价档位和账户权限。

| 普通证券委托 | 下单最多小数位 | 改单最多小数位 |
|---|---|---|
| 美股，价格低于 1 美元 | 4 | 3 |
| 美股，价格达到 1 美元，或美股期权 | 2 | 2 |
| 港股、沪深证券 | 3 | 3 |

模拟账户明确为股票专用或期权专用时会核对合约类型。期货合约不会通过证券通道发单。港股和 A 股市价单请指定 `DAY`。美股市价单不允许指定盘前盘后成交，其他市场也不能请求 `FUTU_RTH:1`。沪深港通路由允许申请撤单，修改委托会在本地拒绝。

适配器不会拆分 `SubmitOrderList`、括号单或其他关联委托。收到委托列表时，会为每个尚未提交的新订单生成 `OrderDenied`。单独递交仍带关联关系的订单也会被拒绝。下方的美股期权组合通过独立的组合接口整单提交。

### 美股期权组合（仅模拟）

从 0.7.0 起支持美股期权组合。协议按富途 SDK 10.9.6908 的
[组合下单接口](https://openapi.futunn.com/futu-api-doc/en/trade/place-combo-order.html)
实现。请选择支持期权的美国市场模拟账户。若有多个账户，请在配置中指定 `acc_id` 并匹配 `account_type`。

组合委托需要 [OpenD 10.7.6708](https://openapi.futunn.com/futu-api-doc/changelog/changelog.html) 或更新版本。连接到 10.7 时，适配器会在提交前查询构建号。版本过低或无法核实时，不发送组合委托，也不会拆成单腿委托。版本满足要求后，仍需核实账户权限和合约资格。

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

下例只查询快照。带有明确选择开关的历史查询及推送示例见 `examples/live_market_data.py`。

```python
from futu_opend_nt._rust import PyFutuClient

client = PyFutuClient()
try:
    client.connect("127.0.0.1", 11111, "futu_opend_nt_example", 100)
    quotes = client.get_security_snapshot([(1, "00700")])
finally:
    client.disconnect()
```

## 行情与连接诊断

本节示例使用 `1.0.0rc1`，部分选项在 `0.7.0` 中不可用。

### 只读检查

```bash
futu-opend-nt doctor
futu-opend-nt doctor --host 127.0.0.1 --port 11111 --timeout 5 --json
futu-opend-nt doctor --quotes-only --instrument 00700.HKEX --json
futu-opend-nt doctor --check-reconnect --instrument 00700.HKEX --json
futu-opend-nt doctor --quotes-only --instrument AAPL.NASDAQ --market-state --calendar 2026-02-16 2026-02-20 --json
```

命令检查 Python、适配器、NautilusTrader 和 OpenD 版本，显示加密状态、行情与交易登录状态、[订阅额度](https://openapi.futunn.com/futu-api-doc/quote/query-subscription.html)和活跃模拟账户数量。不会解锁、下单或订阅行情。仅按账户类型统计美股期权账户，组合单权限仍需单独核实。旧网关缺少的期权额度显示为 `unknown`（JSON 为 `null`），与剩余额度为 0 区分。

只接行情时使用 `--quotes-only`，跳过账户查询，交易服务未登录也可通过。加上 `--instrument CODE.VENUE` 会额外查询一次静态资料和一次快照，核对市场和代码，并尝试构建 NautilusTrader 合约。快照可用不代表实时行情权限已开通。仓库中的 `tests/integration/test_connect.py` 使用相同的只读检查。

`--check-reconnect` 自动启用 `--quotes-only`。第一次检查通过后，命令会断开自己的诊断连接，建立新连接并重复检查。指定合约时还会比较两次的合约身份、币种、每手数量、精度和最小变动单位。这个检查不订阅、不查历史，也不会重启 OpenD。它验证主动重连，无法替代盘中断线推送测试。

需要检查模拟账户时，可单独运行 `futu-opend-nt doctor --paper-check HK --json`，美股使用 `US`。仅在有权访问账户资料的环境中使用。账户列表可能包含实盘账户的基本信息。该模式仅对指定市场唯一的活跃股票模拟账户（含股票与期权综合模拟账户）读取现金、当前委托与持仓。重新连接后核对账户身份，再分别强制刷新一次，计入相应接口的刷新额度。若无法唯一匹配或账户发生变化，检查会停止。

输出只记录市场和各类记录数，不列出账户、订单号、标的或金额。组合单单独计数并跳过转换。两次查询之间数据可能变化。空列表可以通过连通性检查，不能证明已验证成交或持仓转换。此模式与行情检查互斥，不订阅推送、不解锁、不下单，也不读取实盘余额、委托或持仓。

JSON 报告中的 `quantity_max` 是当前安装的 NautilusTrader 能表示的最大数量。`version_support` 分别检查美股行情时段（`us_quote_sessions`）、美股委托时段（`us_order_sessions`）、期权组合委托（`option_combo_orders`）和新增 K 线周期（`bars_10m_2h_3h_4h`）的版本要求。`null` 表示版本信息不足。权限和具体标的仍需单独核实。

使用加密连接时传入 `--rsa-key-path`。如果未协商成功，诊断会在查询账户之前退出。`--timeout` 分别限制 TCP 连接、握手和每次请求的应答等待时间，单位为秒。检查通过返回 0，查询或登录失败返回 1，参数错误返回 2。

`--market-state` 和 `--calendar START END` 可分别搭配 `--instrument` 使用。前者查询该标的的市场状态，后者统计指定日期内的交易日、半日市和未知类型天数。报告不会包含标的代码、名称或原始回包。

### 市场状态与交易日历

在已连接的 `FutuLiveDataClient` 上按需查询。两个接口均不订阅行情，失败时向调用方抛出异常。

```python
from datetime import date
from nautilus_trader.model.identifiers import InstrumentId

async def inspect_market(data_client):
    us = InstrumentId.from_str("AAPL.NASDAQ")
    hk = InstrumentId.from_str("00700.HKEX")
    states = await data_client.query_market_states([us, hk])
    for state in states:
        print(state.instrument_id, state.state_name, state.market_state)

    start, end = date(2026, 2, 16), date(2026, 2, 20)
    by_symbol = await data_client.query_trading_days(start, end, instrument_id=us)
    by_market = await data_client.query_trading_days(start, end, market="HK")
    for day in by_market:
        print(day.date, day.type_name, day.trade_date_type)
    return states, by_symbol, by_market
```

- [标的市场状态](https://openapi.futunn.com/futu-api-doc/quote/get-market-state.html)返回 `FutuMarketState` 列表。按原始顺序保留每个 `InstrumentId`，同一证券只查一次，每批最多 400 个。状态由 OpenD 提供，未知值保留数字，`state_name` 为 `None`。各批次的采样时间可能不同，跨连接或不完整的结果会报错。
- [交易日历](https://openapi.futunn.com/futu-api-doc/quote/request-trading-days.html)按交易所当地日期查询，含首尾两天，按日期升序返回 `FutuTradingDay`。在 `instrument_id` 和 `market` 中选一个。市场代码可用 `HK`、`US`、`CN`、`NT`、`ST`、`JP_FUTURE`、`SG_FUTURE`、`SG`、`MY`、`JP`。OpenD 提供过去十年至当年年底的日历，未计入临时休市。全天、仅上午、仅下午分别为 `WHOLE`、`MORNING`、`AFTERNOON`。未提供类型时保留 `None`。
- 同一连接在滚动 30 秒内分别限制为 10 次状态查询和 30 次日历查询。其他进程或独立连接可能共享券商额度。市场状态和计划交易日不能证明个股可交易或账户已获授权。

### 合约查询

单个合约通过 [OpenD 静态资料](https://openapi.futunn.com/futu-api-doc/quote/get-static-info.html)查询。组合合约需要在本次查询中取得所有成分腿，旧缓存不会补足缺腿。在 NautilusTrader 中通过 `on_instrument` 或缓存读取合约。引擎处理合约后，请求完成回调的数据列表可能为空。

按交易所请求合约（`request_instruments`）或配置 `InstrumentProviderConfig(load_all=True, filters={"venues": ["SSE", "SZSE"]})` 时，适配器使用[条件选股接口](https://openapi.futunn.com/futu-api-doc/quote/get-stock-filter.html)分页读取股票列表，再分批查询静态资料。沪深共用一份列表，按实际市场筛选。美股的 `NASDAQ` 和 `NYSE` 是行情路由别名，无法用这个接口区分实际上市交易所。期权请使用下方的期权链查询。

同一连接每 30 秒最多请求 10 页，每页最多 200 条。全市场查询可能耗时较长。重复页、总数变化、资料缺失或跨连接的查询会失败，已缓存的合约保留，响应不混入旧条目。指定少量合约时优先用 `load_ids`。

### 订阅合约资料

在策略中调用 `self.subscribe_instrument(instrument_id)`，或用 `self.subscribe_instruments(venue)` 选择订阅时已加载到该交易所的合约。通过 `on_instrument` 接收最新定义。组合合约先发布各条腿，再发布组合。退订分别调用 `self.unsubscribe_instrument(instrument_id)` 和 `self.unsubscribe_instruments(venue)`。

适配器订阅时查询一次静态资料，重连后再刷新。不会定时轮询、扫描整个市场或额外订阅报价。要在连接期间立即刷新可调用 `request_instrument`，需要实时交易状态请用 `subscribe_instrument_status`。首次查询失败会撤回订阅记录，可重新订阅。重连刷新失败时保留原订阅，不广播旧缓存，下次重连再查。

### 行情请求与空结果

单次报价和盘口请求读取当前快照，逐笔查询读取已订阅标的的最近成交（最多 1,000 条）。适配器会按请求的起止时间过滤报价、逐笔和 K 线。历史盘口深度及增量没有可用的 OpenD 接口，请求返回空列表。

普通历史请求通过 NautilusTrader 的 `on_historical_data` 逐条交付。请求完成时，即使回调中的数据列表为空，也可能已经收到全部行情。适配器遇到查询失败时，仍以同一请求 ID 完成响应。

| 响应参数 `futu_error` | 含义 |
|---|---|
| 未设置 | 查询成功，指定范围内可能没有数据 |
| `query_failed` | 查询失败或原会话已经结束 |
| `unsupported` | 适配器或已知的网关版本不支持请求 |
| `volume_out_of_range` | 历史 K 线成交量超过本机 NautilusTrader 数量上限，整批拒绝转换 |

上表是适配器发出的响应参数。NautilusTrader 拆分日期区间再合并响应时，可能丢弃子请求的 `futu_error`。需要在程序中区分失败和正常空结果时，在发出请求前订阅本地消息总线。

```python
from futu_opend_nt import FutuDataRequestFailure

def on_failure(event: FutuDataRequestFailure) -> None:
    print(event.correlation_id, event.request_type, event.reason)

msgbus.subscribe(topic=FutuDataRequestFailure.TOPIC, handler=on_failure)
```

每个失败的适配器请求在完成前发出一次通知，正常空结果不发通知。`request_id` 标识实际请求，`correlation_id` 指向直接上级请求，没有上级时与 `request_id` 相同。一次上层请求可能对应多个区间。通知不包含原始回包、错误文本或调用方参数，关闭外部发布。直接调用异步查询方法时仍需处理方法抛出的异常。

同一连接上的客户端按接口共享滚动 30 秒的请求额度。[快照](https://openapi.futunn.com/futu-api-doc/quote/get-market-snapshot.html)、[历史 K 线首页](https://openapi.futunn.com/futu-api-doc/quote/request-history-kline.html)和[期权到期日](https://openapi.futunn.com/futu-api-doc/quote/get-option-expiration-date.html)各 60 次，[板块成分](https://openapi.futunn.com/futu-api-doc/quote/get-plate-stock.html)和[期权链](https://openapi.futunn.com/futu-api-doc/quote/get-option-chain.html)各 10 次。超出后等待可用额度。历史翻页不重复计数。其他连接、独立进程和直接调用 `PyFutuClient` 的流量不计入这些本地计数器，网关仍可能拒绝请求。

### 逐笔成交与重放

- 对每个订阅中的合约保留最近 512 笔有有效序号的成交标识。相同成交序号和事件时间的重复推送只发一次。相同时间的不同成交、此前未见的迟到成交仍会传递。没有有效序号时不按价格或时间猜测重复。主动查询单独去重，退订后释放该合约的记录。
- [OpenD 推送](https://openapi.futunn.com/futu-api-doc/quote/update-ticker.html)和最近逐笔查询保留序号、类型和推送来源。逐笔与 K 线优先读取 `hp_volume`，缺少时使用 `volume`。价格和成交量按行情精度保留，订单最小价位及数量规则保持不变。
- 优先使用网关的时间戳。仅有时间字符串时按市场当地时区解释。夏令时切换造成的歧义时间需要明确时间戳。重连不会自动补齐断线期间的全部成交。

### 美股行情时段与 K 线复权

在行情配置中选择[美股时段](https://openapi.futunn.com/futu-api-doc/quote/quote.html)。以下配置获取盘前、盘中、盘后的逐笔成交与不复权 K 线。

```python
from futu_opend_nt import FutuDataClientConfig

data_config = FutuDataClientConfig(us_session="ETH", rehab_type=0)
```

- `NONE` 为默认值，沿用 OpenD 的默认时段。`RTH` 仅盘中，`ETH` 含盘前、盘中和盘后，`ALL` 包含全部可用时段。网关版本、标的和权限会影响可用数据。仅夜盘的 `OVERNIGHT` 不适用于这些行情接口。
- 时段选项适用于美股[实时逐笔订阅](https://openapi.futunn.com/futu-api-doc/quote/sub.html)及 60 分钟和更短周期的实时和[历史 K 线](https://openapi.futunn.com/futu-api-doc/quote/request-history-kline.html)，需要 OpenD 9.2.4207 或更新版本。其他市场、较长周期、盘口和订单沿用各自的设置。
- `rehab_type` 同时控制实时与历史 K 线。0 为不复权，1 为前复权（默认），2 为后复权。重连和历史翻页保留原设置。不同复权类型的推送不会混入同一根 K 线。单次历史请求仍可用 `params["rehab_type"]` 覆盖默认值。

### K 线周期

历史查询与实时订阅共用下表，价格类型为 `LAST`，数据源为 `EXTERNAL`。例如 `00700.HKEX-3-MINUTE-LAST-EXTERNAL`。每个周期直接对应 [OpenD 的 K 线类型](https://openapi.futunn.com/futu-api-doc/quote/quote.html)。

| NautilusTrader 周期 | 支持的步长 |
|---|---|
| `MINUTE` | 1、3、5、10、15、30 |
| `HOUR` | 1、2、3、4 |
| `DAY`、`WEEK`、`YEAR` | 1 |
| `MONTH` | 1（月线）、3（季线） |

10 分钟和 2、3、4 小时周期需要 [OpenD 10.5.6508](https://openapi.futunn.com/futu-api-doc/changelog/changelog.html) 或更新版本。使用这些周期时，若网关为 10.5，适配器会在订阅或查询历史前核对构建号。美股行情时段选择在 9.2 上也会进行相同检查。成功的查询结果仅在当前连接内复用。

确认版本过低时，适配器拒绝对应订阅，历史请求返回 `unsupported`，不会自动改用其他周期或时段。构建号查询暂时失败时，历史请求返回 `query_failed`，重连恢复流程会重试已有的订阅需求。

K 线的 `ts_event` 保留 OpenD 的时间标签。分钟线可能以周期末尾标记，例如美股常规时段第一根一分钟线可能标为纽约时间 09:31。下一根 K 线到达时，客户端会发出上一根完成的 K 线。没有后续推送时，分钟线和小时线保守地从标签时间再等待一个周期，日线及更长周期按市场当地的日历边界结束，另保留 2 秒宽限。该边界不会预测交易所的休市或提前收盘时间。

长周期的成交量可能超过 `nautilus_trader.model.objects.QUANTITY_MAX`。例如[标准精度构建](https://nautilustrader.io/docs/latest/concepts/overview/)的上限为 18,446,744,073。适配器不会截断、缩放或静默跳过超限 K 线。可以改查较短周期，或用 `PyFutuClient.get_history_kl()` 读取未经 `Quantity` 转换的原始成交量。

### 读取未完成的 K 线

默认情况下，`on_bar` 和 K 线缓存只接收完成值。需要观察盘中变化时，在行情客户端配置中设置 `publish_bar_updates=True`，保留 `handle_revised_bars=False`。照常订阅 K 线，在同一节点的消息总线上监听更新。两者共用一次 OpenD 订阅。

```python
from futu_opend_nt import FutuBarUpdate, FutuDataClientConfig

data_config = FutuDataClientConfig(publish_bar_updates=True)

def on_update(event: FutuBarUpdate) -> None:
    bar = event.bar
    print(event.client_id, bar.bar_type, bar.ts_event, bar.close, bar.volume)

msgbus.subscribe(topic=FutuBarUpdate.TOPIC, handler=on_update)
```

`events.futu.bar_update` 只在本机发布，`event.bar.is_revision` 为 `True`。同一个 `bar_type` 和 `ts_event` 可能收到多次更新。每次是该周期截至当时的快照，成交量不能逐次累加。未完成的 K 线遇到断线会被丢弃。只有网关重新推送，适配器才会继续处理那根 K 线。

原有的 `handle_revised_bars=True` 仍会把更新交给 NautilusTrader 的数据引擎。在 1.222.0 和 1.231.0 的回环测试中，同时启用引擎的 `validate_data_sequence=True` 会让缓存同时保留同一周期的更新和完成值。启用顺序校验时，建议按上面的配置单独监听更新。

### 十档盘口

在策略中调用 `self.subscribe_order_book_depth(instrument_id, depth=10)`，通过 `on_order_book_depth` 接收 `OrderBookDepth10`。盘口按实际权限返回，缺失档位使用空委托填充。每档的委托笔数来自 OpenD。同一证券的一档报价、十档快照和 L2 增量共用一次盘口订阅。OpenD 不提供历史十档回放，历史深度请求返回空列表。

网关提供高精度数量时，盘口各档优先使用 `hp_volume`，报价快照优先使用 `hp_bid_vol`、`hp_ask_vol`。字段缺失时才回退到整数数量。零数量或无效的盘口档位不会被当成仍有挂单。一档报价的买卖两侧使用一致的小数位数。

### 共享连接与退订

多个行情客户端使用同一条 OpenD 连接时，相同证券和行情类型只订阅一次。美股时段或 K 线复权设置冲突时，后来的订阅会失败并记录原因。需要同时使用不同设置时可给两个客户端配置不同的 `client_id`，使用独立连接。

最后一个使用者退订后，本地立即停止分发对应行情。[OpenD 对新订阅有最短持有时间](https://openapi.futunn.com/futu-api-doc/quote/sub.html)。退订失败时，只要原连接仍在，适配器每隔 60 秒重试。期间重新订阅会向 OpenD 再次确认，成功后取消旧的退订任务。行情客户端退出时会释放独占的行情订阅，交易客户端可继续使用原连接。

订阅或退订的确认丢失时，适配器会等到重试时间，再[查询原连接的订阅明细](https://openapi.futunn.com/futu-api-doc/quote/query-subscription.html)。仅在该连接的市场、证券代码和订阅类型完全匹配、且已无本地使用者时退订。无法查询时保留待核实状态。重新订阅成功或连接被替换后，旧任务停止。

### 期权合约发现与订阅

已连接的 `FutuInstrumentProvider` 可以单独查询到期日，也可以按调用方指定的日期加载[期权链](https://openapi.futunn.com/futu-api-doc/quote/get-option-chain.html)。加载合约不会订阅行情。

```python
from nautilus_trader.model.identifiers import InstrumentId

underlying = InstrumentId.from_str("AAPL.NASDAQ")
dates = await provider.get_option_expirations_async(underlying)
contracts = await provider.load_option_chain_async(underlying, begin, end)  # YYYY-MM-DD
```

`option_type`、`condition` 和 `index_option_type` 可通过 `load_option_chain_async` 或 `filters["option_chains"]` 的各项传入，枚举值直接交给 OpenD。合约保留请求的交易所，`contract.info` 包含网关提供的交割周期、结算方式等字段。在节点启动时用 `InstrumentProviderConfig` 加载所需合约，确保它们已进入 NautilusTrader 缓存。

在支持原生期权事件的 NautilusTrader 上（已验证 `1.231.0`），可在策略中选择订阅单个合约的 `self.subscribe_option_greeks(contract.id)`，或按缓存中的合约构造固定行权价的期权链。

```python
from nautilus_trader.core import nautilus_pyo3 as p

series = p.OptionSeriesId(
    str(contract.id.venue), contract.underlying,
    str(contract.get_settlement_currency()), contract.expiration_ns,
)
strikes = p.StrikeRange.fixed([p.Price.from_str(str(contract.strike_price))])
self.subscribe_option_chain(series, strike_range=strikes)
```

- 单合约事件交给 `on_option_greeks`，期权链切片由 NautilusTrader 组装并交给 `on_option_chain`。省略 `strike_range` 会订阅该系列全部已缓存合约，请先检查额度。适配器不推算远期价格或平值行权价。
- `get_basic_qot`、基础行情推送和 `get_security_snapshot` 均保留[富途原始字段单位](https://openapi.futunn.com/futu-api-doc/quote/get-stock-quote.html)。`option_implied_volatility=23.5` 表示 23.5%，转换为 `OptionGreeks.mark_iv=0.235`。五个 Greeks 原值透传，缺项或非有限数时跳过该事件。买卖隐波和标的价格留空。最新成交时间只对应最新价，Greeks 使用接收时间。NautilusTrader `1.222.0` 可读取原始字段，无原生期权链事件。
- `self.subscribe_instrument_status(contract.id)` 与 Greeks 共用基础行情。停牌、解除停牌和过期按 OpenD 的明确状态推送，解除停牌不推断市场已开盘。一档报价仍使用独立的盘口订阅，默认不合成报价。

## 配置说明

行情和执行配置在创建时检查连接参数。请使用整数端口（1 到 65535）、非空主机名和客户端标识。开关使用布尔值，例如 `False`，字符串 `"false"` 会报错。超时和重连间隔必须是有限正数，只有定时资金刷新可以用 0 关闭。

| 配置项 | 说明 |
|--------|------|
| `rsa_key_path` | 与 OpenD 共用的 RSA 私钥（PEM）。配置后要求 RSA 握手和 AES-CBC 加密，协商失败时断开连接 |
| `request_timeout` | TCP 连接、握手、每个请求各有独立时限，默认各 15 秒。底层网络时限按 Python 的 `round` 取整，最少 1 秒。单个请求从等待写入到收到回复共用同一时限 |
| `reconnect` / `reconnect_interval` | 断线自动重连及间隔 |
| `publish_bar_updates` | 默认 `False`。设为 `True` 时通过 [FutuBarUpdate](#读取未完成的-k-线) 单独接收未完成 K 线 |
| `handle_revised_bars` | 默认 `False`。设为 `True` 时数据引擎也会收到 `is_revision=True` 的未完成 K 线。开启顺序校验时建议保持默认值 |
| `order_book_depth` | 未指定深度时的默认档数，取 1 到 10 的整数。实际推送取决于市场及权限 |
| `allow_synthetic_quotes` | 默认 `False`。仅在明确接受估算报价时设为 `True`，允许用最新价、价差和当日累计成交量构造报价。估算量不代表一档可成交数量。 |
| `acc_id` | 默认为 0，仅自动选择唯一匹配交易环境及市场的活跃账户。有多个匹配账户时必须显式指定。 |
| `trd_env` | 仅接受整数 `0`（模拟，默认）或 `1`（实盘）。布尔值、浮点数和字符串会在构造配置时报错。 |
| `unlock_pwd_md5` | 模拟环境始终忽略此项。实盘留空时由用户在 OpenD 中[手动解锁](https://openapi.futunn.com/futu-api-doc/trade/unlock.html)。只有显式配置 32 位十六进制摘要时才会请求自动解锁。不要提交或分享含有摘要的配置文件。 |
| `account_type` | `CASH` 或 `MARGIN`，需与富途账户类型一致 |
| `set_specific_venue` | 把 FUTU 账户注册为所有 venue 的账户（同节点跑其它适配器时关闭） |
| `account_refresh_interval` | 定时刷新资金秒数（0 关闭；订单/成交推送后总会刷新） |

品种加载：`InstrumentProviderConfig(load_all=True, filters={...})` 支持
`{"venues": ["HKEX"]}`、`{"markets": [1, 11]}`、`{"plates": [(1, "HK.BK1001")]}`、
`{"option_chains": [{"instrument_id": "00700.HKEX", "begin": "2026-10-01", "end": "2026-12-31"}]}`。

适配器在同一事件循环中复用连接。行情和交易配置的主机、端口、客户端 ID、版本、密钥路径和超时均相同时共享一条连接。不同配置会分别建连。使用 [OpenD 加密通信](https://openapi.futunn.com/futu-api-doc/ftapi/protocol.html) 时，请在两个配置中都指定相同的 `rsa_key_path`。不指定密钥时沿用明文模式。

行情和交易各自按 OpenD 送达顺序接收推送。停止一个客户端不会停止另一个。每个推送通道最多缓存 4096 帧，超过上限会断开共享连接，避免无提示地漏掉成交。启用 `reconnect` 后会重新订阅并对账。重连会丢弃旧会话的积压消息，断线期间的逐笔行情不会自动补齐。

### 观察会话恢复

行情与交易可能共用同一条 TCP 连接，但需要分别恢复。可在节点启动前订阅本地事件，也可以读取客户端的 `session_status` 获取最近一次通知，首次连接前为 `None`。

```python
from futu_opend_nt import FutuSessionStatus


def on_session(event: FutuSessionStatus) -> None:
    print(event.kind, event.state, event.generation, event.incompatible_streams)


node.kernel.msgbus.subscribe(topic=FutuSessionStatus.TOPIC, handler=on_session)
```

`events.futu.session_status` 只在进程内发布。`kind` 为 `data` 或 `execution`。相同状态的重试不会重复通知。`generation` 是本次连接的序号，连接或恢复尚未完成时为 `None`。

| 状态 | 含义 |
|---|---|
| `CONNECTING` | 正在初始化客户端 |
| `RECOVERING` | 已发现断线或连接被替换，尚未恢复 |
| `READY` | 行情端已恢复订阅。交易端首次连接时已订阅账户并取得余额，重连后还需把完整对账报告交给引擎才通知就绪 |
| `DEGRADED` | 行情端已恢复兼容的订阅，`incompatible_streams` 表示当前网关版本无法恢复的行情流数量 |
| `OFFLINE` | 客户端已停止、初始化失败或断线且没有启用自动重连 |

交易端的 `READY` 不保证引擎已完成全部事件处理，也不代表任何具体委托已获券商确认。是否提交委托仍由上层决定。

## 订单与账户恢复

下单、改单和撤单优先依据 [OpenD 返回码](https://openapi.futunn.com/futu-api-doc/ftapi/common.html)判断结果。`-100`（超时）、`-200`（断线）、`-400`（未知）及未识别的返回码都需要核实。错误消息的语言不影响判断。直接使用 Rust 扩展时，结果未知会抛出 `ConnectionError`，明确的网关拒绝会抛出 `RuntimeError`。调用方不要因超时自动重发。

- **模拟交易** 根据订单推送的累计成交数量和均价推算增量成交。同一数量的重复推送不会再次计入。两次更新之间的多笔成交会合并，无法还原每笔原始成交。富途的[成交推送](https://openapi.futunn.com/futu-api-doc/trade/update-order-fill.html)和[当日成交查询](https://openapi.futunn.com/futu-api-doc/trade/get-order-fill-list.html)仅支持实盘。
- **实盘交易** 使用逐笔成交推送。成交先于订单 ID 映射时，客户端最多暂存 1,024 条，等待 60 秒。超出窗口时需通过对账确认。
- **下单结果未知** 时，包括收到 OpenD 的 `TimeOut` 状态，订单保持待确认。客户端优先按券商订单号回查。没有券商订单号时，用订单备注、合约和方向匹配唯一委托。未确认时依次等待 1、3、6 秒重查，期间不会自动重发。仍未确认时请先核对 OpenD 委托和成交，再决定是否重新下单。自定义客户端订单 ID 必须唯一，使用不含空格的可打印 ASCII 字符，最长 64 字节。
- **乱序回报** 不会用较旧快照覆盖已确认的订单变更。对每张进行中的订单，适配器保留最近 20 次变更前的数量、价格和触发价。若旧参数再次出现，只有券商时间明确更新或与当前改单请求一致时才按改回原值处理。外部改单缺少可区分的时间戳时，请结合最新委托查询核实。回查会合并逐笔推送和查询结果，按成交编号挑选最新记录。
- **改撤单结果未知** 时，客户端先按原券商订单号回查一次，未确认时再依次等待 1、3、6 秒重查。只有应答与账户、环境、市场和订单号相符，或回查、推送确认了目标数量、价格和触发价，才确认改单。撤单需要订单终态回报。始终无法确认时会记录错误，保留待确认状态，继续接受迟到的回报。核对 OpenD 前请勿重复操作。
- **资金与重连** 首次资金查询失败会中止连接；后续刷新失败保留上次余额。重连时重新校验账户、恢复交易推送、刷新余额并提交订单、成交和持仓对账报告，期间暂停新委托。行情按订阅项重试。

### 订单回执与未确认的请求

下单、改单和撤单会核对交易者、策略、合约、执行客户端和已知账户。批量撤单还会核对每个子请求与外层命令的归属。同一批次的重复订单只撤一次。改单数量是修改后的委托总量，必须大于已确认的累计成交量。撤销所有剩余数量时请使用撤单命令，详见[富途改撤单说明](https://openapi.futunn.com/futu-api-doc/trade/modify-order.html)。

若提交仍在进行，改撤单会在请求时限内等候原始回执或匹配的推送。仅凭命令携带的券商订单号不能改撤。等待期间连接被替换、会话关闭或原订单已终结，不会在新连接上补发原命令。已收到下单回执或撤单回执、但一直没有状态推送时，连接中的执行客户端也会只读回查。

同一事件循环中的执行客户端按账户共享限频。普通单与组合单共用[下单额度](https://openapi.futunn.com/futu-api-doc/trade/place-order.html)，每 30 秒最多 15 次，间隔至少 20 毫秒。改单和撤单共用[改撤额度](https://openapi.futunn.com/futu-api-doc/trade/modify-order.html)，每 30 秒最多 20 次，间隔至少 40 毫秒。批量撤单逐单计算。短间隔内的请求可以等候，额度耗尽或排队超过 `request_timeout` 时本地拒绝，不会等到下一轮额度恢复再发送。多个进程、其他事件循环或直接调用底层客户端产生的请求不在此计数中，网关仍可能限频。

部分命令结果无法用订单状态变更表达。例如，委托还未获确认时，未发出的撤单不能将原订单标为已撤。可以在本机监听 `FutuOrderCommandIssue`。它不改变缓存中的订单状态。

```python
from futu_opend_nt import FutuOrderCommandIssue

def on_issue(issue: FutuOrderCommandIssue) -> None:
    print(issue.client_order_id, issue.operation, issue.outcome)

msgbus.subscribe(topic=FutuOrderCommandIssue.TOPIC, handler=on_issue)
```

| `outcome` | 含义 |
|---|---|
| `NOT_SENT` | 发送前任务被取消、未等到改撤所需的可信订单号，或先前的变更仍待确认 |
| `REJECTED` | 原订单首次接受事件之前，改撤请求被明确拒绝 |
| `UNKNOWN` | 下单、改单或撤单在多次回查后仍未确认。请核对 OpenD，后续推送仍可能到达 |

取消 Python 任务不能撤销已经发出的委托。若任务在发送前取消，适配器会拒绝尚未发出的新单，或让已获接受的原单退出改撤等待状态。任务在发送后取消时，客户端只读回查，不会补发交易指令。如需撤单，请发送明确的撤单命令。

### 主动查询余额

已连接的执行客户端支持 NautilusTrader 的 `QueryAccount`。通过 `query_account(command)` 提交命令，余额会作为 `AccountState` 事件送达。命令的交易者、账户及可选客户端标识必须匹配。该查询不会解锁交易。

默认读取 OpenD 的同步缓存。需要向服务器重新取数时，在命令中传入 `params={"refresh_cache": True}`。按[富途资金查询说明](https://openapi.futunn.com/futu-api-doc/trade/get-funds.html)，强制刷新受每账户每 30 秒 10 次的限制。适配器在同一事件循环内共享该额度。其他进程、事件循环或直接使用底层客户端的请求需自行协调。

定时刷新和成交触发的刷新仍读取缓存。多条推送集中到达时合并刷新，若读取期间又有新回报，会追加一次刷新。查询失败不会用零余额覆盖上次结果。

余额以现金为准，不计证券市值。可从 `AccountState.info["futu_balance_sources"]` 查看每个币种的计算依据。金额按币种精度转换，保证总额等于可用和冻结之和。执行客户端收到冲突的同币种明细、不支持的币种或无效金额时，整次更新作废，首次读取失败会中止连接。

| 依据 | 可用现金的映射 |
|---|---|
| `frozen_cash` | 单币种现金余额减去冻结金额 |
| `available_balance` | 优先使用分币种明细，以现金余额和现金可提金额中的较小值作近似，差额列入冻结。可提金额受结算等因素影响，不能据此推断订单实际占用或购买力 |
| `cash_only` | 回报只提供现金，沿用现金总额，无法识别已冻结部分 |

### 历史对账

单笔或批量委托、成交和持仓报告也接受 `params={"refresh_cache": True}`。该选项只刷新当前快照，历史区间仍由历史接口提供。默认使用 OpenD 的同步缓存。原生客户端在重连及补查未确认回报时会主动刷新。并发刷新只在同一会话、市场和接口内共享请求，不复用已结束的请求。等待期间连接发生变化时丢弃原请求结果。

按富途对[当前委托](https://openapi.futunn.com/futu-api-doc/trade/get-order-list.html)、[当日成交](https://openapi.futunn.com/futu-api-doc/trade/get-order-fill-list.html)及[持仓](https://openapi.futunn.com/futu-api-doc/trade/get-position-list.html)的规定，每个接口的强制刷新按账户独立限制在每 30 秒 10 次。等待额度可能延长回查时间。模拟账户仅从委托记录恢复成交，不调用实盘专用的成交查询。

对账优先使用券商订单号与本地订单的映射。已绑定的订单即使备注变更或为空，也保留原客户订单号。未绑定时，重复备注不能单独证明归属。批量报告里的手工委托若无法匹配本地订单，会保留券商订单号，客户订单号留空。中文备注不会传入要求 ASCII 的 [NautilusTrader 客户订单号构造函数](https://github.com/nautechsystems/nautilus_trader/blob/v1.231.0/crates/model/src/identifiers/client_order_id.rs)。

NautilusTrader 的 [TradeId](https://github.com/nautechsystems/nautilus_trader/blob/v1.231.0/crates/model/src/identifiers/trade_id.rs) 上限为 36 个字符。更长的成交编号会转换为 `FT-` 加 16 字节 BLAKE2s 摘要的十六进制表示。成交推送、更正通知和查询报告使用相同转换。原始编号仍可从底层 OpenD 回报读取。

#### 累计成交量和已交付的成交不一致

假设已记入 40 股，撤单回报显示累计成交 60 股。如模拟单缺少成交均价，或实盘缺少其余 20 股的逐笔明细，执行客户端会暂缓发送撤单事件，依次等待 1、3、6 秒只读回查。模拟单查委托，实盘查逐笔成交。补齐后先交付差额，再关闭订单。若仍有差额，客户端会在本地 `events.futu.fill_gap` 发布 `FutuFillGap`，其中 `reported_qty` 为网关报告的累计数量，`delivered_qty` 为已交付或缓存中已确认的数量。请据此核对券商记录。不能把两者的差额直接当成一笔有价格的成交。

如果网关只报告了“部分成交后撤销”，没有提供累计成交量，或成交数量与委托状态矛盾，两种环境都会先回查委托。回查后仍不能确认累计量时，`reported_qty` 为 `None`。此时 `delivered_qty` 仅表示已确认数量。随后收到完整的终态回报时，适配器仍会处理。

#### 逐笔成交更正与撤销

同一委托的同一笔成交按网关更新时间选择最新记录，时间相同时依次优先采用撤销、更正和普通成交。若[成交状态](https://openapi.futunn.com/futu-api-doc/trade/trade.html)在本地订单号关联前发生变化，只交付最终有效的成交。已交付的成交又被更正或撤销时，适配器会在本地消息总线发布 `FutuFillRevision`，并请求刷新账户。不会再次生成 `OrderFilled`、自动冲销持仓或提交反向订单。

```python
from futu_opend_nt import FutuFillRevision

def on_revision(event: FutuFillRevision):
    print(event.status, event.trade_id, event.quantity, event.price)

msgbus.subscribe(topic=FutuFillRevision.TOPIC, handler=on_revision)
```

主题为 `events.futu.fill_revision`，关闭外部发布。`CHANGED` 携带更正后的整笔数量和价格，`CANCELLED` 的两个字段均为 `None`。调用方收到通知后需重新核对订单、成交和持仓。适配器在内存中保留最近 10,000 个成交版本，重启后以网关对账结果为准。

#### 查询范围与精度

NautilusTrader 的订单和成交报告请求可携带 `start` 和 `end`。两者均省略时只查当前记录，`open_only=True` 也只查询当前委托。指定时间时，适配器按市场当地日期分段请求 [历史订单](https://openapi.futunn.com/futu-api-doc/trade/get-history-order-list.html) 或 [历史成交](https://openapi.futunn.com/futu-api-doc/trade/get-history-order-fill-list.html)，再与当日数据合并。只给起点时查到现在，只给终点时默认回看 90 天。请传入带时区的时间。

订单按最后更新时间、成交按发生时间筛选，包含两个端点。逐笔成交按订单号和成交号一起去重，已撤销的成交不计入报告。模拟账户只有订单累计成交量，逐笔成交报告为空。

查询期间如果连接中断或重建、账户或市场权限变化，适配器会丢弃本次查询结果。资金刷新失败时保留上次余额。统一账户通过多条市场通道返回同一合约的持仓时，只计一次，并保留已知开仓均价。若数量、方向或已知成本相互矛盾，持仓对账会报错。发生这些错误时，请保留上次成功的对账结果，等待连接恢复后重新查询。

非零持仓的方向明确标为未知、委托类型或有效期无法识别、成交量与终态矛盾、已成交但缺少有效均价时，对账也会失败。此时重连中的执行客户端继续拒绝新委托，直到取得完整快照。普通单的成交均价必须为正，组合单可以有零或负净价。没有成交的委托不报告均价。

成交回报、累计成交量和持仓数量按 OpenD 返回的小数精度转换，最多保留 9 位小数。成交价也可以比合约下单时的最小报价单位更精细。收到碎股回报不代表账户可以提交碎股订单。优先使用网关的时间戳，缺失时按交易所当地时间解析成交或订单时间。夏令时切换造成的歧义时间会报错。

持仓报告的 `avg_px_open` 优先读取[持仓接口](https://openapi.futunn.com/futu-api-doc/trade/get-position-list.html)的 `average_cost_price`。该字段缺失时兼容旧字段 `cost_price`，两者均缺失时为 `None`。底层接口单独返回 `diluted_cost_price`（摊薄成本），不会将其作为开仓均价。

### 按订单查询费用

在已连接的实盘 `FutuLiveExecutionClient` 上调用 `query_order_fees`。传入 NautilusTrader 的订单标识即可，适配器负责查找 OpenD 的 `orderIDEx`。历史订单可传 `start` 和 `end`，时间范围按订单最后更新时间计算。

```python
from nautilus_trader.model.identifiers import InstrumentId, VenueOrderId

reports = await exec_client.query_order_fees(
    InstrumentId.from_str("00700.HKEX"),
    [VenueOrderId("123456789")],  # 替换为自己的订单号
)
for report in reports:
    if report.available:
        print(report.fee_amount, report.fee_items)
```

- 每个不同的订单号返回一个 `FutuOrderFeeReport`，顺序与首次请求一致。`order_id_ex is None` 表示所选证券和时间范围内没有匹配到可查询的订单。`available=False` 表示没有收到费用记录。
- 总额和明细使用 `Decimal`，保留负数、零和缺失值 `None`。[富途订单费用接口](https://openapi.futunn.com/futu-api-doc/trade/order-fee-query.html) 未提供逐笔分摊和币种字段。适配器不会据此修改成交、余额或盈亏。
- 仅按需查询，每批最多 400 笔。模拟账户调用会抛出 `ValueError`。

## 注意事项

- 港股普通股票可用 `futu_opend_nt.parsing.instruments.hk_tick_size(price)` 查询最小价位。默认采用 2026 年 8 月 3 日起的普通股票价位表。标准 ETF 传 `table="etp"`，结构性产品传 `table="structured"`。具体适用范围见[港交所交易所规则第二附表](https://www.hkex.com.hk/-/media/HKEX-Market/Services/Rules-and-Forms-and-Fees/Rules/SEHK/Whole_SEHK_e.pdf)。特殊价位表和历史回测需另行核对。
- Futu 的人民币币种为 `CNH`，沪深品种与资金均使用 `CNH`。
- [历史 K 线](https://openapi.futunn.com/futu-api-doc/quote/request-history-kline.html)受富途 7 天滚动额度限制。每个请求最多翻 50 页，遇到重复游标或超过页数上限会报错，请缩短区间后重试。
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
│   ├── session.py         # 行情与交易的本地会话状态通知
│   ├── data.py            # FutuLiveDataClient
│   ├── execution.py       # FutuLiveExecutionClient
│   ├── providers.py       # FutuInstrumentProvider
│   ├── parsing/           # 数据类型转换
│   └── _rust.pyi          # Rust 扩展类型存根
├── tests/python/          # 单元测试 + 假 OpenD 端到端测试
└── examples/
```

## 开发

从 0.7.0 到 1.0 的候选迭代、兼容性矩阵和待验证项见[验收清单](https://github.com/loadstarCN/futu-opend-nt/blob/v1.0.0rc1/docs/1.0-readiness.md)。适配器负责协议转换、数据映射与会话恢复。策略、仓位管理和风险预算由上层处理。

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
maturin develop --locked

# Rust 测试 / lint
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings

# Python 测试 / lint
python -m pytest tests/python tests/packaging -q
ruff check futu_opend_nt tests scripts examples
mypy futu_opend_nt scripts examples

# 从 proto 重新生成 Rust 类型（需要 protoc）
cargo build --features regenerate-protos
```
