# 公园声音观测系统（三台独立模拟站）

使用 Python 标准库实现的分布式采集、证据隔离与有序公告系统。它把题目中的不变量直接落实为进程、持久化状态和测试：

- 三个**独立 OS 进程** `A`、`B`、`C`，各有自己的持久化 outbox 和控制端口；
- 一个集合服务器进程，负责覆盖计划、接收幂等采样、隔离证据、临时状态和最终公告；
- 站点按整秒生成/提交整数分贝或明确空缺；
- 覆盖关系按自然分钟固定，服务下发的变更只能从**明确的未来分钟**生效；
- 任意秒只有在该分钟覆盖集合中的所有站都给出有效值或有效空缺后才能最终化；
- 一秒内任一站有值则取最大值，否则结论为“无值/空”；
- 每分钟只发布一次包含 60 秒结论的最终公告，并严格按分钟顺序连续输出；
- 前一分钟未确定时，后一分钟即使已经就绪也只能显示临时状态，不能抢先最终公告；
- 管理员可登记有界区间的隔离证据；隔离前已落盘但未送出的记录可经重传或可靠 outbox 快照采用，其余秒在有界等待/快照确认后记为有效空缺；
- 站点 outbox 原子落盘、幂等重传、指数退避（延迟有上限），进程被 `SIGKILL` 后重启会继续发送。

## 快速验证

需要 Python 3.11+，无需安装第三方依赖。

```bash
cd /workspace

# 运行全部 5 个真实多进程场景（自动启动 1 个 server + 3 个 station）
python3 -m park_sound.demo --case all

# 只运行题目示例的“待送 9 经重传获胜”分支
python3 -m park_sound.demo --case retransmit

# 运行完整自动化测试（15 个测试，包含真实子进程场景）
python3 -m unittest discover -s tests -v
```

也可以使用脚本或 Makefile：

```bash
./scripts/run_demo.sh all
make test
make demo
```

最近一次完整验证结果：

```text
Ran 16 tests in ~16s
OK
[demo] ALL CASES PASSED（autonomous/retransmit/no-pending/custody/restart）
```

## 题目示例对应的三个验证分支

`python -m park_sound.demo --case <case>` 会在 `/tmp/park-sound-*` 或 `--root` 指定目录保存全部日志、状态和公告 JSONL。

| 场景 | 复现的规则 | 关键断言 |
|---|---|---|
| `autonomous` | 三个站点进程内置整秒生成器，生成两个压缩分钟；覆盖在分钟 1 从 A,B 改为 B,C | 最终顺序 `[0,1]`，两份公告各含 60 秒 |
| `retransmit` | A、B 覆盖分钟 0；分钟 1 改为 B、C；A 的 `0:59=9` 已落盘未送，B `0:59=4`；登记隔离证据后恢复 A 上行 | 分钟 0 第 59 秒最终为 `9`，胜者 A；分钟 1 必须等分钟 0 后发布 |
| `no-pending` | A 在隔离区间没有第 59 秒事实；等待有界对账窗口 | A `0:59` 成为 `isolation_evidence` 空缺，该秒最终为 B 的 `4` |
| `custody` | A 仍离线，但管理员取得站点 durable outbox 导出并作为完整隔离证据登记 | 证据直接采用 A `0:59=9`，不依赖 A 重新联网；分钟 0 仍得 9 |
| `restart` | A 有 60 条 durable pending 时被 `SIGKILL`，用同一 state dir 重启 | 新进程自动重传全部记录，`0:59=99` 被采用 |

`retransmit` 场景产生的最终公告核心片段：

```json
{
  "minute": 0,
  "sequence": 1,
  "coverage_stations": ["A", "B"],
  "seconds": [
    {
      "second": 59,
      "state": "value",
      "value": 9,
      "winner": ["A"],
      "reports": [
        {"station": "A", "kind": "value", "db": 9, "source": "station", "record_id": "A:0:59"},
        {"station": "B", "kind": "value", "db": 4, "source": "station", "record_id": "B:0:59"}
      ]
    }
  ]
}
```

最终公告流位于：

```text
<root>/server/final-announcements.jsonl
<root>/server/interim-announcements.jsonl
<root>/server/final/minute-<minute>.json
<root>/server/interim/minute-<minute>.json
<root>/server/endpoint.json
<root>/A/station-state.json
<root>/A/control-endpoint.json
<root>/logs/server.log
<root>/logs/station-A.log
...
```

## 手动启动四个进程

下面使用固定端口和 `/tmp/park-manual` 状态目录。

### 1. 启动服务器

```bash
PYTHONPATH=/workspace python3 -m park_sound.server \
  --host 127.0.0.1 --port 8765 \
  --data-dir /tmp/park-manual/server \
  --initial-coverage A,B --initial-minute 0 \
  --isolation-wait-seconds 2
```

### 2. 分别启动三个独立站点进程

每个终端运行一个（也可以用三个后台进程）：

```bash
PYTHONPATH=/workspace python3 -m park_sound.station --id A \
  --server http://127.0.0.1:8765 \
  --state-dir /tmp/park-manual/A \
  --control-port 8801 \
  --generate --minutes 2 --second-delay 0.02

PYTHONPATH=/workspace python3 -m park_sound.station --id B \
  --server http://127.0.0.1:8765 \
  --state-dir /tmp/park-manual/B \
  --control-port 8802 \
  --generate --minutes 2 --second-delay 0.02

PYTHONPATH=/workspace python3 -m park_sound.station --id C \
  --server http://127.0.0.1:8765 \
  --state-dir /tmp/park-manual/C \
  --control-port 8803 \
  --generate --minutes 2 --second-delay 0.02
```

`--second-delay 1` 表示按真实整秒节奏生成；小于 1 是加速模拟。去掉 `--generate` 后，站点仍运行持久化发送器和本地控制 API，可由场景控制器提交采样。

### 3. 下发未来覆盖变更

服务器启动时已有分钟 0 的初始契约 `A,B`。在分钟 1 生效前下发：

```bash
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  schedule --effective-minute 1 --stations B,C \
  --note "minute 1 coverage rotates to B,C"
```

服务器会拒绝 `effective_minute <= current_minute` 的变更，保证它确实是“明确的未来分钟”。逻辑时钟可由：

```bash
python3 -m park_sound.admin clock --minute 1
```

推进；自动场景使用整数分钟序，不依赖真实墙钟。

### 4. 查看临时状态和最终公告

浏览器打开：

```text
http://127.0.0.1:8765/
```

命令行：

```bash
python3 -m park_sound.admin minutes
python3 -m park_sound.admin minutes --minute 0
python3 -m park_sound.admin announcements
python3 -m park_sound.admin announcements --minute 0
```

## 隔离证据流程

登记一个有界区间的隔离证据：

```bash
python3 -m park_sound.admin --server http://127.0.0.1:8765 isolate \
  --station A \
  --start-minute 0 --start-second 0 \
  --end-minute 0 --end-second 59 \
  --wait-seconds 2 \
  --reason "A is quarantined and cannot first-submit this interval"
```

语义：

1. 证据只影响指定站和指定闭区间；区间长度有上限，防止无界默认空缺。
2. 服务器已有该站该秒事实时继续采用，包括证据后到达的幂等重传。
3. 若证据携带完整的站点 outbox 导出（`pending_records` + `pending_complete=true`），其中落盘未送的值立即照实采用；导出未覆盖的其余秒立即记为证据空缺。
4. 若只有隔离证明，则进入有界对账等待；等待期间相关分钟保持 `pending`，不发布最终。
5. 到达截止时间仍无事实的槽位，由服务器写入带 `evidence_id` 和 `source=isolation_evidence` 的有效空缺。
6. 对账也可提前结束：

```bash
python3 -m park_sound.admin close-evidence EV-xxxxxxxxxxxx
```

从站点导出可靠待送快照：

```bash
curl -s http://127.0.0.1:8801/control/export-pending > /tmp/A-outbox.json
python3 -m park_sound.admin isolate --station A \
  --start-minute 0 --start-second 59 \
  --end-minute 0 --end-second 59 \
  --pending-file /tmp/A-outbox.json --pending-complete
```

## HTTP API

所有接口使用 JSON。

| 方法 | 路径 | 作用 |
|---|---|---|
| `GET` | `/health` | 服务健康、当前逻辑分钟、发布游标、已最终分钟 |
| `GET` | `/` | 60 格临时状态仪表盘 |
| `GET` | `/v1/schedule?station=A` | 覆盖指令历史；可按站过滤 |
| `POST` | `/v1/admin/schedule` | 追加未来分钟覆盖变更 |
| `POST` | `/v1/admin/clock` | 推进逻辑时钟 |
| `POST` | `/v1/records` | 站点批量幂等提交 `value`/`empty` |
| `POST` | `/v1/admin/isolation` | 登记隔离证据及可选 outbox 快照 |
| `POST` | `/v1/admin/reconcile/{id}/close` | 提前关闭对账 |
| `GET` | `/v1/evidence` | 证据和对账 case |
| `GET` | `/v1/minutes` | 所有已知分钟的 60 秒临时快照 |
| `GET` | `/v1/minutes/<m>` | 单个分钟状态 |
| `GET` | `/v1/announcements` | 已发布最终公告列表 |
| `GET` | `/v1/interim-announcements` | append-only 临时公告快照流 |
| `GET` | `/v1/announcements/<m>` | 单分钟最终公告 |

站点本地控制接口（不经过服务器）：

| 方法 | 路径 | 作用 |
|---|---|---|
| `GET` | `/control/health` | 站点控制进程健康 |
| `GET` | `/control/state` | outbox、链路、重试和服务覆盖视图 |
| `GET` | `/control/export-pending` | 导出全部 durable pending 记录 |
| `POST` | `/control/commit` | 模拟传感器提交一条或一批整秒事实 |
| `POST` | `/control/disconnect` | 模拟站点上行断开（本地 outbox 保留） |
| `POST` | `/control/connect` | 恢复上行并立即重试 |
| `POST` | `/control/shutdown` | 优雅停止站点进程 |

## 关键正确性设计

### 1. 覆盖契约按分钟不可变

覆盖指令是 append-only 的 `(effective_minute, stations[])`。解析分钟 `m` 时取 `effective_minute <= m` 的最新指令。分钟 0 永远解析到 `A,B`，即使分钟 1 已改成 `B,C`，或之后再次移除 A，也不会改写旧分钟要求。

### 2. 网络顺序无关

每条站点秒事实的确定性 ID 是 `station:minute:second`。服务器按坐标建立映射，不依赖到达顺序。批量重传使用同一 ID，服务器返回 `accepted` 或 `duplicate`；冲突事实会被拒绝而不是静默覆盖。

### 3. 最终化条件

对每个秒 `s`：

```text
required = coverage_for(minute)
facts    = 所有 required station 在 (minute, s) 的事实
missing  = required - facts
```

- `missing` 非空：该秒 `pending`，分钟不可最终化；
- 全部有事实且任一 `kind=value`：`value = max(db)`；
- 全部为显式/证据空缺：`state=empty, value=null`。

### 4. 顺序发布闸门

服务器只有一个 publisher 线程，维护 `publication_cursor`。每轮只检查游标分钟：

- 游标分钟未就绪：等待；即使分钟 `cursor+1` 已就绪也不发布；
- 游标分钟就绪：向 append-only `final-announcements.jsonl` 追加一次，写 `<minute>.json`，推进游标；
- 重启后重放 JSONL，恢复 `finals` 和游标，避免重复公告。

临时快照随时写入 `interim/minute-<m>.json` 并由仪表盘轮询，因此阻塞的旧分钟不会阻止新分钟采集和显示。

### 5. 隔离不是“立即把未知当缺失”

普通临时断联没有超时默认空缺：站点 outbox 和重启恢复负责补齐。只有管理员可靠隔离证据能证明某站在有界区间内不再做新的首次提交，系统才启动对账；等待现存重传/快照，截止或完整快照后才把仍缺失的槽位记为证据空缺。

### 6. 重传与恢复

站点每条采样先原子写入 `station-state.json`，状态为 `pending`，然后才发送。发送失败采用：

```text
delay = min(retry_cap, retry_base * 2^(failures-1))
```

默认上限 1 秒；成功 ACK 后标记 `acked`。进程重启加载所有 `pending` 记录并继续。服务器端幂等使至少一次重传安全。

## 目录

```text
park_sound/
  model.py            # 领域规则、覆盖解析、60 秒聚合、最终公告构造
  store.py            # 原子 JSON 与 JSONL 持久化
  protocol.py         # HTTP JSON 客户端/健康等待
  server.py           # 服务器进程、HTTP API、证据对账、顺序 publisher、仪表盘
  station.py          # 三个独立站点进程共用的代理实现、durable outbox、生成器/控制 API
  admin.py            # 管理员 CLI
  demo.py             # 多进程场景编排与题目示例验证
tests/
  test_core.py        # 纯规则测试
  test_server_runtime.py
  test_process_scenarios.py
scripts/
  run_demo.sh
docs/
  DESIGN.md           # 状态机和不变量说明
```
