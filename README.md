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
- 站点 outbox 原子落盘、幂等重传、指数退避（延迟有上限），进程被 `SIGKILL` 后重启会继续发送；
- **活动用声许可**：管理员以唯一账户号登记非负赞助额度；许可以唯一许可号、半开整数分钟时段、整数分贝阈值和一组已登记账户申请；批准前对新许可与全部已有未结许可的 60 单位/分钟预留做全局最大流可行性校验（未结预留可换账户，已核销扣款不可换）；最终公告可读后按阈值逐秒核销，收费秒按账户号字典序、以“仍能保足本分钟剩余收费秒和所有其他待结分钟”的首个账户定账；取消按 `max(逻辑分钟, 最后公告分钟)+1` 释放尾部；幂等重送、重复取消、并发串行化与进程重启不重不漏。详见 [docs/PERMIT_API.md](docs/PERMIT_API.md)。

## 快速验证

需要 Python 3.11+，无需安装第三方依赖。

```bash
cd /workspace

# 运行全部 6 个真实多进程场景（自动启动 1 个 server + 3 个 station，
# 另含仅 server 的活动许可端到端/重启场景）
python3 -m park_sound.demo --case all

# 只运行题目示例的“待送 9 经重传获胜”分支
python3 -m park_sound.demo --case retransmit

# 只运行活动用声许可场景（额度/定账/取消/重启）
python3 -m park_sound.demo --case permit

# 只运行现场试音场景（两个独立控制台、断网试音、上报、交回、重启）
python3 -m park_sound.demo --case trial

# 运行完整自动化测试（102 个测试，包含真实子进程场景、许可业务、巡查业务与试音业务）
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
Ran 102 tests in ~38s
OK
[demo] ALL CASES PASSED（autonomous/retransmit/no-pending/custody/restart/permit/trial）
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

### 5. 分别启动两个独立的模拟控制台（试音）

每个终端一个；各自拥有独立状态目录、控制端口和可独立推进的测试时钟：

```bash
PYTHONPATH=/workspace python3 -m park_sound.console --console-id L1 \
  --server http://127.0.0.1:8765 \
  --state-dir /tmp/park-manual/consoles/L1 \
  --control-port 8901 --initial-test-clock 0

PYTHONPATH=/workspace python3 -m park_sound.console --console-id L2 \
  --server http://127.0.0.1:8765 \
  --state-dir /tmp/park-manual/consoles/L2 \
  --control-port 8902 --initial-test-clock 0
```

`POST /control/disconnect` / `connect` 模拟断联与恢复，`POST /control/clock` 独立推进
公园分钟，`POST /control/trial` 做一次离线试音，`POST /control/return` 本地交回。
写入各自 `<state-dir>/console-state.json`，重启后授权、操作号回执、试音记录和测试
时钟都保留。完整说明见 [docs/TRIAL_API.md](docs/TRIAL_API.md)。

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
| `POST` | `/v1/admin/accounts` | 登记赞助账户非负额度（同号同内容幂等，改内容 409） |
| `GET` | `/v1/accounts` | 全部账户额度/实扣/可用与按许可分列 |
| `GET` | `/v1/accounts/<account_id>` | 单账户实扣明细与逐收费台账 |
| `POST` | `/v1/admin/permits` | 申请活动许可（时间闸门、唯一活动、全局预留校验；同号同内容幂等） |
| `GET` | `/v1/permits` | 全部许可状态摘要 |
| `GET` | `/v1/permits/<permit_id>` | 许可详情：待结/已结/释放分钟与按账户分列扣款 |
| `POST` | `/v1/admin/permits/<permit_id>/cancel` | 取消许可（cutoff=max(逻辑分钟,最后公告分钟)+1；重复取消幂等） |
| `POST` | `/v1/patrol/calibrations` | 登记巡查校准单（同号同内容幂等，改内容 409；区间分钟须已公告） |
| `POST` | `/v1/patrol/calibrations/<id>/withdraw` | 撤回校准单（重复撤回返回首次结果） |
| `GET` | `/v1/patrol/calibrations`、`/v1/patrol/calibrations/<id>` | 校准单列表/回执 |
| `POST`/`GET` | `/v1/patrol/alerts` | 半开区间内的告警片段、每秒校准后值与最大站、待复核秒段 |
| `POST` | `/v1/patrol/claims` | 领取连续待复核告警秒段（允许重叠；同号同内容幂等，改内容 409） |
| `POST` | `/v1/patrol/claims/<id>/return` | 交回领取单，返回计入/未计入秒段（重复交回返回首次结果） |
| `GET` | `/v1/patrol/claims`、`/v1/patrol/claims/<id>` | 领取单列表/回执（含原领取内容与首次交回结果） |
| `POST` | `/v1/admin/trials/allocations` | 为已有许可一次性设定试音总次数（同号同值幂等，改值 409） |
| `GET` | `/v1/trials/allocations`、`/v1/trials/allocations/{permit_id}` | 试音总次数、已确认使用、保留、仍可发放，以及逐授权视图 |
| `POST` | `/v1/trials/grants` | 工作人员凭唯一申请号在当前逻辑分钟向指定控制台发放若干次（同号同内容返回原授权） |
| `GET` | `/v1/trials/grants`、`/v1/trials/grants/{request_id}` | 授权列表/回执（控制台、有效分钟、交回状态） |
| `POST` | `/v1/trials/reports` | 控制台联网上报已用次数（重复/延迟/乱序安全，已确认用量不回退） |
| `POST` | `/v1/trials/returns` | 确认交回：把未上报已用计入、只释放确实未用部分，重复交回冻结首次结果 |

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

模拟控制台本地控制接口（独立进程，断网可用）：

| 方法 | 路径 | 作用 |
|---|---|---|
| `GET` | `/control/health`、`/control/state`、`/control/export` | 健康、本地授权/试音/操作号与公园分钟视图、完整持久状态导出 |
| `POST` | `/control/clock` | 独立推进控制台测试时钟（只增不减、重启不倒退） |
| `POST` | `/control/authorization` | 采用服务器发放结果；已交回/用尽的旧授权投递不会恢复使用权 |
| `POST` | `/control/fetch` | 从服务器按申请号拉取并采用授权（迟到消息的正常路径） |
| `POST` | `/control/trial` | 按授权试音：持久记录一次模拟播放，`operation_id` 唯一；同号同内容重送回原回执，改内容 409 |
| `POST` | `/control/return` | 本地交回：立即停止使用；重复交回返回首次结果；联网时顺带确认服务器 |
| `POST` | `/control/report` | 上报本地已用与未确认交回（失败可重试，服务端 `max` 归并） |
| `POST` | `/control/disconnect`、`/control/connect`、`/control/poll` | 模拟上行断开/恢复、主动刷新公园分钟 |
| `POST` | `/control/shutdown` | 优雅停止控制台进程 |

## 活动用声许可（赞助额度与核销）

在采集与最终公告之上新增的业务，完整接口契约、错误码与定账算法见
[docs/PERMIT_API.md](docs/PERMIT_API.md)。最简流程（逻辑分钟与公告分钟均为 0 时，
许可起点必须 ≥ 1；下例用 10）：

```bash
# 1) 管理员登记两个赞助账户的非负额度
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  account-register --account-id sponsor-a --quota 60
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  account-register --account-id sponsor-b --quota 200

# 2) 活动前申请许可：半开时段 [10,12)、阈值 60 dB、可出资账户集合
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  permit-apply --permit-id PERMIT-DEMO-1 \
  --start-minute 10 --end-minute 12 --threshold-db 60 \
  --accounts sponsor-a,sponsor-b

# 3) 照常采集；分钟 10/11 的最终公告发布后自动按阈值逐秒核销
python3 -m park_sound.admin --server http://127.0.0.1:8765 permits --permit-id PERMIT-DEMO-1
python3 -m park_sound.admin --server http://127.0.0.1:8765 accounts --account-id sponsor-a

# 4) 需要提前结束时取消（从 max(逻辑分钟, 最后公告分钟)+1 起释放尾部）
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  permit-cancel PERMIT-DEMO-1 --reason weather
```

核心规则落点：

- **批准即全局预留校验**：每个待结许可分钟预留 60 单位；在各账户 `quota - 已实扣`
  容量内，新许可与全部已有未结许可的预留必须能用最大流同时满足。已有许可的未结
  预留每次申请都重新求解、可换账户，不会被最初方案卡死；已核销扣款固定不可换。
- **核销只认最终公告**：`value >= threshold_db` 的秒各扣 1，空缺/低于阈值不扣；
  收费秒按秒序、账户号字典序逐个选择“试定账后仍能为本分钟剩余收费秒和所有其他
  待结分钟保足出资”的首个账户；分钟核销后只留实扣，预留释放。
- **时间与取消**：申请起点严格晚于当前逻辑分钟和最后已公告分钟；取消生效点为两者
  较晚者的下一分钟，尾部释放、生效前分钟即使公告未到也照结；重复取消冻结原结果。
- **幂等与持久化**：登记/申请同号同内容重送返回原对象，改内容重用编号 409；结算以
  `(许可号, 分钟)` 幂等并随 `server-state.json` 原子落盘，公告 JSONL 重放 + 启动
  补结保证重启不漏不重；所有操作在同一把锁上串行，并发结果对应完整先后顺序。
- 可运行验证：`python3 -m unittest tests.test_permit_rules tests.test_permit_business tests.test_permit_process -v`
  与 `python3 -m park_sound.demo --case permit`。

## 巡查复核（校准单、校准后告警、领取与交回）

在最终公告之上增加的巡查业务，是公告的**只读派生模型**：校准只服务巡查，不改原
公告，也不参与活动许可结算。完整接口契约见 [docs/PATROL_API.md](docs/PATROL_API.md)。

最简流程（分钟 0、1 已最终公告且存在 ≥70 dB 的告警秒）：

```bash
# 1) 查询告警片段、每秒校准后值/最大站、仍待复核秒段（半开区间，秒端点可精确到秒）
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  alerts --start-minute 0 --start-second 58 --end-minute 1 --end-second 2

# 2) 校准员登记校准单（区间内分钟必须已全部最终公告）；同号同内容重放返回原回执
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  calibration-register --calibration-id CAL-1 --station A \
  --start-minute 0 --end-minute 2 --correction-db -3
python3 -m park_sound.admin --server http://127.0.0.1:8765 calibration-withdraw CAL-1

# 3) 巡查员领取一段连续待复核告警时间（允许与其他单号重叠）
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  claim --claim-id JOB-77 --start-minute 0 --start-second 58 \
  --end-minute 1 --end-second 2

# 4) 现场复核后交回：返回实际计入/未计入的秒段；重复交回永远返回首次结果
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  claim-return JOB-77 --inspector ranger-li
python3 -m park_sound.admin --server http://127.0.0.1:8765 claim-show JOB-77
```

核心规则落点：

- **校准不改公告**：有值读数加“覆盖该站该分钟且仍有效的最近登记单”修正量，无单用
  原值；空缺仍为空缺。每秒在覆盖站校准后读数中取最大值并保留全部并列最大站，
  ≥70 dB 的连续秒为告警，可跨分钟。
- **领取只领现存工作**：领取区间每一秒在领取当时都必须已公告、告警且仍待复核；
  不同单号允许领取重叠时间。
- **交回按证据版本计数**：领取时快照每秒证据版本；只有自领取起始终告警、值与最大
  站集合始终相同且仍待复核的秒才计完成，其余秒按 `no_longer_alert` /
  `evidence_changed` / `already_completed` 给出原因并以秒段返回。
- **完成失效不可复活**：已完成秒一旦不告警或证据变化即失去覆盖；之后即使还原成原
  值和原最大站集合也要再复核。仅告警边界移动、本秒证据未变时完成保持有效。
- **幂等与持久化**：校准单/领取单同号同内容重放返回原对象（200），改内容重用编号
  返回 409；重复撤回/交回冻结首次结果，原领取内容与首次交回永久可查；状态原子写入
  `patrol-state.json` 并有 `patrol-events.jsonl` 审计流，重启后继续巡查、回执不丢。
- 可运行验证：`python3 -m unittest tests.test_patrol -v`（25 个测试，含真实 HTTP 面
  与重启恢复）。

## 现场试音（可断网控制台、离线授权与精确次数）

现场活动期间，工作人员用**独立模拟控制台进程**做短促试音。试音次数是独立预算，
与赞助额度、公告核销完全不共享计数；管理员为已有用声许可一次性设定非负整数总次数，
工作人员凭唯一申请号把其中若干次领到一个指定控制台。完整接口契约、错误码与计数
不变量见 [docs/TRIAL_API.md](docs/TRIAL_API.md)。

```bash
# 0) 先有活动许可（见上一节）；假设 PERMIT-EVENT-A 覆盖分钟 [2,8)
# 1) 管理员一次性设定试音总次数（同许可同值幂等，改值 409）
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  trial-allocate --permit-id PERMIT-EVENT-A --total 8

# 2) 把服务逻辑分钟推到许可时段内的 2，再向控制台 L1 领取 3 次
python3 -m park_sound.admin --server http://127.0.0.1:8765 clock --minute 2
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  trial-grant --request-id REQ-A --permit-id PERMIT-EVENT-A --console L1 --count 3

# 3) 启动两个可分别运行、断联、重启的模拟控制台（各自独立端口/状态目录）
PYTHONPATH=/workspace python3 -m park_sound.console --console-id L1 \
  --server http://127.0.0.1:8765 --state-dir /tmp/park/L1 --control-port 8901
PYTHONPATH=/workspace python3 -m park_sound.console --console-id L2 \
  --server http://127.0.0.1:8765 --state-dir /tmp/park/L2 --control-port 8902

# 4) 控制台拉取授权（也可由 POST /control/authorization 收到投递）
curl -s http://127.0.0.1:8901/control/fetch -H 'Content-Type: application/json' \
  -d '{"request_id":"REQ-A"}'

# 5) 断网后照常试音：试音号唯一，同号同内容重送返回原回执
curl -s http://127.0.0.1:8901/control/disconnect -H 'Content-Type: application/json' -d '{}'
curl -s http://127.0.0.1:8901/control/trial -H 'Content-Type: application/json' \
  -d '{"operation_id":"OP-A1","request_id":"REQ-A","level_db":62}'
curl -s http://127.0.0.1:8901/control/trial -H 'Content-Type: application/json' \
  -d '{"operation_id":"OP-A1","request_id":"REQ-A","level_db":62}'   # 原回执

# 6) 断联时用控制台测试时钟独立推进公园分钟（只增不减、重启不倒退）
curl -s http://127.0.0.1:8901/control/clock -H 'Content-Type: application/json' -d '{"minute":3}'

# 7) 联网上报已用，然后交回；交回前未上报的已用也可结算
curl -s http://127.0.0.1:8901/control/connect -H 'Content-Type: application/json' -d '{}'
curl -s http://127.0.0.1:8901/control/report -H 'Content-Type: application/json' -d '{}'
curl -s http://127.0.0.1:8901/control/return -H 'Content-Type: application/json' \
  -d '{"request_id":"REQ-A"}'

# 8) 管理查询：总次数、已确认使用、保留、仍可发放、逐授权控制台/有效分钟/交回
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  trial-allocation --permit-id PERMIT-EVENT-A
```

核心规则落点：

- **只在有效分钟发放**：领取要求服务的当前逻辑分钟落在许可仍绑定的半开时段内；
  每份授权的唯一有效分钟就是当时分钟，且只对指定控制台可用。
- **过期/断联仍保留**：服务器为已发放且未确认交回的授权保留可能用掉的次数，
  即使授权已过期或控制台一直断联；交回时只把确实未用的部分释放回本场活动。
- **一次试音 = 一条持久模拟播放**：`operation_id` 在本控制台唯一；同号同内容成功
  重送返回原回执（包括次数已用尽的离线重送），同号改内容 409。
- **交回即停用**：控制台本地交回后立即拒绝新试音；重复交回返回第一份回执；
  过期后也能交回并结清。
- **迟到消息不能复活**：交回后的旧授权不能再试音，服务端同申请号重送只返回原授权。
- **上报/交回可重复、延迟、乱序**：已确认用量只增不减（`max` 归并，回退 409），
  交回只释放一次；交回消息携带的未上报已用也计入已确认用量。
- **重启一致**：服务器与两个控制台都以原子 JSON 落盘各自状态，重启后计数、回执、
  测试时钟与交回状态都不丢；已确认用量不回退。
- **独立预算**：试音计数不触碰任何赞助账户、许可分钟核销或收费台账。
- 可运行验证：`python3 -m unittest tests.test_trial tests.test_trial_process -v`
  与 `python3 -m park_sound.demo --case trial`。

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
  model.py            # 领域规则、覆盖解析、60 秒聚合、最终公告构造、协议错误
  permit.py           # 活动许可：额度校验、最大流预留可行性、字典序确定性定账
  patrol.py           # 巡查：校准修正、校准后告警派生、证据版本、领取/交回与失效
  store.py            # 原子 JSON 与 JSONL 持久化
  protocol.py         # HTTP JSON 客户端/健康等待
  server.py           # 服务器进程、HTTP API、证据对账、顺序 publisher、许可业务、巡查业务、仪表盘
  station.py          # 三个独立站点进程共用的代理实现、durable outbox、生成器/控制 API
  console.py          # 独立模拟控制台进程（离线授权、试音、交回、测试时钟）
  trial.py            # 试音计数规则、授权/发放校验与视图
  admin.py            # 管理员 CLI（含 account-register/permit-apply/permits/permit-cancel、试音与巡查命令）
  demo.py             # 多进程场景编排与题目示例验证（含 permit/trial 场景）
tests/
  test_core.py        # 采集/聚合纯规则测试
  test_permit_rules.py    # 许可预留可行性与定账纯规则测试
  test_permit_business.py # 许可服务事务 + 真实 HTTP 面测试
  test_permit_process.py  # 许可真实子进程/重启场景测试
  test_patrol.py          # 巡查校准/告警/领取交回/失效/重启 + 真实 HTTP 面测试
  test_trial.py           # 试音计数/发放/断网试音/上报/交回/重启 + 真实 HTTP 面测试
  test_trial_process.py   # 试音真实子进程场景（1 server + 2 console + 重启）
  test_server_runtime.py
  test_process_scenarios.py
scripts/
  run_demo.sh
docs/
  DESIGN.md           # 状态机和不变量说明
  PERMIT_API.md       # 活动用声许可接口用法、规则与错误码
  PATROL_API.md       # 巡查接口用法、规则与错误码
  TRIAL_API.md        # 现场试音接口、计数不变量、断网语义与 CLI
```
