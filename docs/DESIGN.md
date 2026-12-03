# 设计说明与不变量

## 进程视图

```text
+-------------------+      HTTP/JSON       +----------------------+
| station A process | --------------------> |                      |
| durable outbox    | <-- idempotent ACK -- |                      |
| control API       |                      | collection server    |
+-------------------+                      |  - coverage plan     |
+-------------------+      HTTP/JSON       |  - record store      |
| station B process | --------------------> |  - evidence/reconcile|
| durable outbox    | <-- idempotent ACK -- |  - publisher gate    |
| control API       |                      |  - interim/final sink|
+-------------------+                      |                      |
+-------------------+      HTTP/JSON       |                      |
| station C process | --------------------> |                      |
| durable outbox    | <-- idempotent ACK -- |                      |
| control API       |                      +----------+-----------+
+-------------------+                                 |
                                          final-announcements.jsonl
                                          final/minute-M.json
                                          interim/minute-M.json
                                          HTTP dashboard / API
```

三个站点是三个独立 OS 进程；服务器也是独立进程。管理员通过 `park_sound.admin` 或 HTTP API 操作服务器，场景脚本通过站点本地控制 API 注入传感器事实和链路故障。

## 时间与分钟

实现使用整数分钟序 `minute` 和 `second ∈ [0,59]`。自动场景把分钟 0/1 作为有界逻辑时间范围；手动真实节奏可使用 `--second-delay 1`，并可把 `--initial-minute` 设为 Unix 纪元分钟。

覆盖指令：

```python
{
  "id": "coverage-1-...",
  "effective_minute": 1,
  "stations": ["B", "C"],
  "issued_at": "...",
  "note": "..."
}
```

解析规则是：

```python
coverage(minute m) = latest directive with effective_minute <= m.stations
```

指令只追加、不修改。管理员接口还要求新指令的 `effective_minute > current_minute`，因此变更一定从明确未来分钟生效。

## 单秒状态机

每个 `(station, minute, second)` 的事实唯一 ID 为：

```text
station:minute:second
```

事实类型：

```text
value: {kind:"value", db:<int>}
empty: {kind:"empty", db:null}
```

服务器对每个秒计算：

```text
required = coverage(minute)
known    = {station: fact for station in required if fact exists}

if len(known) < len(required):
    second = PENDING(missing stations)
else:
    values = [fact.db for fact in known if fact.kind == value]
    if values:
        second = FINAL_VALUE(max(values), winners=max stations)
    else:
        second = FINAL_EMPTY
```

`PENDING` 不是“缺失结论”，只是尚未确定。只有 `FINAL_VALUE` 或 `FINAL_EMPTY` 才能进入分钟最终公告。

## 分钟发布状态机

```text
COLLECTING
   |  all 60 seconds resolved AND no unresolved blocker?
   v
READY
   |  cursor == this minute and publisher tick
   v
PUBLISHED_FINAL (append JSONL + write JSON, exactly once)
   |
   v
cursor += 1
```

发布器只有一个线程，并维护连续游标。若分钟 0 处于 `COLLECTING`，分钟 1 即使 `READY` 也不会被发布。服务器重启时重放 `final-announcements.jsonl`，恢复已发布分钟集合和游标。

临时公告不是另一条不可靠顺序流；它是 `/v1/minutes/<m>` 与 `interim/minute-<m>.json` 的当前快照，始终包含 60 个秒格和 missing 信息。

## 断联、重启与重传

站点提交路径：

```text
sensor event / control commit
        |
        v
atomic write station-state.json (delivery=pending)
        |
        v
HTTP batch POST /v1/records
        |        |
   transport error|        | HTTP 200 per-record results
        v        |        v
bounded exponential   mark accepted/duplicate as acked
backoff retry         persist acked
        |
        v
process restart loads all pending records and resumes
```

服务器记录写入是幂等的。重复 `accepted` 同一 ID 返回 `duplicate`；同一 ID 出现不同事实返回 `conflict`。因此重传、网络乱序和进程重启不会产生重复分贝或覆盖旧事实。

退避延迟有上限：

```text
delay = min(retry_cap, retry_base * 2^(failures - 1))
```

默认 `retry_base=0.05s`、`retry_cap=1.0s`，适合快速测试；命令行可调。

## 隔离证据与“等待现存事实”

证据对象包含：

```text
evidence_id
station_id
interval {start_minute,start_second,end_minute,end_second}
reason
registered_at
wait_seconds
pending_complete
pending_record_ids
content_sha256
```

区间必须闭合、秒合法且总跨度有上限。

处理规则：

1. 证据登记后，服务器为该站该区间创建 reconciliation case。
2. 已存在或之后通过重传到达的该站事实照常参与聚合。
3. 若证据附带完整 durable outbox 导出（`pending_complete=true`），其中记录作为 `custody_evidence` 立即采用；快照未覆盖的区间槽位立即写入 `isolation_evidence` 空事实。
4. 若无完整快照，case 在 `wait_seconds` 内保持 `waiting`。受影响分钟的缺失秒保持 `PENDING`，发布器不能最终化。
5. 截止时仍缺失的槽位写入带证据 ID 的有效空缺；case 关闭，分钟才可进入最终发布。
6. 管理员也可提前关闭 case。

这区分了三种“空”：

- 站点明确报告的 `empty`；
- 隔离证据 + 有界对账后推断的 `isolation_evidence` 空；
- 尚未确定的 `pending`，绝不能提前发布为缺失。

## 活动用声许可（额度预留与公告核销）

许可业务与采集侧共用一个 `ServerRuntime` 锁和 `server-state.json`，不另起进程。
纯规则在 `park_sound/permit.py`，服务事务在 `ServerRuntime` 的
`accounts/permits` 段，完整 HTTP 契约见 `docs/PERMIT_API.md`。

### 状态对象

```text
accounts[account_id] = {account_id, quota(非负整数), deducted(实扣),
                         registered_at, content_sha256}
permits[permit_id]   = {permit_id, start_minute, end_minute(半开),
                         threshold_db, account_ids(排序), content_sha256,
                         created_at, cancel: null | cancel_record,
                         minutes: { "<m>": {minute, state: pending|settled|released,
                                             charges[], deductions_by_account, ...} }}
charge_ledger[]      = {charge_id=charge:<pid>:<m>:<ss>, permit_id, minute, second,
                         account_id, units=1, db, threshold_db, announcement_sequence}
permit-events.jsonl  = account_registered / permit_applied / permit_cancelled / minute_settled 审计流
```

### 时间闸门与唯一性

```text
K = max(current_minute, max(finals) or current_minute)
apply 要求 start_minute > current_minute 且 start_minute > last_announced_minute
cancel effective_minute = K + 1
```

申请时对所有许可的当前绑定区间 `[start, permit_live_end)` 做半开相交检查；
`permit_live_end = min(end, cancel.effective_minute)`（未取消即 `end`）。取消释放
尾部后，被释放的分钟不再参与重叠判断，因此新许可最早可在 `K+1`（= 取消生效点）
开始。

### 批准：全局预留可行性

每个 `pending` 分钟是一个需求项 `(60, permit.account_ids)`（实现中按许可聚合为
`60 * pending_count`，与逐分钟等价）；账户容量为 `quota - deducted`。用 Dinic
最大流判断饱和：

```text
source -> demand(60*n) -> account(允许集合) -> sink(cap=quota-deducted)
```

新许可与全部已有未结许可（含已取消许可保留的待结分钟）在同一次求解中；已有预留
没有持久化固定分摊，所以换账户总是被允许。

### 结算：确定性字典序贪心 + 可行性保持

最终公告在 `_publish_next_locked` 内落 JSONL、入 `finals` 后，于同一次
`_persist_locked` 前调用 `_settle_due_permits_locked`；任何业务/查询入口进入时还会
调用 `_sync_settlements_locked` 补齐。对一个到期分钟：

```text
charge_rows = [s for s in announcement.seconds
               if s.state == "value" and s.value >= threshold]  # 按秒序
for each charge row:
    for account in sorted(permit.account_ids):        # 字典序
        trial 该账户 +1 实扣
        remaining = 本分钟剩余收费秒数（不含当前）
        other     = 所有其他 pending 分钟，每项 60
        if max_flow(remaining + other, quota - committed) 可行:
            选定该账户；committed += 1；break
写 settled、account.deducted += 1、ledger 追加确定性 charge_id
```

`deducted` 只增；分钟结算后其 60 需求消失，剩余预留自然释放。取消置 `released` 的
分钟即使公告后到也跳过。

### 恢复与并发

- 构造时 `_replay_final_log` 恢复 `finals`/游标，随后 `_settle_due_permits_locked`
  对“公告已在、结算未落”的分钟补结并落盘；已结分钟按状态跳过，charge_id 去重。
- 所有 HTTP 处理器与发布线程都经同一把 `RLock`；`ThreadingHTTPServer` 的并发请求
  被串行化为完整事务序列。账户/许可的同号同内容重放在锁内先查既有对象，返回原
  对象（200）；改内容返回 409。

## 巡查复核（校准单、校准后告警、领取与交回）

巡查业务在 `park_sound/patrol.py` 的 `PatrolService` 中实现，由 `ServerRuntime`
在同一把锁内驱动，状态单独持久化为 `patrol-state.json` + `patrol-events.jsonl`。
它只读取不可变的最终公告 `finals`，因此：校准**不改写原公告**，也不进入许可核销
所用的任何数值；许可结算与采集语义完全不变。

### 派生秒与证据版本

最终公告每发布一个分钟，发布事务在同一次锁内调用
`on_minutes_announced([minute])` 物化该分钟 60 个巡查秒。对每个秒：

```text
对每份覆盖站报告（kind=value）:
  adjusted[station] = 原 db + correction(station, minute)
  correction = 覆盖该站该分钟、status=active 的最近登记（sequence 最大）修正量
  空缺（kind=empty）不参与，任何修正都不会把空缺变成值
若 adjusted 非空:
  value    = max(adjusted.values())
  stations = 全部取得该最大值的站（保留并列）
  alert    = value >= 70
否则: 无值、不告警
```

每个派生秒保存指纹 `sha256(alert,value,stations)` 与单调 `version`：指纹变化时
`version += 1`。校准登记/撤回只重算其分钟区间内的秒；新公告只重算新分钟。

### 告警片段与待复核

查询区间必须全部落在已公告秒上，否则 409。区间内的连续告警秒（可跨分钟边界）合并
为半开秒段片段；片段内逐秒给出校准后值、最大站集合和各站校准值。一个告警秒是
“待复核”，当且仅当不存在任何引用它且 `lapsed_at is null` 的完成记录。

### 领取与交回

- 领取校验区间内每一秒“已公告 + 当前告警 + 仍待复核”，逐秒快照 `(version,value,
  stations)`；不同单号允许覆盖重叠秒，领取本身不改变待复核状态。
- 交回逐秒判定：当前版本等于快照版本（等价于自领取起告警标志、值、最大站集合都未
  变）且仍待复核才计完成，写入 completion；否则按 `no_longer_alert` /
  `evidence_changed` / `already_completed` 归入未计入。计入与未计入都合并成半开秒段
  返回，首次结果冻结在 `first_return`，原领取内容保留在 `snapshot`。
- 重算中一旦某秒指纹变化，该秒所有未失效 completion 立即标记 `lapsed`。即使之后指纹
  还原（值与最大站变回原样），`lapsed` 也不清除——必须重新领取并交回。相邻秒的告警
  边界移动若不改变本秒指纹，本秒 completion 不受影响。

### 幂等、并发与恢复

- 校准单与领取单都保存 `content_sha256`：同号同内容重放走原对象（HTTP 200），同号
  改内容 409；撤回与交回以首次结果为准，重复调用原样返回，适合断线重发。
- 所有入口与发布线程共用 `ServerRuntime` 的 RLock，公告发布与巡查物化在同一事务内，
  并发操作等价于某个完整顺序的串行执行。
- 重启时最终公告从 JSONL 重放，巡查状态从 `patrol-state.json` 整体载入（版本号、
  lapsed 标记、首次交回均保留），可继续未完成的巡查并查阅历史回执。

## 失败场景映射

| 故障 | 实现/验证 |
|---|---|
| 不同站网络顺序不同 | 按 `(minute,second,station)` 映射聚合，单元测试覆盖 |
| A、B 覆盖分钟 0，B、C 覆盖分钟 1 | `retransmit`/`autonomous` 断言两份 coverage |
| A 临时断联 | 站点 `link_up=false`，outbox 保留，恢复后重传 |
| A 进程重启 | `restart` 用 SIGKILL 后同 state dir 重启，60 条记录恢复 |
| A 隔离且本地有未送 9 | `retransmit` 走恢复重传；`custody` 走可靠导出证据 |
| A 隔离且无第 59 秒事实 | `no-pending` 等待截止后记空，得到 B=4 |
| 分钟 1 先集齐 | 发布顺序断言 `[0,1]`，且阻塞期间公告列表为空 |
| 服务器重启 | 最终 JSONL 重放和游标恢复（持久化设计） |
| 重复重传 | 确定性 record ID + `accepted/duplicate` |

## 测试入口

```bash
python3 -m unittest discover -s tests -v
python3 -m park_sound.demo --case all
python3 -m park_sound.demo --case permit
python3 -m unittest tests.test_patrol -v
```

进程测试会在临时目录中启动真实子进程，并通过实际 HTTP 控制面和数据面验证，而不是只调用内存函数。许可业务另有：

- `tests/test_permit_rules.py`：最大流可行性、字典序贪心定账、阈值边界、请求规范化；
- `tests/test_permit_business.py`：`ServerRuntime` 事务规则与进程内真实 HTTP 服务（含并发、重启补结）；
- `tests/test_permit_process.py` + `demo --case permit`：真实 server 子进程完成登记/申请/核销/取消/重启，断言 `acct-a=10, acct-b=121, total=131` 且重启不双扣。
