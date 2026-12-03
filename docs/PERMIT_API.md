# 活动用声许可（赞助额度与按分钟核销）

在既有“采集 → 证据隔离 → 有序最终公告”服务上增加的活动用声许可业务。
所有接口仍为 JSON over HTTP，与原有采集/公告接口共用同一个服务进程、同一把
串行化锁和同一份持久化状态；原有接口与语义保持不变。

- 领域规则实现：`park_sound/permit.py`（校验、最大流可行性、确定性定账）
- 服务端事务与路由：`park_sound/server.py`（`ServerRuntime` 的 accounts/permits 段）
- 管理 CLI：`python -m park_sound.admin ...`
- 测试：`tests/test_permit_rules.py`、`tests/test_permit_business.py`、`tests/test_permit_process.py`
- 可运行多进程场景：`python -m park_sound.demo --case permit`

## 1. 概念与不变量

| 概念 | 说明 |
|---|---|
| 账户号 `account_id` | 唯一字符串编号，字典序用于定账；可含字母、数字、`._:-` 与 Unicode，长度 ≤ 128，不能含 `/` 或控制字符 |
| 额度 `quota` | 管理员登记的**非负整数**总额度；同号同内容重送返回原对象，改额度重号返回 409 |
| 实扣 `deducted` | 已按最终公告核销的收费秒数（每收费秒 1 单位），只增不改、不可换账户 |
| 许可号 `permit_id` | 唯一字符串编号；同号同内容重送返回原许可，改内容重号返回 409 |
| 时段 `[start_minute, end_minute)` | 整数分钟的**半开**区间，覆盖分钟 `start … end-1`，跨度 ≤ 30 天 |
| 阈值 `threshold_db` | 整数分贝阈值（−1000..1000）；最终公告该秒结论为 `value` 且 `value >= threshold_db` 才收费 |
| 可出资账户 `account_ids` | 申请时必须全部已登记的账户集合（顺序无关，规范化为字典序） |
| 待结分钟 | 许可时段内尚未拿到最终公告核销、也未被取消释放的分钟；每个必须能预留 **60** 单位（每分钟 60 秒的最坏情况） |
| 已结分钟 | 已读到该分钟最终公告并完成定账核销的分钟；只留下实扣，60 单位预留的剩余部分自动释放 |
| 释放分钟 | 取消生效分钟及以后的时段；即使之后公告到达也不再向该许可计费 |

### 时间闸门

服务有两个单调时钟：

- `current_minute`：管理员通过 `/v1/admin/clock` 推进的逻辑分钟；
- `last_announced_minute`：已可读最终公告的最大分钟（发布严格连续，重启后从
  `final-announcements.jsonl` 重放恢复）。

新许可的 `start_minute` 必须**严格晚于两者**：

```text
start_minute > current_minute
start_minute > last_announced_minute   # 尚无公告时只约束 current_minute
```

因此最早可申请起点为 `max(current_minute, last_announced_minute) + 1`。

### 同一时间只有一个有效活动许可

新许可的绑定区间（取消后为 `[start, cancel_effective_minute)`）不得与任何已有
许可的当前绑定区间在任一分钟相交（半开区间判定）。相邻端点
`[2,5)` 与 `[5,6)` 不算重叠。取消释放尾部后，该尾部分钟立即可以被新许可使用
（新许可起点恰好满足时间闸门）。

### 批准时的全局预留可行性

批准不是只看新许可自己，而是对**所有**许可的全部待结分钟做一次全局整数分配：

```text
每个待结分钟需求 60 单位，只能分给该许可的 account_ids；
每个账户可用容量 = quota[account] - deducted[account]
                （已核销扣款是固定的，不参与重新分配）
```

存在整数分配（二分图 b-匹配 / 最大流，见 `permit.reservation_feasible`）才批准，
否则返回 `409 INSUFFICIENT_RESERVATION`。

关键点：系统**不持久化僵化的初始分摊方案**。每次申请都把新许可与全部已有未结
许可的预留放在一起重新求解，因此“已有许可的未结预留可以换账户”——只要改换尚未
核销的出资账户能腾出额度，就不会因最初方案而拒绝申请。已经核销的扣款不参与、
也不能换账户。

### 按最终公告逐分钟确定性定账

某分钟最终公告一旦可读（发布钩子内、与公告同一把锁、同一次原子状态落盘；或在
重启重放/任何业务查询入口的同步扫描中），立即结算该分钟：

1. 取公告 `seconds` 中 `state == "value"` 且 `value >= threshold_db` 的秒，按秒
   序排列；每个收费秒记 1 单位。`empty`、证据空缺、低于阈值的 `value` 不收费。
2. 对收费秒逐个定账。候选账户按 `account_ids` 字典序遍历；对每个候选做一次试分配，
   并用最大流检验：试扣该单位后，是否仍能为
   - 本分钟剩余收费秒（真实数量，不是 60），以及
   - 所有其他待结许可分钟（每个 60）

   在 `quota - 已扣 - 本分钟已试定账` 的容量下保留足额出资。选择**第一个**可行
   账户。
3. 全部收费秒定账后，本分钟写为 `settled`，账户 `deducted` 增加实扣，写入
   `charge_ledger` 与分钟级 `deductions_by_account`；该分钟的 60 预留不再占用。
   临时（未最终化）状态完全不影响额度。

该贪心在“批准时全局可行 + 每次选择保持可行”的不变量下必然找到账户；确定性使
并发/重试/重启结果一致。

### 取消语义

```text
K = max(current_minute, last_announced_minute)
cancel_effective_minute = K + 1
```

- 许可中 `minute >= cancel_effective_minute` 的待结分钟置为 `released`，其时段
  与预留释放；这些分钟之后即使最终公告到达也不结算。
- `minute < cancel_effective_minute` 的许可分钟仍按公告结算，**即使公告尚未到达**
  （例如逻辑时钟已走到 K 而公告滞后）；它们在公告发布/重放时由同一结算扫描处理。
- 重复取消返回首次取消的原结果，冻结 `effective_minute` 与释放集合，不会扩大或
  恢复原时段。
- 取消一个不存在的许可返回 404。

### 并发、顺序与重启

- HTTP 服务是 `ThreadingHTTPServer`，但 `ServerRuntime` 的所有状态变更都在同一把
  可重入锁内；公告发布线程、HTTP 处理器、CLI/测试客户端看到的每个业务操作都是
  一个完整的串行化事务，对应某个完整的先后顺序。
- 公告落 `final-announcements.jsonl` 是外部可读边界；发布路径在同一锁内完成许可
  结算并随 `server-state.json` 原子替换落盘。业务查询/申请入口还会先执行一次
  “补齐所有可读公告的结算”扫描。
- 结算以 `(permit_id, minute)` 为幂等键，每条收费有确定性 `charge_id =
  charge:<permit_id>:<minute>:<second>`；重启后重放最终公告与 `server-state.json`，
  已结分钟跳过、漏结分钟补齐，不会漏算或双扣。
- 业务事件审计流：`<data-dir>/permit-events.jsonl`（登记、申请、取消、每分钟结算）。

## 2. HTTP 接口

基址即现有服务，例如 `http://127.0.0.1:8765`。请求/响应均为 JSON；错误响应为
`{"error": "...", "code": "<CODE>"}`（`code` 可能缺省），并带合适 4xx/5xx 状态。

| 方法 | 路径 | 作用 | 成功状态 |
|---|---|---|---|
| `POST` | `/v1/admin/accounts` | 登记/幂等重送赞助账户额度 | 201 新建 / 200 同内容重送 |
| `GET` | `/v1/accounts` | 全部账户（额度、实扣、可用、按许可分列） | 200 |
| `GET` | `/v1/accounts/{account_id}` | 单个账户实扣明细与收费台账 | 200 / 404 |
| `POST` | `/v1/admin/permits` | 申请/幂等重送活动许可（含全局预留校验） | 201 批准 / 200 同内容重送 |
| `GET` | `/v1/permits` | 全部许可及状态摘要 | 200 |
| `GET` | `/v1/permits/{permit_id}` | 许可详情：待结/已结/释放分钟与按账户扣款 | 200 / 404 |
| `POST` | `/v1/admin/permits/{permit_id}/cancel` | 取消许可（重复取消幂等） | 200 |

原有接口（`/v1/records`、`/v1/admin/clock`、`/v1/announcements/<m>`、
`/v1/minutes/<m>`、隔离证据等）全部保留；`GET /health` 额外返回
`last_announced_minute`、`accounts`、`permits` 计数。

### 2.1 登记账户

```bash
curl -sS -X POST http://127.0.0.1:8765/v1/admin/accounts \
  -H 'Content-Type: application/json' \
  -d '{"account_id":"sponsor-alpha","quota":60}'
```

响应（账户读模型）：

```json
{
  "account_id": "sponsor-alpha",
  "quota": 60,
  "deducted": 0,
  "available": 60,
  "registered_at": "2026-12-03T20:00:00+00:00",
  "charge_count": 0,
  "by_permit": [],
  "charges": []
}
```

同体重放返回 200 且 `registered_at` 不变；`quota` 改为其他非负整数返回
`409 ACCOUNT_CONTENT_CONFLICT`；`quota` 为负数/浮点/布尔/字符串返回 400。

### 2.2 申请许可

```bash
curl -sS -X POST http://127.0.0.1:8765/v1/admin/permits \
  -H 'Content-Type: application/json' \
  -d '{
    "permit_id": "PERMIT-2026-001",
    "start_minute": 10,
    "end_minute": 12,
    "threshold_db": 60,
    "account_ids": ["sponsor-alpha", "sponsor-beta"]
  }'
```

字段别名：账户 `account`/`id`、额度 `balance`/`amount`、许可号 `license_id`/
`permit_no`、账户列表 `accounts`、阈值 `threshold` 也可识别。

批准响应为许可读模型（节选）：

```json
{
  "permit_id": "PERMIT-2026-001",
  "status": "approved",
  "start_minute": 10,
  "end_minute": 12,
  "interval": [10, 12],
  "threshold_db": 60,
  "account_ids": ["sponsor-alpha", "sponsor-beta"],
  "cancel": null,
  "summary": {
    "total_minutes": 2,
    "pending_minutes": 2,
    "settled_minutes": 0,
    "released_minutes": 0,
    "charged_seconds": 0,
    "total_deducted": 0,
    "deductions_by_account": {}
  },
  "pending_minutes": [
    {"minute": 10, "reserved_units": 60},
    {"minute": 11, "reserved_units": 60}
  ],
  "settled_minutes": [],
  "released_minutes": []
}
```

拒绝情形：

| HTTP | `code` | 条件 |
|---|---|---|
| 400 | — | 请求体/字段非法、半开区间 `end <= start`、跨度超限、阈值非整数等 |
| 400 | `UNKNOWN_ACCOUNT` | `account_ids` 中有未登记账户 |
| 409 | `PERMIT_CONTENT_CONFLICT` | 许可号已存在但规范内容不同 |
| 409 | `START_NOT_FUTURE` | `start_minute <= current_minute` |
| 409 | `START_BEFORE_LAST_ANNOUNCED` | `start_minute <= last_announced_minute` |
| 409 | `PERMIT_OVERLAP` | 与其他许可当前绑定区间分钟相交 |
| 409 | `INSUFFICIENT_RESERVATION` | 全局预留无法在 `quota - deducted` 内容量内同时满足 |

### 2.3 结算后的许可查询

当分钟 10、11 的最终公告发布后（采集接口与发布器不变；测试中也可直接调用
`ServerRuntime._publish_next_locked()` 驱动），`GET /v1/permits/PERMIT-2026-001`
返回：

```json
{
  "status": "completed",
  "summary": {
    "pending_minutes": 0,
    "settled_minutes": 2,
    "released_minutes": 0,
    "charged_seconds": 71,
    "total_deducted": 71,
    "deductions_by_account": {"sponsor-alpha": 60, "sponsor-beta": 11}
  },
  "pending_minutes": [],
  "settled_minutes": [
    {
      "minute": 10,
      "state": "settled",
      "announcement_sequence": 3,
      "charge_count": 11,
      "deductions_by_account": {"sponsor-alpha": 10, "sponsor-beta": 1},
      "charges": [
        {"second": 0, "db": 70, "account_id": "sponsor-alpha"},
        "...": "共 11 条，按秒序"
      ]
    },
    {
      "minute": 11,
      "charge_count": 60,
      "deductions_by_account": {"sponsor-alpha": 50, "sponsor-beta": 10},
      "charges": ["...60 条..."]
    }
  ],
  "released_minutes": []
}
```

`GET /v1/accounts/sponsor-alpha` 给出账户实扣：

```json
{
  "account_id": "sponsor-alpha",
  "quota": 60,
  "deducted": 60,
  "available": 0,
  "charge_count": 60,
  "by_permit": [
    {"permit_id": "PERMIT-2026-001", "deducted": 60, "charge_seconds": 60}
  ],
  "charges": [
    {"charge_id": "charge:PERMIT-2026-001:10:00", "permit_id": "PERMIT-2026-001",
     "minute": 10, "second": 0, "account_id": "sponsor-alpha", "units": 1,
     "db": 70, "threshold_db": 60, "announcement_sequence": 3, "settled_at": "..."}
  ]
}
```

### 2.4 取消许可

```bash
curl -sS -X POST http://127.0.0.1:8765/v1/admin/permits/PERMIT-2026-001/cancel \
  -H 'Content-Type: application/json' \
  -d '{"reason":"weather"}'
```

响应许可对象的 `cancel` 与 `released_minutes` 形如：

```json
{
  "cancel": {
    "cancelled_at": "2026-12-03T20:30:00+00:00",
    "reason": "weather",
    "current_minute": 4,
    "last_announced_minute": 0,
    "effective_minute": 5,
    "released_minutes": [5]
  },
  "released_minutes": [5]
}
```

再次调用同一取消接口返回同一 `effective_minute` 与同一释放集合（HTTP 200，
不产生新的取消记录）。

## 3. 命令行用法

```bash
export PARK_SOUND_SERVER=http://127.0.0.1:8765

python3 -m park_sound.admin account-register --account-id sponsor-alpha --quota 60
python3 -m park_sound.admin accounts
python3 -m park_sound.admin accounts --account-id sponsor-alpha

python3 -m park_sound.admin permit-apply \
  --permit-id PERMIT-2026-001 \
  --start-minute 10 --end-minute 12 \
  --threshold-db 60 \
  --accounts sponsor-alpha,sponsor-beta

python3 -m park_sound.admin permits
python3 -m park_sound.admin permits --permit-id PERMIT-2026-001
python3 -m park_sound.admin permit-cancel PERMIT-2026-001 --reason weather
```

## 4. 端到端可运行验证

```bash
# 纯规则（最大流可行性、贪心定账、阈值边界、请求规范化）
python3 -m unittest tests.test_permit_rules -v

# 服务事务 + 真实 HTTP 面（幂等、时间闸门、重叠、换账户、核销、取消、重启恢复、并发）
python3 -m unittest tests.test_permit_business -v

# 真实子进程：启动真实 server，走完整 HTTP 业务并重启 server 校验不重扣
python3 -m unittest tests.test_permit_process -v

# 多进程演示矩阵新增 permit 场景（也包含在 make test / demo --case all 中）
python3 -m park_sound.demo --case permit --root /tmp/park-permit-demo

# 全部 47 个测试
make test
```

`demo --case permit` 的关键断言结果：

```text
settled_minutes=[2,3,4] released_minutes=[5]
deductions_by_account={"acct-a": 10, "acct-b": 121} total_deducted=131
restart_no_double_charge=true
[demo] PASS permit
```

## 5. 与采集/公告接口的衔接

许可核销不直接读取站点上报，而是只信任**已发布的最终公告**
（`self.finals` / `final-announcements.jsonl` / `/v1/announcements/<m>`）。因此：

- 站点乱序、重传、隔离证据、publisher 顺序闸门等既有机制决定公告何时、以何值
  发布；许可侧只在公告可读后核销，天然复用“每分钟 60 秒、最大值聚合、唯一最终
  公告”的正确性。
- 公告发布与许可结算在同一把锁内、同一次 `server-state.json` 原子写中生效；
  `GET /v1/announcements/<m>` 可读时，之后的申请与查询一定已计入该分钟核销
  （查询入口的同步扫描是第二道保险）。
- 许可业务不修改 `records`、`directives`、证据流程；既有 16 个测试与 5 个多进程
  场景保持通过。
