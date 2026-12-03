# 巡查接口（校准单、校准后告警、领取与交回）

在既有“采集 → 证据隔离 → 有序最终公告 → 许可核销”服务上增加的公园巡查业务。
所有接口仍为 JSON over HTTP，与原有接口共用同一个服务进程、同一把串行化锁和
同一份数据目录；巡查是**最终公告之上的只读派生模型**，校准只服务巡查，绝不改写
原公告，也不参与活动许可结算。

- 领域规则与服务事务：`park_sound/patrol.py`（`PatrolService`）
- 运行时集成与路由：`park_sound/server.py`（`ServerRuntime.patrol_*`）
- 测试：`tests/test_patrol.py`（纯规则、服务事务、真实 HTTP 面、重启恢复）

## 1. 概念与不变量

| 概念 | 说明 |
|---|---|
| 校准单 `calibration_id` | 唯一字符串编号；指定一个测站、一个**分钟对齐的半开分钟区间** `[start_minute, end_minute)` 和整数分贝修正量；区间内每个分钟都必须已发布最终公告，否则 409 `MINUTE_NOT_ANNOUNCED` |
| 校准单状态 | `active`（有效）或 `withdrawn`（已撤回）；撤回只能一次，重复撤回返回第一次的结果 |
| 最近登记单 | 同一站、同一分钟有多张有效单时，按登记顺序（持久化 `sequence`）取**最近登记**的一张 |
| 校准后读数 | 有值读数 = 原值 + 覆盖该站该分钟的最近有效单修正量；无单时用原值；**空缺仍为空缺**，任何修正量都不会把空缺变成值 |
| 每秒结论 | 对该秒覆盖站的校准后有值读数取最大值，`max_stations` 保留**所有并列最大站**；全部为空则该秒无值、不告警 |
| 告警 | 校准后最大值 **≥ 70 dB**（含 70）的秒为告警秒；连续告警秒组成告警片段，**可跨分钟** |
| 待复核秒 | 当前告警、且没有被任何**未失效完成记录**覆盖的秒 |
| 领取单 `claim_id` | 巡查员以唯一单号领取一段**连续**时间；领取的每一秒在领取当时都必须已公告、告警且仍待复核，否则 409（`SECOND_NOT_ANNOUNCED` / `SECOND_NOT_ALERT` / `SECOND_NOT_PENDING`）；**允许领取重叠时间** |
| 交回 | 交回表示领取的秒都已检查；只有“自领取起始终告警、值与最大站集合始终相同且仍待复核”的秒才计为完成，其余秒不计入 |
| 完成失效 | 已完成秒一旦不再告警，或值/最大站集合变化，原完成记录立即对该秒失效；**后来即使还原成原来的值和最大站，也要再复核**。告警边界移动本身不影响证据未变的秒 |
| 幂等 | 同编号同内容重放返回原结果（200）；同编号改内容必须换新编号，否则 409（`*_CONTENT_CONFLICT`）；重复撤回/交回永远返回第一次的结果，原始领取内容与首次交回结果永久可查 |

### 时间表示

所有区间都是**半开**的，用整数分钟和秒标明起点与不包含的终点：

```json
{"start_minute": 0, "start_second": 58, "end_minute": 1, "end_second": 2}
```

表示覆盖全局秒 `[0*60+58, 1*60+2)` 即 `0:58、0:59、1:00、1:01` 共 4 秒。
校准单是分钟粒度，端点秒固定为 0，即 `[start_minute, end_minute)`。
`second` 取值 0..59；分钟 2 整分钟写作 `{start_minute:2, start_second:0, end_minute:3, end_second:0}`。

### 证据版本与完成失效的实现

每个公告秒在 `patrol-state.json` 中维护一条派生记录，含校准后值、最大站集合、
告警标志和单调 `version`：每当指纹 `(alert, value, stations)` 变化时 `version += 1`。
领取时为每一秒快照当时的 `version`；交回时逐秒比较当前 `version` 与快照：

- 版本相同 ⇔ 自领取起证据未变（告警、值、最大站集合都相同），且该秒仍待复核 → 计为完成；
- 版本不同或已不告警或已被其他有效完成覆盖 → 不计入，返回原因
  （`no_longer_alert` / `evidence_changed` / `already_completed`）。

任何导致指纹变化的重算都会把该秒上所有未失效完成记录标记 `lapsed`，即使指纹之后
还原也不会复活——这正是“还原后也要再复核”。而边界移动只改变相邻秒、未改变本秒
指纹时，本秒完成记录保持有效。

## 2. HTTP 接口

| 方法 | 路径 | 作用 |
|---|---|---|
| `POST` | `/v1/patrol/calibrations` | 登记校准单（同号同内容幂等 200，新登记 201，改内容 409） |
| `POST` | `/v1/patrol/calibrations/{id}/withdraw` | 撤回校准单（重复撤回返回首次结果） |
| `GET` | `/v1/patrol/calibrations` | 全部校准单（按登记顺序） |
| `GET` | `/v1/patrol/calibrations/{id}` | 单张校准单回执（404 未知编号） |
| `POST` | `/v1/patrol/alerts` | 按半开区间查询告警片段、每秒校准后值/最大站、待复核秒段 |
| `GET` | `/v1/patrol/alerts?start_minute&start_second&end_minute&end_second` | 同上的 GET 形式（秒参数缺省为 0） |
| `POST` | `/v1/patrol/claims` | 领取连续待复核告警时间（允许重叠；同号同内容幂等，改内容 409） |
| `POST` | `/v1/patrol/claims/{id}/return` | 交回领取单，返回实际计入/未计入秒段（重复交回返回首次结果） |
| `GET` | `/v1/patrol/claims` | 全部领取单 |
| `GET` | `/v1/patrol/claims/{id}` | 领取单详情：原领取内容 + 首次交回结果（404 未知编号） |

错误响应统一为 `{"error": "...", "code": "..."}`，状态码：400 请求格式/取值非法、
404 编号不存在、409 状态冲突（未公告、非告警、非待复核、同号改内容）。

## 3. 端到端用法示例

设分钟 0、1 已最终公告，覆盖站 A、B；分钟 0 第 10..12 秒 A=72/B=50，
第 58..59 秒 A=60/B=71；分钟 1 第 0..1 秒 A=60/B=73。

### 3.1 查询告警片段（跨分钟）

```bash
curl -s http://127.0.0.1:8765/v1/patrol/alerts \
  -H 'Content-Type: application/json' \
  -d '{"interval": {"start_minute": 0, "start_second": 0,
                    "end_minute": 2, "end_second": 0}}'
```

```json
{
  "schema": "park-sound/1",
  "threshold_db": 70,
  "query_interval": {"start_minute": 0, "start_second": 0, "end_minute": 2, "end_second": 0},
  "alert_fragments": [
    {
      "interval": {"start_minute": 0, "start_second": 10, "end_minute": 0, "end_second": 13},
      "seconds": [
        {"minute": 0, "second": 10, "value": 72, "alert": true, "max_stations": ["A"],
         "station_values": [{"station": "A", "db": 72}, {"station": "B", "db": 50}]}
      ],
      "pending_segments": [
        {"start_minute": 0, "start_second": 10, "end_minute": 0, "end_second": 13}
      ]
    },
    {
      "interval": {"start_minute": 0, "start_second": 58, "end_minute": 1, "end_second": 2},
      "seconds": [ {"minute": 0, "second": 58, "...": "..."},
                   {"minute": 0, "second": 59, "...": "..."},
                   {"minute": 1, "second": 0,  "...": "..."},
                   {"minute": 1, "second": 1,  "...": "..."} ],
      "pending_segments": [
        {"start_minute": 0, "start_second": 58, "end_minute": 1, "end_second": 2}
      ]
    }
  ],
  "pending_segments": [
    {"start_minute": 0, "start_second": 10, "end_minute": 0, "end_second": 13},
    {"start_minute": 0, "start_second": 58, "end_minute": 1, "end_second": 2}
  ]
}
```

### 3.2 登记 / 撤回校准单

```bash
# A 站分钟 0..1 的读数整体 -3 dB（72 -> 69，第一段告警消失；原公告仍是 72）
curl -s http://127.0.0.1:8765/v1/patrol/calibrations \
  -H 'Content-Type: application/json' \
  -d '{"calibration_id": "CAL-2026-001", "station": "A",
       "start_minute": 0, "end_minute": 2, "correction_db": -3}'

# 同号同内容重放（断线重发）：HTTP 200，返回原回执
# 同号改内容：HTTP 409 code=CALIBRATION_CONTENT_CONFLICT，必须改用新编号

curl -s http://127.0.0.1:8765/v1/patrol/calibrations/CAL-2026-001/withdraw \
  -H 'Content-Type: application/json' -d '{"reason": "sheet revoked"}'
# 再次撤回：返回同一份 withdrawn 回执（withdrawn_at 不变）
```

### 3.3 领取与交回

```bash
# 领取一段连续、当前告警且仍待复核的秒（允许与其他单号重叠）
curl -s http://127.0.0.1:8765/v1/patrol/claims \
  -H 'Content-Type: application/json' \
  -d '{"claim_id": "JOB-77",
       "interval": {"start_minute": 0, "start_second": 58,
                    "end_minute": 1, "end_second": 2}}'
```

响应保存领取时每一秒的值与最大站集合（`snapshot.seconds`），即巡查员到场要核对的
原始工作内容：

```json
{
  "claim_id": "JOB-77",
  "status": "claimed",
  "interval": {"start_minute": 0, "start_second": 58, "end_minute": 1, "end_second": 2},
  "snapshot": {
    "threshold_db": 70,
    "seconds": [
      {"minute": 0, "second": 58, "value": 71, "max_stations": ["B"]},
      {"minute": 0, "second": 59, "value": 71, "max_stations": ["B"]},
      {"minute": 1, "second": 0,  "value": 73, "max_stations": ["B"]},
      {"minute": 1, "second": 1,  "value": 73, "max_stations": ["B"]}
    ]
  },
  "first_return": null
}
```

```bash
curl -s http://127.0.0.1:8765/v1/patrol/claims/JOB-77/return \
  -H 'Content-Type: application/json' -d '{"inspector": "ranger-li"}'
```

```json
{
  "claim_id": "JOB-77",
  "status": "returned",
  "interval": {"start_minute": 0, "start_second": 58, "end_minute": 1, "end_second": 2},
  "snapshot": { "...": "原领取内容永久保留" },
  "first_return": {
    "returned_at": "2026-12-03T08:00:00+00:00",
    "inspector": "ranger-li",
    "counted_segments": [
      {"start_minute": 0, "start_second": 58, "end_minute": 1, "end_second": 2}
    ],
    "not_counted_segments": [],
    "not_counted_reasons": [],
    "counted_seconds": 4,
    "not_counted_seconds": 0
  }
}
```

若途中某秒证据变化（例如校准拆分使该秒掉到 70 以下），交回时该秒进入
`not_counted_segments` 并给出原因；计为完成的秒随后在告警查询的
`pending_segments` 中消失。重复 `return` 永远返回上面这份首次结果。

### 3.4 断线找回与重启

- 现场断线后，用**原编号 + 原内容**重新 POST 校准登记或领取，服务返回原回执
  （HTTP 200）；任何内容改动都必须使用新编号，否则 409。
- 服务状态持久化在数据目录：

  ```text
  <data-dir>/patrol-state.json        # 校准单、领取单、每秒派生证据、完成记录
  <data-dir>/patrol-events.jsonl      # 登记/撤回/领取/交回审计流（append-only）
  ```

  服务重启后重放最终公告并载入巡查状态，可继续领取/交回并查阅原回执；重启后重复
  交回仍返回第一次的结果。

## 4. 并发语义

新公告与校准登记/撤回、领单、交单都经过 `ServerRuntime` 的同一把锁。每个操作看到
的都是一个一致状态，效果等同于这些操作按某个完整顺序依次完成；公告发布在同一次
事务内物化巡查派生秒，因此“公告可读”和“巡查可查”不会出现中间态。
