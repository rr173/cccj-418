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
```

进程测试会在临时目录中启动真实子进程，并通过实际 HTTP 控制面和数据面验证，而不是只调用内存函数。
