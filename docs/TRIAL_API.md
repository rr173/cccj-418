# 现场试音（可断网控制台、离线授权与精确次数结算）

在既有“采集 → 有序公告 → 活动许可 → 巡查”服务上增加的**现场试音**业务。
它复用原服务的同一进程、同一把串行化锁和同一份数据目录；试音次数是独立预算，
与赞助额度（`accounts`/`permits`）和公告核销完全不共享计数。

- 领域规则：`park_sound/trial.py`
- 服务端事务与路由：`park_sound/server.py`（`ServerRuntime` 的 trial 段）
- 模拟控制台进程：`park_sound/console.py`（独立 OS 进程、独立端口、独立状态目录）
- 管理/现场 CLI：`python -m park_sound.admin ...`、`python -m park_sound.console ...`
- 测试：`tests/test_trial.py`（纯规则 / 服务事务 / 真实 HTTP / 重启恢复）
- 可运行多进程场景：`python -m park_sound.demo --case trial`

## 1. 角色与数据模型

| 概念 | 说明 |
|---|---|
| 试音总次数 `total_trials` | 管理员对**一个已有用声许可**一次性设定的非负整数；同许可同值重送幂等返回，改值 409 `TRIAL_QUOTA_CONFLICT`，且设定后不可再改 |
| 活动（活动号 = 许可号） | 试音次数归属于许可，每场活动独立计数，不跨活动共享、不溢出 |
| 控制台 `console_id` | 唯一字符串编号（模拟控制台进程的主键），同时出现在授权、试音和交回里 |
| 申请号 `request_id` | 工作人员领取次数的唯一编号；同号同内容重送返回**原授权**，改内容 409 |
| 授权 `authorization_id` | 一份申请得到的一份授权：绑定 `console_id` 与**有效逻辑分钟** |
| 试音操作号 `operation_id` | 控制台本地唯一；同号同内容重送返回原回执，同号改内容 409 |
| 上报 `reported_used` | 服务器已确认的试音次数；**只增不减** |
| 交回 `returned` | 一份授权被交回后，其**交回前实际已用但尚未上报**的次数也计入活动已用 |
| 保留 `held` | 服务器为“已发放、尚未确认交回”的授权保留的次数；交回时**只释放确实未使用**的部分 |

### 授权生命周期

```text
(未发放) --grant--> GRANTED/ACTIVE(可能已过期) --return--> RETURNED
                        |                                |
                        +-- offline trial (console 本地记录) --+
                        +-- usage report (服务器 confirmed used) --+
```

- **发放**只在申请号从未发放、且 `total_trials` 足够时发生；一次申请可包含
  `count >= 1` 次。
- 授权**只在发放时的当前逻辑分钟**有效，且**只在指定控制台**可用。逻辑分钟后
  推进后它自动过期（没有取消动作）。
- 授权一旦发放，服务器就为它保留 `count` 次，直到收到**确认交回**；即使它已过期、
  控制台断联，这份保留也不会释放。
- 交回可在有效分钟内、过期后、断联重连后任意时刻进行。
- 交回后，授权立即失效。**迟到的发放消息**（例如工作人员在交回后才收到的旧授权
  投递）**不能恢复**使用权：服务器与控制台都以交回状态为终态。

## 2. 计数不变量（核心）

对任一活动（许可）：

```text
total = 管理员设定的总次数
confirmed_used = 服务器已确认使用的次数（上报 + 交回时结算的未上报已用）
held = Σ 未确认交回授权的 remaining_units
       remaining_units = count - (该授权已确认使用的次数)
available = total - confirmed_used - held
```

规则：

1. `available >= 0` 恒成立（发放前检查），所以 `confirmed_used + held <= total`。
2. **发放**把 `count` 从 `available` 移入 `held`；不改变 `confirmed_used`。
3. **上报**（联网后的 `usage-report`）对某授权把 `min(reported, count)` 次转为
   `confirmed_used`；`confirmed_used` 单调不减，重复/延迟/乱序上报以
   `max` 归并，**已确认的用量不能回退**。
4. **交回**在服务端**一次原子事务**内：
   - 取该授权 `max(已上报, 交回消息携带的已用)` 作为该授权最终已用 `u`；
   - 把 `u` 计入 `confirmed_used`（因此**交回前已用但尚未上报**的次数也被计入）；
   - 把 `count - u` 释放回本活动的 `available`；
   - 标记授权 `returned`，并冻结首次交回结果（重复交回返回原结果，不会二次释放）。
5. 因此 `confirmed_used + held` 只会在**上报**（`held` 减少、`confirmed_used` 等量
   增加，总和不变）和**交回**（`held` 减少 `count`，`confirmed_used` 增加 `u`，
   总和减少 `count - u >= 0`）时变化，`available` 只会因发放/上报（不变）和交回
   （增加未用部分）而变化，且从不为负。
6. 交回消息的 `used_units` 若**小于**服务器已确认的使用量，不会回退
   `confirmed_used`（取 `max`）；重复交回的消息被忽略。

多控制台并发发放/试音/交回都经过 `ServerRuntime` 的同一把锁，每个操作看到完整
串行顺序，因此上述等式在任意时刻成立。

## 3. 控制台离线语义

模拟控制台是一个独立进程，拥有：

- 自己的状态目录 `<state-dir>/console-state.json`（durable）；
- 自己的控制端口（`--control-port`，0 时自动选择）；
- 自己的**测试时钟** `test_clock`，可以用 `POST /control/clock` **独立推进**；
  时钟只增不减（回拨 409），并随状态原子落盘，**重启后不倒退**。

现场断网时，`POST /control/disconnect` 只关闭控制台的上行；本地授权、试音号、
回执与测试时钟继续可用。断网时控制台仍然能获得**准确的公园分钟**：

- 联网时，控制台按服务器 `GET /health` 的 `park_minute` 校准并缓存；
- 断联后，缓存分钟 + 自上次校准以来的**控制台时钟秒数**继续推进
  （`current_minute = cached_park_minute + floor((t - cached_at)/60)`）；
- 若从未联网成功过，则直接用测试时钟的分钟值；
- 测试时钟是独立可推进的确定性来源，供测试和现场演练模拟“时间流逝”。

控制台本地规则：

- **领取**需要 `request_id` + `count` + 发放时服务器返回的 `valid_minute`；
  只有本地当前公园分钟**恰好等于** `valid_minute` 时才接受（否则 409
  `STALE_AUTHORIZATION` / `WRONG_MINUTE`），保证授权只在那一分钟、只在指定控制台可用。
  重复领取同号同内容返回原授权。
- **试音**：`POST /control/trial`。校验授权属于本控制台、状态 `active`、本地分钟
  等于 `valid_minute`、`used < count`；以 `operation_id` 为唯一键，同号同内容
  **重送返回原回执**（包括次数已用尽的离线重送），同号改内容 409
  `OPERATION_CONFLICT`。一次试音持久记录一条模拟播放（`status=played`），
  成功后才把该授权的本地已用 +1 并落盘。
- **本地交回**：`POST /control/return`。授权立即变为 `local_status=returned`，
  此后本地试音被拒绝（`AUTHORIZATION_RETURNED`）；交回回执记录 `used_units`。
- **联网上报**：`POST /control/report`（或后台线程自动上报）调用服务器的
  `/v1/trials/reports`；`/control/return` 也会尝试把交回送到服务器，失败也返回值
  得信任的本地回执。
- **旧授权投递**：`POST /control/authorization` 收到已交回/已用尽的授权时，
  控制台返回 `restored: false`，不会恢复使用权。

服务器端发放消息的**迟到重送**同样安全：同 `request_id` + 同内容返回原授权，
**不会**因过期或交回而重新发放。

## 4. HTTP 接口（服务器）

| 方法 | 路径 | 作用 |
|---|---|---|
| `POST` | `/v1/admin/trials/allocations` | 管理员为已有许可设定试音总次数（同许可同值幂等，改值/重复改值 409） |
| `GET` | `/v1/trials/allocations` | 全部活动试音额度 |
| `GET` | `/v1/trials/allocations/{permit_id}` | 单活动额度与计数（含逐授权） |
| `POST` | `/v1/trials/grants` | 工作人员凭唯一申请号领取若干次到一个控制台（只在当前逻辑分钟发放） |
| `GET` | `/v1/trials/grants`、`/v1/trials/grants/{request_id}` | 授权/申请列表与回执 |
| `POST` | `/v1/trials/reports` | 控制台联网上报已用次数（可重复、延迟、乱序；`max` 归并，只增） |
| `POST` | `/v1/trials/returns` | 确认交回；结算未上报已用、释放未用次数，重复交回冻结首次结果 |

服务器发放响应（也是管理员和 CLI 使用的回执）：

```json
{
  "request_id": "REQ-1",
  "permit_id": "PERMIT-EVENT-A",
  "console_id": "L1",
  "count": 3,
  "valid_minute": 5,
  "authorization_id": "AUTH-REQ-1",
  "status": "active",
  "expired": false,
  "returned": false,
  "confirmed_used": 0,
  "remaining_units": 3,
  "allocation": {
    "total_trials": 6, "confirmed_used": 0, "held": 6, "available": 0
  }
}
```

### 错误码

| HTTP | `code` | 含义 |
|---|---|---|
| 400 | — | 编号/次数/分钟格式非法 |
| 404 | — | 未知许可/申请号/授权 |
| 409 | `TRIAL_QUOTA_CONFLICT` | 同一许可试音总次数改值或重复设定 |
| 409 | `TRIAL_QUOTA_NOT_SET` | 许可尚未设定试音额度 |
| 409 | `INSUFFICIENT_TRIAL_QUOTA` | 可发放次数不足 |
| 409 | `GRANT_CONTENT_CONFLICT` | 申请号已用于不同内容 |
| 409 | `GRANT_NOT_CURRENT_MINUTE` | 只在服务当前逻辑分钟发放 |
| 409 | `AUTHORIZATION_RETURNED` | 授权已交回（不能再报已用/改状态） |
| 409 | `USAGE_DECREASE` | 上报的已用次数低于已确认值 |

## 5. 管理查询（必须可查）

`GET /v1/trials/allocations/{permit_id}` 返回：

```json
{
  "permit_id": "PERMIT-EVENT-A",
  "total_trials": 6,
  "confirmed_used": 0,
  "held": 6,
  "available": 0,
  "authorizations": [
    {"authorization_id": "AUTH-REQ-1", "request_id": "REQ-1",
     "console_id": "L1", "valid_minute": 5, "count": 3,
     "status": "active", "expired": false, "returned": false,
     "used_confirmed": 0, "remaining_units": 3}
  ]
}
```

即：试音总次数、服务器已确认使用次数、已发放且尚未确认使用/收回（`held`）的次数、
仍可发放次数，以及每份授权的控制台、有效分钟与交回状态。

## 6. 并发、顺序与重启

- 服务器所有试音事务在 `ServerRuntime.lock` 内串行；控制台所有事务在自己的锁内
  串行。发放、试音、上报、交回可以并发进行。
- 服务器持久的试音状态写入 `server-state.json` 的 `trial_allocations`，
  事件审计流 `<data-dir>/trial-events.jsonl`。
- 控制台持久状态写入其 `console-state.json`（授权、操作号回执、试音记录、测试时钟、
  缓存公园分钟）。
- 重启后：服务器重放状态，`confirmed_used` 不回退、交回结果不丢、已用次数不重算；
  控制台重载本地授权/操作号/试音记录，未上报的用量在联网后上报，重复试音号仍能
  找回原回执。

## 7. CLI 速查

```bash
# 设定活动试音总次数
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  trial-allocate --permit-id PERMIT-EVENT-A --total 6

# 在当前逻辑分钟向控制台 L1 领取 2 次（带唯一申请号）
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  trial-grant --request-id REQ-1 --permit-id PERMIT-EVENT-A \
  --console L1 --count 2

# 管理视图
python3 -m park_sound.admin --server http://127.0.0.1:8765 \
  trial-allocation --permit-id PERMIT-EVENT-A

# 控制台本地操作（不经过服务器）
python3 -m park_sound.console --state-dir /tmp/park/L1 grant \
  --request-id REQ-1 --permit-id PERMIT-EVENT-A --count 2 --valid-minute 5
python3 -m park_sound.console --state-dir /tmp/park/L1 trial --operation-id OP-1
python3 -m park_sound.console --state-dir /tmp/park/L1 return --request-id REQ-1
python3 -m park_sound.console --state-dir /tmp/park/L1 report
python3 -m park_sound.console --state-dir /tmp/park/L1 clock --minute 6
```
