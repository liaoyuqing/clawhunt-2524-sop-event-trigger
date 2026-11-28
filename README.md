# SOP 事件触发：领域事件订阅与触发条件

会员空间平台的 SOP 引擎子系统之一。消费 outbox 投递的领域事件，按 trigger_config 的
受限条件判断是否启动 SOP 实例，启动 / 跳过 / 失败 / 死信全部落 `sop_trigger_log`，
并提供 `GET /api/sop/trigger-logs` 供运维排查。

技术栈：Python 3.11+ / FastAPI / SQLAlchemy 2（异步）/ Alembic / PostgreSQL（14+，本项目在 15 上验证；平台目标版本 16 未复验）/ pytest。运行期不依赖 PyYAML —— 配置只从环境变量读，YAML 仅用于仓库里的参考样例。

---

## 1. 依赖与运行环境

### 1.1 需要什么

| 项 | 版本 | 说明 |
| --- | --- | --- |
| Python | 3.11+ | 用到 3.10+ 的联集类型写法，无 3.12 专属特性 |
| PostgreSQL | 14+（本项目在 PG 15 上验证） | **必须真库**：`ON CONFLICT ... WHERE`、`FOR UPDATE SKIP LOCKED`、部分唯一索引都是 PG 语义 |
| Redis | 不需要 | 本子系统不用缓存；平台级 Redis 由其他工单接入 |
| 网络 | 不需要外网 | 不调用任何第三方 SDK，无外部 API 依赖 |

### 1.2 不需要什么

- **不需要消息队列**：事件来自数据库里的收件表，消费靠行锁，无 Kafka / RabbitMQ 依赖。
- **不需要 object storage**：无附件读写。
- **不需要 SOP 实例引擎**：实例启动是接口桩（`app/sop/events/instance_stub.py`），只写一行 `sop_instance`。
- **不需要其他工单的接口**：outbox 生产方用 `scripts/emit_event.py` 模拟，见第 5 节「对接点」。

### 1.3 装与跑（逐条命令 + 预期输出）

```bash
# ① 装依赖
python -m pip install -r requirements.txt
# 预期：Successfully installed ...（无报错）

# ② 只校验配置（不连库；最先跑这条能挡住绝大多数配置错误）
python scripts/check_config.py
# 预期输出（节选）：
#   事件目录：8 条，fingerprint=<16 位十六进制>
#   触发配置：8 条
#   允许的运算符：['eq', 'exists', 'gte', 'in', 'lte', 'ne']
#   {"events": 8, "triggers": 8}

# ③ 建表（连接串只从环境变量读，见 .env.example）
export SOP_DATABASE_URL='postgresql+psycopg://<user>:<password>@<host>:5432/<db>'
alembic upgrade head
# 预期：INFO  [alembic.runtime.migration] Running upgrade  -> 0001_sop_event_trigger

# ④ 投一条事件（事件桩，模拟 outbox 生产方）
python scripts/emit_event.py --event membership.activated --event-id evt-demo-0001 \
  --payload '{"membership": {"company_id": "c-0001", "level": "gold", "first_time": true}}'
# 预期：{"id": "<uuid>", "event_id": "evt-demo-0001", "event_name": "membership.activated", "org_id": "<uuid>"}

# ⑤ 消费一次（处理完当前积压就退出）
python scripts/run_consumer.py --once
# 预期：{"claimed": 1, "started": 1, "skipped": 0, "failed": 0, "duplicate": 0, "deadlettered": 0, "errors": []}

# ⑥ 起查询接口
uvicorn app.main:app --port 8000
# 预期：Uvicorn running on http://127.0.0.1:8000
curl -s 'http://127.0.0.1:8000/api/sop/trigger-logs?result=started'
# 预期：{"total":1,"page":1,"page_size":50,"items":[{"event_id":"evt-demo-0001","result":"started",...
```

### 1.4 跑测试

```bash
export SOP_TEST_DATABASE_URL='postgresql+psycopg://<user>:<password>@<host>:5432/<db>'
python -m pytest -q
```

测试会在该库里建一个 `sop_test_<随机>` 的临时 schema，每个用例前清空四张业务表，
会话结束 DROP schema，**不碰库里任何既有对象**。真实输出见 `docs/checks/`。

**没有数据库也能先跑一部分**：不设 `SOP_TEST_DATABASE_URL` 时，依赖真库的用例会整体
skip 并给出原因（不会静默通过），而 `tests/test_offline_logic.py` 照常运行 —— 它把不
依赖数据库的部分单独验了一遍：六个运算符语义与空值口径、八个非法运算符、配置加载（只读
环境变量、缺失即报错、坏 JSON 与顶层非对象报错）、两条幂等 SQL 用 PostgreSQL 方言编译后的文本（`ON CONFLICT
(event_id) DO NOTHING` 与带 `result in (started, skipped)` 的部分索引条件）、迁移脚本里
两层唯一约束的 DDL、以及求值器源码无解释器调用。

```bash
# 不设数据库连接串，只看离线自检（约 0.1 秒）
python -m pytest tests/test_offline_logic.py -q
# 预期：28 passed
```

清表用 `DELETE` 而不是 `TRUNCATE`：TRUNCATE 要 ACCESS EXCLUSIVE 锁，会被同库里
任何读过这几张表且事务未结束的会话挡住；DELETE 只取 ROW EXCLUSIVE，与并发读者不冲突。

---

## 2. 目录结构

```
app/sop/events/evaluator.py      六运算符条件求值器（白名单分派，无解释器调用）
app/sop/events/catalog.py        事件目录 / 触发配置加载与校验（只读环境变量）
app/sop/events/ingest.py         收件层（inbox）幂等落库：重投不落第二行
app/sop/events/triggers.py       trigger_config 匹配 → 幂等写日志 → 启动实例
app/sop/events/consumer.py       outbox 消费者（SKIP LOCKED 领取、重试、死信）
app/sop/events/instance_stub.py  SOP 实例启动接口桩（对接点，见第 5 节）
app/models/domain_event.py       sop_domain_event 收件表
app/models/trigger_log.py        sop_trigger_log 触发日志（幂等唯一索引在这）
app/models/sop_instance.py       sop_instance 实例表
app/models/deadletter.py         sop_dead_letter 死信表
app/api/sop.py                   GET /api/sop/trigger-logs 与按事件 id 查询
app/main.py                      FastAPI 入口 /healthz
config/events.yaml               事件目录样例（经 scripts/config_samples.py 转成环境变量）
config/triggers.yaml             触发配置样例（同上）
scripts/config_samples.py        样例读取与「样例 → 环境变量」转换
scripts/export_config_env.py     打印环境变量导出语句（bash / PowerShell / cmd）
alembic/versions/0001_*.py       建表迁移
scripts/                         配置自检、事件桩、消费者入口
tests/                           按 AC 分开的用例
docs/checks/                     测试与自检的原始输出
```

---

## 3. 事件目录（SOP_EVENT_CATALOG_JSON，样例见 config/events.yaml）

```yaml
version: 1
events:
  - name: membership.activated          # 与 outbox 的 event_name 完全一致
    object_type: company                # 事件主体类型
    required_fields: [membership.company_id, membership.level]   # 格式自检（点分路径）
    description: 会员等级生效
```

**配置只从环境变量读**：`SOP_EVENT_CATALOG_JSON` 是整份事件目录的 JSON，
`SOP_TRIGGER_CONFIG_JSON` 是整份触发配置的 JSON，两个都必填，进程里没有任何默认值、
也没有「变量没设就去读文件」的兜底分支 —— 变量缺失、不是合法 JSON、顶层不是对象，
三种情况都在启动时直接报错并指明变量名（fail fast），避免「跑的是哪份配置」说不清。

仓库里的 `config/events.yaml`、`config/triggers.yaml` 是**脱敏的参考样例**：本地起服务、
CI 自检、跑测试时由 `scripts/config_samples.py` 读出来塞进上面两个环境变量，走的正是
运行期那条加载路径。

```bash
# 把样例导出成环境变量（bash / PowerShell / cmd 三选一）
eval "$(python scripts/export_config_env.py --shell bash)"
python scripts/export_config_env.py --shell powershell   # Windows PowerShell
```

生产部署由配置中心直接下发同样两个变量，容器里不需要挂任何配置文件，也不需要 PyYAML。

当前目录 8 条：`membership.activated`、`event.created`、`event.cancelled`、
`connect_request.created`、`opportunity.created`、`visit.scheduled`、
`faq.handoff_requested`、`staff.offboarding_started`。

`required_fields` 的作用：缺失即判 **格式错误 → failed**，按重试策略走 3 次后进死信。
只列「这条事件要触发 SOP 就一定会有」的字段，条件里用到的其他字段允许缺省
（缺省按第 4 节的空值口径处理为不匹配）。

**未知事件**（不在目录里）不做兜底忽略，同样判 failed，避免生产方改名后事件被静默吞掉。

---

## 4. 条件求值器（六运算符）

### 4.1 语义表

| 运算符 | 右值 | 语义 | 无值 / None 时 |
| --- | --- | --- | --- |
| `eq` | 标量 | 相等（数值间按数值比，其余要求类型相同） | false |
| `ne` | 标量 | 不等（`eq` 取反） | false |
| `in` | 字面量数组 | 等值匹配任一元素 | false |
| `gte` | 数值或字符串 | 大于等于，**边界含等于** | false |
| `lte` | 数值或字符串 | 小于等于，**边界含等于** | false |
| `exists` | `true` / `false` | 有非空值 / 缺失或为 null | —— |

**为什么 ne 遇到无值返回 false 而不是 true**：如果 `ne` 对缺失字段返回 true，
一条只写了 `{field: membership.level, op: ne, value: bronze}` 的配置会把所有
「没带 level 字段」的事件全部放行 —— 这是最典型的「空值碰巧匹配」事故。本实现统一
让六个运算符**在没有值时不成立**，把「字段存在性」这一判断显式交给 `exists`。

### 4.2 拒绝不支持的运算符

只认这六个。`and` / `or` / `not` / `regex` / `contains` / 空串 / `SQL` / `eval`
一律抛 `UnsupportedOperatorError`，消费者把它记成 `result=failed` 并在
`error_reason` 里带上运算符名。实现上是一张字典查表（`_HANDLERS.get(op)`），
**没有把表达式交给解释器求值的路径**：`app/sop/events/` 下不出现
`eval(` / `exec(` / `compile(`，由
`tests/test_operator_reject.py::test_no_eval_or_exec_in_source` 逐个文件扫描断言。

### 4.3 条件组合

`conditions` 数组是 **AND**：全部命中才启动。空数组视为满足（用于「事件一发生就触发」
的场景）。同一事件配多个触发器都满足时，按配置顺序取第一条启动（`first` 策略），
其余命中的触发器 id 写进日志的 `matched_condition.triggers_satisfied`。

---

## 5. 触发配置与对接点

```yaml
triggers:
  - id: trg-membership-activation-onboarding
    event: membership.activated
    template_code: TPL-MEMBER-ONBOARD       # 启动实例用的 SOP 模板编号
    object_path: membership.company_id      # 主体对象 id 的取值路径 → object_ref
    object_type: company
    enabled: true
    conditions:
      - {field: membership.level, op: in, value: [gold, platinum]}
      - {field: membership.first_time, op: eq, value: true}
```

触发配置同样只从 `SOP_TRIGGER_CONFIG_JSON` 读，形状见上面的 YAML 样例（YAML 与 JSON 是
一一对应的数据结构，`scripts/export_config_env.py` 演示了转换）。

加载时做三步硬校验（任何一步失败都在启动时报错，不让坏配置进队列）：
事件名必须在目录里、`id` 不得重复、`conditions` 里的运算符必须在白名单内。

### 5.1 对接点清单

| 对接点 | 本单实现 | 真实环境由谁提供 | 怎么替换 |
| --- | --- | --- | --- |
| 事件来源（outbox 生产方） | `sop_domain_event` 收件表 + `scripts/emit_event.py` 事件桩 | 各模块 outbox（会员、活动、商机、到访、知识库、员工） | 生产方按 event_id / event_name / payload / org_id / site_id 写入同一张表；消费者只读它并把 status 从 pending 推到 processed 或 deadletter |
| SOP 实例启动 | `instance_stub.start_instance()` 写一行 `sop_instance` | SOP 引擎（模板版本、节点调度） | 实现同签名 `start_instance(session, *, trigger, event, object_ref, org_id, site_id)` 返回 UUID，从 `EventConsumer(starter=...)` 注入；桩不参与判断逻辑，只负责落实例 |
| 云环境 / CI | 无 | S2-INFRA | 测试只需一个 PG 连接串，可直接进 CI job |
| 认证鉴权 | 未实现（内网只读接口） | 平台网关 | 接口为纯 GET 只读；上线前在网关加统一鉴权，或在 `app/api/sop.py` 前挂中间件 |

### 5.2 幂等口径（两层防线）

重投可能发生在两个位置，各由一层唯一约束挡住，判定都在库层：

| 位置 | 约束 | 效果 |
| --- | --- | --- |
| 收件层 `sop_domain_event.event_id` | 唯一索引 `uq_sop_domain_event_event_id` | 生产方重投、上游补发在**写入那一刻**被 `on conflict do nothing` 吞掉，队列里不长重复行 |
| 消费层 `sop_trigger_log` | 部分唯一索引（条件 `result in ('started','skipped')`） | 已经处理过的事件被重新置回 pending 时，**不会起第二个实例** |

收件层的写入统一走 `app/sop/events/ingest.py` 的 `ingest_event()`（`scripts/emit_event.py`
与测试都走它）：重复投递返回 `ingested=False`，不报错也不产生第二行。两层缺一不可——
只做消费层，重投会让队列堆积无意义的重复消费；只做收件层，事件被人工置回 pending 时会
起第二个实例。

`sop_trigger_log` 上那条**部分唯一索引**：

```sql
create unique index uq_sop_trigger_log_event_id_ok
  on sop_trigger_log (event_id)
  where result in ('started', 'skipped');
```

写终态日志用 `insert ... on conflict (event_id) where result in ('started','skipped')
do nothing returning id`：**返回 0 行即判定重复**，既不重复写日志也不重复启动实例。
判定完全在库层，不靠应用先查后写（那在并发下必然漏）。

`result='failed'` 不参与唯一索引：每次失败尝试各留一行，保留 1/2/3 次尝试的完整历史。

**实例启动失败会连带回滚 started 日志**（同一个 SAVEPOINT）：否则重试时会因为
「已有终态记录」被误判成重复投递，实例永远补不上 —— 这是 `test_third_attempt_success`
覆盖的场景。

### 5.3 重试与死信

| 阶段 | 行为 |
| --- | --- |
| 单次失败 | 写一条 `result=failed` 日志（带 `error_reason`）、`attempts` 自增，事件退回 pending |
| 第 3 次失败 | 写 `result=deadletter`，`sop_dead_letter` 落一条（同一 event_id 唯一），事件状态置 deadletter |
| 死信之后 | 消费者不再领取（`status='pending'` 的过滤把它排除了）；需要重放时人工把状态改回 pending |
| 重试间隔 | 立即重试（无退避），由批次节奏控制；退避策略留接口位 |

`max_attempts` 可配（环境变量 `SOP_MAX_ATTEMPTS`，默认 3）。

---

## 6. 查询接口

### `GET /api/sop/trigger-logs`

| 参数 | 类型 | 说明 |
| --- | --- | --- |
| `result` | 可重复 | `started` / `skipped` / `failed` / `deadletter` |
| `event_name` | string | 事件名精确匹配 |
| `event_id` | string | 事件 id 精确匹配 |
| `trigger_id` | string | 触发器 id |
| `org_id` | uuid | 组织 |
| `from` / `to` | ISO 时间 | `created_at` 闭区间（**含等于**） |
| `page` / `page_size` | int | 默认 1 / 50，上限 200 |

返回 `{total, page, page_size, items[]}`，`items` 里带 `result` / `reason` /
`error_reason` / `attempts` / `instance_id` / `matched_condition`。
`result` 传非法值返回 422（不静默按全量返回）。

### `GET /api/sop/trigger-logs/{event_id}`

按事件 id 拉**全部**处理记录（含 1/2/3 次失败与最终死信），排查「某条事件到底发生了什么」
用这个；返回 `{event_id, attempts, items[]}`，无记录返回 404。

---

## 7. 业务表约定

四张表都含 `id(UUID)` / `org_id` / `site_id` / `created_at` / `created_by` /
`updated_at` / `deleted_at`（软删除）。本单不涉及金额字段；扩展商机金额判定时按平台
约定以「分」存整数（`opportunity.amount_cents` 已是这个口径）。

---

## 8. 测试

| 文件 | 覆盖 | 用例数 |
| --- | --- | --- |
| `tests/test_conditions.py` | AC1：条件满足启动 / 不满足 skipped / gte 边界 / 多条件 AND | 6 |
| `tests/test_idempotent.py` | AC2：收件层去重、同 id 两次单实例、置回 pending 不起第二个、并发、内容同 id 不同 | 6 |
| `tests/test_deadletter.py` | AC3：3 次失败进死信、死信不再领取、第三次成功不进死信 | 3 |
| `tests/test_operator_reject.py` | AC4：六运算符语义、8 个非法运算符、坏配置不影响队列、源码无解释器调用 | 25 |
| `tests/test_consumer_concurrency.py` | AC5：3 消费者各处理一次、查询接口过滤与分页 | 3 |
| `tests/test_config_source.py` | 配置来源：只读环境变量、缺失即报错、坏 JSON 与顶层非对象被拒 | 4 |
| `tests/test_offline_logic.py` | **不需要数据库**：运算符语义与空值口径、非法运算符、配置加载、两条幂等 SQL 的编译文本、迁移里的唯一约束 DDL、源码无解释器调用 | 28 |
| 合计 | | **74**（参数化展开后；不设数据库连接串时 28 个离线用例仍会跑） |

原始输出与每条 AC 的取证见 `docs/checks/`；按 AC 汇总的可读报告由 `scripts/build_reports.py`
从这些日志现算生成（`reports/ac1-conditions.txt` … `reports/ac5-consumer.txt`），
数字不手写，输入日志缺失会直接报错退出。

### 8.1 端到端演示（不装测试框架也能看结果）

```bash
export SOP_TEST_DATABASE_URL='postgresql+psycopg://<user>:<password>@<host>:5432/<db>'
python scripts/demo_scenarios.py
```

一次跑完四条 AC 的场景，输出 JSON（原始输出见 `docs/checks/demo-scenarios.json`）：
AC1 一条 started 带 instance_id、一条 skipped 带 reason；AC2 同一 event_id 经收件层
投两次（第二次 ingested=False，表里只有 1 行）、实例数 0→1，再把事件置回 pending 重跑判
duplicate=1；AC3 缺字段事件 3 条 failed + 1 条 deadletter、事件状态 deadletter、同批合法
事件仍 started；AC4 八个非法运算符全部被拒。

```bash
# 只校验配置，不连库
python scripts/check_config.py
```
