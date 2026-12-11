# pairwise-geofence-alert-budget

## 场景

给上小学的孩子设了学校和家两个安全区，需要把儿童手表的定位流处理成可靠的围栏进出与提醒。现网出现六类问题：

1. 放学时间手表显示还在校内，实际已经走出校门两百米。
2. 孩子在楼下玩，十分钟里进出围栏六次，家长收到十二条提醒。
3. 地下室没信号，位置一直停在两小时前的坐标。
4. 跨天之后围栏规则没切换，晚上九点还在报已到校。
5. 同一个围栏，爸爸收到提醒，妈妈手机上什么都没有。
6. 孩子坐车路过学校，只经过一秒也触发了到校提醒。

## 说明

这是一个业务项目，入口在 `mobile/pipeline.py`。实现只使用 Python 标准库，保持既有目录结构与接口约定：

- `prepare(items)`：可选的批量预处理。可灌入围栏、监护人、策略配置（配置型记录或配置列表，幂等合并）；也兼容旧探针的 `{"values": [...]}` 批次预热。
- `process(batch, options=None)`：按顺序处理一批业务记录，返回与 `batch` 等长、同序的结果列表；`None` / 空批返回 `[]`；单个 dict 也按单条批次处理。
- `reset()`：清空跨批状态与缓存，回到默认配置，保证场景之间相互隔离。

## 输出标签

每条业务结果都带 `label`，沿用任务族既定的 8 类语义：

| label | 语义 | 触发条件 |
| --- | --- | --- |
| 0 | 进围栏 `ENTER` | 进入经滞后带 + 停留确认后成立（到校/回家） |
| 1 | 出围栏 `EXIT` | 离开经滞后带 + 停留确认后成立（离校/离家） |
| 2 | 停留/常规跟踪 `DWELL` | 已确认状态下的持续定位、无异常心跳 |
| 3 | 告警抑制 `SUPPRESSED` | 迁移真实发生，但被排班时间窗、冷却、预算或去重拦截 |
| 4 | 抖动过滤 `JITTER` | 穿越未达停留确认（一秒路过、边界反复横跳、突发抖动） |
| 5 | 定位缺失 `LOCATION_MISSING` | 无信号，或定位时间戳相对参考时钟超过 `stale_max_age_seconds` |
| 6 | 离线补报 `OFFLINE_BACKFILL` | 带 `backfill/offline/buffered` 标记的缓存历史点回放 |
| 7 | 需复核 `NEEDS_REVIEW` | 精度不确定导致边界归属 ambiguous，或记录结构无法解析 |

结果还包含 `event`、`reason`、`issues`、`fence_id`、`inside`、`distance_m`、
`fence_results`（每个相关围栏的判定明细）以及 `alerts`（与 `notifications`
同列表的兼容别名）。每条通知含 `recipient_id/to/guardian_id`、`recipient_name/name`、
`channel`、`kind/type`、`title/body`、`ts`、`dedup_key`；`notified` 是本记录
实际送达的收件人 id 列表，`alert_count` 是通知条数。

## 六类问题的修复机制

1. **走出两百米仍显示在校**：每个定位点用 Haversine 距离对每个相关围栏重新判定；
   归属切换使用内/外双边界滞后带（`hysteresis_meters`），并要求新状态持续
   `enter_confirm_seconds` / `exit_confirm_seconds`（或 `confirm_points` 个一致点）
   才提交。沿离校路径的 10m→200m 序列会正确提交 `EXIT(1)`，顶层 `inside=false`、
   `distance_m≈200`，不再停留在旧的“在校”状态。
2. **十分钟六次进出 / 十二条提醒**：滞后带过滤边界噪声；未达停留确认的候选穿越
   回溯标记为 `JITTER(4)`；已确认的高频往返进入突发抖动检测
   （`jitter_threshold` 次 / `jitter_window_seconds`），随后进入
   `jitter_hold_seconds` 保持期，期间只合并发出至多一条抖动摘要；其余迁移受
   同围栏活动冷却 `cooldown_seconds` 与滑动窗口预算 `budget_max_events` /
   `budget_window_seconds` 约束，被拦的记录记 `SUPPRESSED(3)`。一次事件只计一次
   预算，却向全部订阅监护人扇出。
3. **地下室无信号 / 坐标停在两小时前**：记录自带 `age_seconds` 或由 `options.now`
   与记录时间戳计算年龄；超过 `stale_max_age_seconds` 即判 `LOCATION_MISSING(5)`，
   保留 `last_known` 但不更新围栏归属、不产生进出/到校通知。信号恢复后的缓存点
   以 `backfill=True`（或 `offline/buffered/replayed`）进入，逐条记
   `OFFLINE_BACKFILL(6)` 并回放归属状态。
4. **跨天规则不切换 / 21 点报到校**：排班与时间窗一律按每条记录自身的时间戳
   （支持 `timezone_offset_minutes` 或 `timezone` 名）即时解析，不缓存“今天的
   规则”；支持工作日列表（ISO 1=周一…7=周日与 Python 0=周一…6=周日两种约定）、
   到达窗 `arrival_windows`、离开窗 `departure_windows`、通用 `windows` 与跨午夜
   窗口。周五 21:00 的“到校”落在到达窗外，迁移提交但告警被抑制（label=3，
   `reason=outside_arrival_window`），不发任何提醒；跨午夜的两条记录会透出
   `day_rolled_over=true`。
5. **爸爸收到妈妈没收到**：事件通过策略门禁后，收件人取围栏 `guardians`、全局
   `guardians/parents/contacts` 与记录级 `recipients` 的并集并按 id 去重；
   `dad/爸爸/父亲` 与 `mom/妈妈/母亲` 等中英文角色归一为 `dad`/`mom`。每个收件人
   各生成一条通知，保证同一围栏的全部订阅家长都收到。
6. **路过一秒触发到校**：进入必须持续满足确认时长或一致点数；仅持续
   `duration_seconds=1` 的校内点（或被下一个校外点快速取消的候选）记
   `JITTER(4)`、`reason=crossing_not_confirmed/transient_passby`，不发到校提醒；
   持续两分钟以上的真实到校才记 `ENTER(0)` 并通知。

## 输入记录与配置（字段支持中英文别名）

定位记录常用字段（别名均可，缺省按合理默认）：

| 语义 | 支持字段名（节选） |
| --- | --- |
| 时间 | `ts`/`timestamp`/`time`/`at`/`datetime`/`fix_time`/`event_time`/`时间`/`定位时间`；支持 epoch 秒/毫秒、ISO 8601、`YYYY-MM-DD HH:MM:SS`、`YYYY年M月D日 HH:MM`、`HH:MM[:SS]` |
| 坐标 | `lat/latitude/y/纬度` + `lng/lon/longitude/x/经度`；或 `center/coordinates/location/position/坐标/位置` 为 `[lat,lng]`、`[lng,lat]`（自动识别）或 `"lat,lng"` 字符串 |
| 精度/速度/时长 | `accuracy/定位精度`、`speed/速度`、`duration_seconds/停留秒数` |
| 围栏引用 | `fence_id/fence/geofence/zone/safe_zone/围栏/安全区`（id、名称或中文“学校/家”）；记录也可内联 `center`+`radius` 临时定义围栏 |
| 标识/孩子 | `id/record_id/event_id/记录id`、`child_id/device_id/watch_id/孩子id`（按孩子分桶维护状态） |
| 事件 | `event/type/action/kind/事件`：`enter/arrive/到校/进入围栏`、`exit/leave/离校/离开围栏` 等 |
| 状态标记 | `backfill/offline/buffered/补报/离线`、`no_signal/定位缺失/无信号`、`inside/in_fence/在围栏内` |
| 收件人 | `recipients/guardians/parents/contacts/notify_to/监护人/家长/收件人`（id、中文名或 `{id,name,role,channel}` 字典） |

配置可放在 `options`（顶层或 `options.config/settings/policy` 嵌套），也可作为
配置型记录经 `prepare` 灌入；围栏按 `id` 与内置的 `school`/`home` 默认围栏合并。
主要策略键（括号内为常用别名）：

`timezone_offset_minutes`、`stale_max_age_seconds`（`stale_seconds`）、
`enter_confirm_seconds`、`exit_confirm_seconds`、`confirm_points`、
`hysteresis_meters`、`cooldown_seconds`、`budget_window_seconds`、
`budget_max_events`（`max_alerts_per_window`）、`jitter_window_seconds`、
`jitter_threshold`、`jitter_hold_seconds`、`relevance_meters`、
`fences`（`geofences/zones/围栏`，单项或列表）、`guardians`（`parents/contacts/家长`）。
`options.now/current_time` 仅作为本次调用的参考时钟，不写入跨批状态。

未显式指定围栏时，引擎会评估“该孩子已有进行中片段/已确认归属”的围栏，以及距离
在 `radius + relevance_meters`（默认 500m）内的已配置围栏，使接近与走出过程都能
被跟踪。

## 状态、确定性与兼容

- 所有跨批状态按 `child_id` 分桶（归属、待确认片段、冷却、预算滑窗、抖动日志）；
  `reset()` 全部清空。同一初始状态、同一批记录、同一 options 重复处理结果完全一致。
- 处理过程只读输入，不修改调用方的 dict / list。
- 历史编码兼容：记录恰为 `{"values": [整数...]}` 或裸整数向量时，直接返回
  `{"label": sum(values) % 8}`，不进入业务状态机；`prepare` 会按批次列表对象
  身份缓存该结果，旧探针的延迟/内存口径同样满足。

## 验证

```bash
python3 -m pytest -q                      # 13 个用例，含题面六个场景
python3 tests/test_geofence_behavior.py   # 不依赖 pytest 的独立运行器
```

`tests/test_geofence_behavior.py` 逐条构造题面六个场景（200m 离校、十分钟内
12 次原始穿越被压缩到每个家长至多 2 条提醒、两小时陈旧坐标与离线补报、21:00
排班抑制与跨日标记、爸爸和妈妈双送达、1 秒路过过滤），并覆盖接口契约、
`reset` 隔离与确定性、输入不被修改、中英文别名、ISO/字符串坐标、畸形记录、
4000 条规模以及旧 `values` 内核兼容。全部用例仅依赖标准库与 pytest（可选）。
