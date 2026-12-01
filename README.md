# 消息契约演进闸 · schema-relay

铁路场站的到达通知同时供老版看板与新版业务终端消费。生产者升级之后，留存窗口内的旧通知仍可能被重放。值班员要决定新窗口能否开启、旧值能否重构为合法新值，以及撤回一份重构证据会影响哪些路线。

需要 Python 3.11+。从仓库根目录运行，包直接从源码导入。

```sh
python -B -m schema_relay --db relay.sqlite demo
python -B -m schema_relay --db relay.sqlite audit
python -B -m schema_relay --db relay.sqlite state
python -B -m unittest discover -s tests -t . -v
```

`demo` 适合空库。每个子系统也有可在独立空库上运行的正常和失败 fixture。

```sh
python -B -m schema_relay --db contracts.sqlite contracts fixtures/contracts_normal.json
python -B -m schema_relay --db contracts.sqlite contracts fixtures/contracts_failure.json
python -B -m schema_relay --db bridge.sqlite bridge fixtures/bridge_normal.json
python -B -m schema_relay --db bridge.sqlite bridge fixtures/bridge_failure.json
python -B -m schema_relay --db windows.sqlite windows fixtures/windows_normal.json
python -B -m schema_relay --db windows.sqlite windows fixtures/windows_failure.json
```

## 输入与结果

`apply PATH` 接收混合命令，子系统入口接收该域操作。文件是按收据顺序执行的 JSON 数组。每项包括字符串 `id`、操作 `op` 和 JSON 对象 `data`。相同收据与规范化内容返回先前结论，内容冲突以退出码 2 终止批次。业务拒绝输出 `ok: false` 与 `code`，后续收据仍可执行。纠正输入后使用新收据，原失败原样保留。SQLite 在每条收据上将业务写入与原始输入、结果同事务提交。`audit` 在独立空库中重算决定和每张业务表。决策或物化表不一致时返回退出码 1。

## 合同登记与直投

- `declare` 接收 `subject`、`principal`、正整数 `rev`、`role` 和 `shape`。字段字典 `shape.fields` 以规范名为键。`type` 支持 `boolean`、`integer`、`number`、`string`、`{"enum":[...]}` 和 `{"list":...}`，`required` 缺省为真。整数拓宽为数值，枚举必须是读方允许集合的子集，列表对子类型递归比较。布尔是独立类型。
- 双方可声明 `aliases`。别名只参与投影匹配，生产者 `sample` 的 `payload` 必须使用规范名。一个目标同时命中两个源字段时，路线拒绝。消费者可声明类型合规的 `default`，它用于确实缺失的值。输出来源区分 wire 与 default。
- 生产者可给字段声明 `owner`。只有 `shape.audience` 等于该 owner 的消费者能获取它。公共消费者声明了匹配私有字段时，直投以 `private_match` 拒绝。删除字段、改别名或更新读方版本都保留相应身份边界。`sample` 的 `tick` 是原始发出时刻，样本独立保存在 `wire_samples`。

## 重构审批

`draft_bridge` 提交 `bridge`、生产者/消费者版本引用、双方的 `source_shape` 和 `reader_shape`，以及按目标字段索引的 `assignments`。每项支持 `literal`、`from`、可选源字段的 `fallback` 或对有限枚举的全域 `enum_map`。编译先检查目标类型和源字段受众。`attest_bridge` 要求 `payload` 和 `expected` 逐值相符。引用可缺失源字段时，`approve_bridge` 要求其出现和缺失各有样本。通过的桥绑定双方规格摘要和证据摘要；`revoke_bridge` 关闭其使用权限。桥可独立用规格工作副本测试，激活时必须和登记版本指纹完全一致。

## 窗口与投递

`reserve` 指定 `window`、`role`、合同引用和 `start`、`stop`，生产窗口还可指定 `retain`。窗口均为左闭右开。`cancel` 释放尚未激活的预约。`activate` 从每个未过期相对窗口计算生产者与消费者版本对，包含已停产但仍可回放的生产窗口。每对要求全类型直投或已证实的桥。一次失败不持久化任何局部路线。激活后的投递验证两个窗口、发出与投递时刻以及样本版本，随后使用固化路线写入投递和字段来源。撤回后旧路线暂停，新批准的桥由下一个合格窗口固化。

演示中 `yard1` 已停产且仍可回放，`yard2` 的成功直投不足以开启 `board2`。重构将旧 `held` 显式映射成 `paused`，对旧缺失优先级使用桥默认值 `2`。撤回后 `board2` 仍持原证据，`board3` 在下一个窗口使用新批准的桥，内部 `station_token` 始终留在原始样本里。

## 运行边界

按单主题模拟站点合同。时间、身份与审批由本地合成收据提供。源库包含原始载荷和私有原始字段，业务可见性约束只作用于投递结果。消费者只接收声明字段。桥按单跳工作，类型模型限于声明的 JSON 代数。审计校验可复现性和物化状态，信任原始收据库。

## Local broker operations

Run `python -B -m broker_ops allow fixtures/broker-allow.json` to exercise a producer credit budget. `python -B -m broker_ops --help` lists the consumer assignment, keyed segment compaction, replica-promotion, deletion-barrier rebuild, read-back and whole-segment reclaim operations. `tests/test_broker_ops.py` exercises each operation with local synthetic messages.

### 带删除屏障的分区重建（S1–S3 与断线旧票）

合成案情固定为：物理段 `S1` 含 `K=booked@10`、`J=ready@11`；`S2` 含 `K` 删除墓碑（`value: null`，删除屏障）`@14`；`S3` 含 `K=reopened@19`。新版看板已处理到水位 14，读到 K 缺失、`J=ready@11`；旧看板在刻度 12 领取了 S1 读取票 `T-OLD`（带部分导入进度）后断线。压缩设备只能整段删除，并用同一次原子安装切换一份替代物；`J` 必须被完整保留。

`broker_ops/segments.py` 的 `segment_members`/`read_segments` 读出每段的成员记录、键与所占 offset 位置（可覆盖位置）；`broker_ops/compaction.py` 据此决定替代物验证与整段回收。每个读取方只能进入一个在某刻度上完整压缩出的重建截面（墓碑保留为删除屏障），旧段的 `booked` 不能与已完成删除的新水位拼接。

两种合法合同任选（`fixtures/broker-rebuild.json` 同时跑两条，回归两条都验）：

1. **兑现旧领取票（`redeem`）**：看板负责人要求兑现 `T-OLD`，系统在刻度 12 物化完整截面 `SEC-T-OLD-CUT-12`，旧票经实际读取入口读到 `K=booked@10`、`J=ready@11`；提交新水位前必须显式 `advance` 应用 `S2` 删除（`applied` 记录 offset 14 的墓碑），此后按 14 读到 K 缺失、J=ready@11。
2. **数据负责人重建授权（`authorized_rebuild`）**：`GRANT-DATA-01` 必须含 `authorized: true`、精确 scope `migrate_ticket_across_deletion`、指名原票 `T-OLD`、授权人 `data-owner` 且目标刻度 14 确实跨过 K@14 屏障。普通重连不带授权而试图跨删除基线会被拒（`rebuild_authorization_required`）。授权迁移把**原票 id** 绑到跨删除完整截面 `SEC-T-OLD-MIGRATED-14`，恢复后只能读到 K 已删除、J=ready@11，截面中不存在 `booked`；直到下游正式应用 19 才读到 `K=reopened@19`。

压缩切换流程对两条合同一致：先暂存只写 K 墓碑、漏掉 J 的 `R-BAD` → 校验判 `incomplete_replacement`（拼接 booked 与 14 删除的替代物判 `stale_replacement`），禁止准备切换、禁止回收；再由 `build_section([S1,S2], 14)` 完整生成 `R-14 = [J=ready@11, K 墓碑@14]`，校验 `complete`（覆盖位置 `[10,11,14]`）；`prepare_switch` 写切换事务后模拟退出（状态 JSON 序列化后新建 `PartitionRebuild` 并 `recover()`）→ 事务回滚、代次仍为 1、在线清单仍是 `[S1,S2,S3]`、旧票按原截面恢复且无半切换；重新准备并 `commit_switch` 才在一次清单交换中安装 `R-14`（代次 2，在线 `[R-14,S3]`），随后逐段依据成员/位置判定回收 `S1`、`S2` 两个整段，`S3`（位置 19 超出 14 前沿）保留。打开服务后，新看板按水位 14 仍读到 K 缺失、J=ready@11；下游到 19 后才出现 reopened。

交付命令（仓库根目录运行；本机只有 `python3` 时把 `python` 换成 `python3`）：

```sh
# 实际读回：刻度 12 / 14 / 19 三个完整截面，以及旧票 T-OLD 在 12 的领取截面
python -B -m broker_ops read fixtures/broker-read.json

# 完整重建回归剧本：两种合同的真实 K/J 读回、坏替代物拦截、退出恢复、
# 原子切换、整段回收台账、切换后 14 水位保持、19 应用后 reopened
python -B -m broker_ops rebuild fixtures/broker-rebuild.json > /tmp/broker-rebuild.json
python -B -c "import json; d=json.load(open('/tmp/broker-rebuild.json')); c=d['contracts']['redeem']; print(c['readbacks']['old_ticket_at_claim_12']); print(c['compaction']['committed']['active'], c['compaction']['committed']['reclaimed'])"

# 整段回收计划：坏替代物/拼接被拦且无可回收段，完整 R-14 才允许回收 S1、S2
python -B -m broker_ops reclaim fixtures/broker-reclaim.json

# 既有键控压缩（同键末条，None 墓碑保留）
echo '{"records":[{"offset":0,"key":"a","value":1},{"offset":2,"key":"a","value":null},{"offset":1,"key":"b","value":3}]}' > /tmp/compact.json
python -B -m broker_ops compact /tmp/compact.json

# 合成回归（48 个测试，含 tests/test_compaction_rebuild.py 的端到端与子进程命令）
python -B -m unittest discover -s tests -t . -v
```

关键读回结果（`read fixtures/broker-read.json`）：刻度 12 → `K=booked@10, J=ready@11`；刻度 14 → `K=deleted@14（墓碑屏障）, J=ready@11`；刻度 19 → `K=reopened@19, J=ready@11`。`reclaim` 对 `R-BAD` 返回 `incomplete_replacement`（缺 `J`）、对拼接替代物返回 `stale_replacement`，二者 `reclaimable_whole_segments` 均为空；只有完整 `R-14` 返回 `['S1', 'S2']`。
