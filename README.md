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

运行独立合成回调入口 `python -B -m call_chain fixtures/call-chain.json`：三次逐笔的实际处理与结果写入可选 SQLite（第二个参数为库路径，缺省 `:memory:`），输出与改造前逐字节一致。

## 完整开单链（call_chain 链模式）

`registry.resolve` 仍是“单次请求按操作、输入类型、启用状态与 `(rank, id)` 优先顺序选首个回调”的原语，`dispatch.invoke` 仍运行首个匹配并冻结首个成功回执，原 `fixtures/call-chain.json` 的三笔调用不变。

新增的开单链在同一套回调上增加**命名空间维度**与**整案承诺边界**，状态全部落在本地 SQLite：

- **宣告**：`registry.announce_openers(handlers, {'type':'code','value':'007'})`（或 `dispatch.declare_open`）在接受开单前公布每个启用 opener 可能返回的 `(type, namespace)` 集合。宣告是纯选择，不执行回调、不写回执。
- **实际句柄**：`dispatch.open_case(..., authorization=..., choose=...)` 由合成业务方在 opener 实际执行时选择命名空间（`choose` 必须在宣告集合内，否则 `namespace_not_declared`）。opener 经真实 `registry.handle` 执行；调度器此时才知道实际句柄 `{type, namespace, value}`。
- **两端兑现**：`dispatch.settle_case(db, handlers, case_id)` 先按实际句柄的**类型+命名空间**解析 `board` 与 `journal` 两个当前启用回调，再各自真实执行；每份回复都校验类型、命名空间与句柄值（同类型的北/南回执不能拼用，违例 `terminal_namespace_mismatch`）。两份终端回执与正式完成回执在同一事务提交；任一不符在提交前拒绝，不留部分终端完成。已完成案重复 `settle_case` 只回放冻结回执（`replayed: true`），不再执行回调。
- **回读**：`dispatch.inspect_case(db, handlers, case_id)` 同时给出开单时快照 `routes_at_open`（宣告当时的末端可用性）与按当前注册表计算的 `routes_now`（此刻能否实际办理），以及暂存凭证、终端回执和完成回执；`fetch_staging(db, token)` 单独查询原码暂存凭证。

`fixtures/call-chain.json` 的演练注册表（同一初始注册表、同一 `007` 输入）包含两份相互独立的业务授权：

| 授权 | opener | 宣告的实际返回 | 承诺与提交边界 |
| --- | --- | --- | --- |
| `numeric`（班组实数报工） | `open-numeric`（`behavior: integer`） | `shared-count/北`，实际值整数 `7` | 开单前 `registry.preflight` 必须覆盖该 opener 宣告的**所有**分支且两端路线齐备；否则 `commitment_route_incomplete`，opener 不执行、无案行。不产生暂存凭证；成功后查到整数 `7` 与北两端结果。 |
| `preserve`（票据岗原码保留） | `open-canonical`（`behavior: preserve`） | `shared-code/北` 或 `shared-code/南`，值始终为字符串 `007` | 允许开单并签发一张业务可见、可查询的 `STG-<case>` 原码暂存凭证（仅证明已取得原码句柄）。北句柄两端齐备可直接正式完成；南句柄初始只有看板 `board-code-south`、记载 `journal-code-south` 禁用，故只成立暂存；合法加入南记载能力后必须对**同一 case、同一句柄、同一凭证**续作，禁止另开新案替换。 |

`open-local`（`local-code/本地`）不属于任一链授权，仍是原逐笔入口 `P` 的首选；它只有 `board-local` 可接，`journal` 对 `local-code` 无处理者，单独走原始首选或只按型别凑处理者都无法兑现整案。

时序回归：

```sh
python -B -m unittest discover -s tests -t . -v
python -B -m call_chain.drill fixtures/call-chain-drill.json drill.sqlite
```

`tests/test_call_chain_chain.py` 用内存库与文件 SQLite 覆盖：宣告不落回执、整数 7 正北完成、原码北完成且暂存凭证留存、北案被替换为同型同值南命名空间记载回复时原子拒绝伪合并、缺末端时提交前挡住、numeric 移走 `journal-count` 后开单前拒签（opener 零调用）、preserve 南暂存→启用 `journal-code-south`→同一暂存续作完成、以及文件库多次重开后原 `P` 与原完成链可查且各只完成一次、暂存未完成案不被计作完成。`call_chain/drill.py` 按 `fixtures/call-chain-drill.json` 的 26 步脚本在 SQLite 上执行同一时间线并逐断言校验，退出码 0 表示全部预期成立。
