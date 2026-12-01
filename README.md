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

## Offline broker delivery exercises

`python -B -m delivery_ops due fixtures/delivery-due.json` selects due scheduled messages. Additional commands `batch` and `dispatch` model ordered handler batches and subscriptions at emission time. `tests/test_delivery_ops.py` has local synthetic inputs for all three workflows.

### Quarantined batch recovery

A FIFO `batch` that cannot apply one message still quarantines the whole batch with its balance untouched. `recover` no longer forces a full resend: it plans one executable flow inside the scope signed by the duty holder and then runs that flow through the same real handler path (`delivery_ops/handler.py`). A quarantined batch holds at most eight messages.

- Messages flagged `"movable": true` may be inserted at any legal position; the others keep their receipt order. Explicit `before` pairs (for example `[["A", "B"]]`) stay binding whenever both endpoints are selected, so a dependency is never executed after the item that depends on it is skipped.
- `contract.kind = "full"` is the flow-duty cleanup contract: every quarantined message must run in one atomic transaction. If no legal order keeps the balance inside each step limit, the contract is refused with `ok: false` and nothing is journaled.
- `contract.kind = "reserved"` with an integer `reserve` is the balance-protection contract: the largest feasible scope whose closing balance reaches the reserve closes this shift; the rest stays quarantined for the next shift. Failure codes distinguish `illegal_order`, `balance_out_of_range` and `reserve_unreachable`.
- Plans are found by replaying candidate sequences step by step through `handler.apply` — never by trying each item from the original balance and never by approving an intermediate violation from the final net delta. Every committed step calls the real handler again, so changing a message `limit` changes what recovery can actually close; if the signed plan becomes infeasible, an alternative legal plan is searched before refusing.
- With `--ledger PATH`, FIFO batches, recovery transactions and per-step balances are durably journaled (atomic temp-file replace). A recovery only moves the committed balance at close time; a process that vanishes beforehand leaves a `prepared` entry that the next ledger open rolls back, so a retry never applies a step twice. `history` returns a batch's committed records with the balances confirmed at that batch's time, never overwritten by the current net balance.

```sh
python -B -m delivery_ops batch fixtures/delivery-batch.json --ledger journal.json
python -B -m delivery_ops recover fixtures/delivery-recover.json --ledger journal.json
python -B -m delivery_ops recover fixtures/delivery-recover-reserved.json --ledger journal.json
echo '{"batch_id":"Q"}' > history.json
python -B -m delivery_ops history history.json --ledger journal.json
```

For the synthetic four-item batch B(-5,10), C(+4,10), A(+2,10, movable), D(+3,6, movable) starting at balance 4 with `A` before `B`, the full contract closes A,B,D,C at 8; the reserved-9 contract closes A,C at 10 and leaves B and D quarantined (no three-item legal scope reaches 9). Lowering D's limit to 3 makes the full contract unsatisfiable; lowering C's limit to 9 makes the reserved contract close the alternative order C,A at 10. `tests/test_recovery.py` covers both contracts, both limit changes, precedence and lower-bound refusals, and crash-before-close retry.
