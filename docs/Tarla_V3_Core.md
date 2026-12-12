# Tarla V3 交付核心

V3 将需求、工作分配、工件和验收分开记录。主管节点维护权限与状态，成员从已授权步骤中选择工作。沿用本机的 tarlad、botflow.yml、七态 Action、SQLite、同步游标和 tarla ctl。无需启动额外模型或服务。V3 首版只接入主管兼执行节点上的本地 Bot，单独的界面和跨机交付不在本次范围内。

## 从一次交付开始

请在隔离的工作空间配置本地 Bot。下面假定已有一个名为 builder 的 Bot，其命令能调用 tarla ctl。凭据使用既有的工作空间配置。创建本身不启动模型，launch 才会运行配置的命令，可能消耗该命令的实际额度。

```sh
tarla ctl --json delivery --input - <<'JSON'
{"action":"create","id":"example","op_id":"create-1","mode":"open",
 "goal":"核对构建产物清单","acceptance":"每个条目都能在本地找到对应文件",
 "members":["builder"],"max_launches":2,
 "steps":[{"id":"scan","objective":"逐项列出核对结果","scope":"@read","after":[]}]}
JSON

tarla ctl --json delivery --input - <<'JSON'
{"action":"launch","id":"example","op_id":"run-1","requirement":1,"bot":"builder"}
JSON

tarla ctl --json delivery --input - <<'JSON'
{"action":"get","id":"example"}
JSON
```

上述命令对应 POST /v3/delivery，单次输入上限 128 KiB。get 读取当前看板。变更返回操作回执，步骤回执只包含本次涉及的步骤。每次变更都要提供独立 op_id，除 create 外还需当前 requirement。同一交付内，原调用者使用同一键和等价 JSON 可重读原回执，改参冲突返回 409。Worker 的运行凭据失效后无法再读取。使用 /v1/sync 或 /v1/events 观察 delivery_changed，再按 id 刷新看板。

| 调用方 | 动作 | 约束 |
| --- | --- | --- |
| 工作空间所有者 | create、launch | 1 至 32 个成员，1 至 64 个步骤。每份交付默认最多启动 16 次，允许设为 1 至 128。改需求不重置预算。启动与登记在同一事务提交 |
| 已绑定的运行 | claim、renew | 指定 step。认领回执含 epoch。租期 15 分钟，后半程可带 epoch 续租。过期拒绝提交，旧进程终止前保留写锁 |
| 已绑定的运行 | fact、propose | 用 text 报告事实，记录来源。open 允许用 proposal 追加不指定执行者的只读步骤 |
| 当前持有者 | submit、fail、release | 带 step 和 epoch。提交的 artifact 是最多 32 KiB 的 UTF-8 文本。失败或交还需 evidence，进程终止后才可重领 |
| 工作空间所有者 | check、recover | 独立验收或处理遗留的未提交认领。均须等待原运行终止并提供 step、epoch 和 evidence |
| 工作空间所有者 | edit、cancel | 先停止所有关联运行。edit 更新 goal 和 acceptance，递增需求版本，清空本版事实和旧验收，保留步骤定义与历史请求。完整验收或取消后关闭交付 |

single 限一人。assigned 为每一步指定 assignee。ordered 由成员依次认领，前面步骤必须全部通过。open 对已满足依赖的工作开放认领。after 只能引用前面已声明的步骤。scope 使用 @read 或小写 ASCII 相对路径。src 与 src/lib.rs 互斥，src2 可并行。锁覆盖同一工作空间的 V3 交付，提交后保留到验收。Bot 一次运行最多认领一个步骤。路径是合作约定，操作系统账户、目录权限、网络与命令隔离仍由执行环境负责。只使用可信的本地命令。

## 用独立证据收口

Worker 在运行内用下列 JSON 依次调用同一命令。epoch 取自认领回执。TARLA_TOKEN 由守护进程注入，身份和权限不能用请求字段指定。

```json
{"action":"claim","id":"example","op_id":"claim-1","requirement":1,"step":"scan"}
```

```json
{"action":"submit","id":"example","op_id":"submit-1","requirement":1,"step":"scan","epoch":1,"artifact":"核对结果原文"}
```

所有者侧的现有验收程序读取实际工件，独立计算 SHA-256 并运行检查。调用 check 时带上本次提交的 requirement、step、epoch、submit_rev、sha256，加上实际 ok 布尔值、exit_code 整数和 evidence。仅当运行成功、退出码为 0 且明确通过时接受。Core 核对凭据和版本，证据的真实性依赖所有者侧的检查程序。指向外部文件的文本只覆盖该文本，文件内容需由检查程序另行核验。验收不触发合并、部署或其他外部动作。

V2 的 verify_before_done 命令也需正常退出并返回含布尔字段 passed 的 JSON 对象。升级前应检查旧验证器。V3 不静默换引擎或自动重试。若进程失联，保留现场，先查明原运行及外部动作的真实状态。max_launches 只约束启动次数，模型费用仍由执行器管理。

## 批量读取

```sh
tarla ctl --json recent --input - <<'JSON'
{"requests":[{"id":"a","conversation_id":"bot:builder","turns":8},
             {"id":"b","conversation_id":"bot:builder","turns":8}],"compact":true}
JSON
```

POST /v3/recent 只接受工作空间所有者凭据。在一次读事务内按会话和回合数复用窗口，默认返回完整 messages。compact 为 true 时，重复窗口的 same_as 直接指向本批首条完整请求的 id，顺序不变。reuse 为 false 可关闭查询复用作对照。缓存随请求释放，snapshot_rev 是同步游标。单批最多 10,000 个不同请求编号，单窗口最多 100 回合、256 KiB，输入 2 MiB，响应和展开结果各 24 MiB。最多两个并发读取，缓存最多 128 项、2 MiB。超限拒绝，独立新任务不会凭空减少。

## 验证

```sh
cargo build --workspace --locked
cargo test --workspace --locked
python3 tests/v2_botflow_e2e.py
python3 tests/v3_delivery.py
python3 tests/v3_read.py
```

Python 测试在 Linux 的临时工作空间运行本地进程，覆盖交付、争抢、换人、重启、幂等、验收、授权和批量读取。

## 升级和回退

1. 首次升级前，先停止接收新任务，排空或隔离在途运行，停止相关守护进程及其他写入者。按节点保留完整工作空间、关联配置和原版二进制。副本沿用原权限，妥善保管私钥和凭据。校验副本可读，勿在同一网络上同时启动两份主管身份。
2. 从原主线（53d8fc4）升级时，V2 的迁移将 SQLite user_version 从 5 升到 6。V3 只增表，沿用版本 6。先在隔离副本核验消息、工作空间身份和任务，再切换。
3. 回退到 V2（0757c62）时，先停写、停机、保存当前状态，再切回配套程序。V2 不维护 V3 的认领锁。恢复 V3 前需核对工作目录、外部动作和未完成的交付。
4. 回退到原主线时，单独保留升级后的完整副本，恢复升级前的工作空间和程序。旧主线无法打开版本 6。不要手改版本号或混用新旧数据库、WAL 和共享内存文件。
5. 重新启用新版本时，先核对两份副本之间的新增工作，再从相应的完整副本启动。回退不会自动合并两边历史，也不会撤回已发生的外部操作。
