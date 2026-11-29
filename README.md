# message-broker-segment-index-repair-validator

Broker 日志段（segment）offset 索引修复器。当日志段文件仍然存在、但
offset 索引损坏（部分索引项指向错误物理位置，消费者因此跳过真实消息）时，
本工具根据段日志、可信锚点、索引摘要、日志尾部、消费位点和崩溃事件，计算
可以安全重建的索引范围，并输出错误映射、可恢复范围和重建顺序。

## 本地文件模型

**所有段均为本地文件模型**：工具不连接任何 broker、网络套接字或远程存储，
只读写一个本地段目录中的 JSON 文件。一个段目录包含：

| 文件 | 含义 |
| --- | --- |
| `log.json` | 段内全部消息记录：`offset`、`position`、`size`、`crc_ok` |
| `index.json` | 现有（可能损坏的）稀疏 offset 索引：`offset` / `position` 列表 |
| `index_summary.json` | 索引校验摘要：`checksum`、`checksum_ok`、`entry_count` |
| `log_tail.json` | 日志可读尾部：`valid_end_position`、可选 `valid_end_offset` |
| `consumers.json` | 消费者位点：`consumer_id`、`next_offset`、`epoch` |
| `crashes.json` | 崩溃事件：`seq`、`fsynced_position`、`reason` |
| `anchor.json` | 一个可信的 offset/物理位置锚点：`offset`、`position` |

修复报告写入同目录下的 `repair_report.json`，同样是纯本地文件。

## 输入与输出

纯函数入口（无 I/O，便于测试）：

```python
from index_repair import repair_index

result = repair_index(
    segment,            # List[LogRecord]，段日志记录
    index_entries,      # List[IndexEntry]，现有索引项
    anchor_offset,      # 可信锚点 offset
    anchor_position,    # 可信锚点物理位置
    index_summary,      # IndexSummary，索引摘要/校验和
    log_tail,           # LogTail，日志尾部边界
    consumer_positions, # List[ConsumerCheckpoint]，消费者位点
    crash_events,       # List[CrashEvent]，崩溃事件
)
```

输出 `RepairResult`：

- `errors`：错误映射，每项含错误码、描述以及相关 offset/position；
- `recoverable_start_offset` / `recoverable_end_offset`：可安全重建的
  offset 闭区间，无安全记录时为 `None`；
- `rebuild_order`：按 offset 升序的重建计划，每项标注 `keep`（原索引项
  仍正确）或 `rebuild`（缺失或已损坏，需要按日志重建）；
- `consumer_resets`：修正后的消费者位点；
- `safe_end_position`：安全前缀对应的物理结束字节。

## 处理规则

1. **安全前缀**：依次按 CRC、物理连续性、日志尾部、崩溃 fsync 水位截断。
   取所有崩溃事件中最严格（最小）的 `fsynced_position`，未刷盘的尾部视为
   未确认数据。
2. **重复 offset**：日志中的重复 offset 记录错误，第一条物理记录作为权威；
   索引中的重复/乱序项直接丢弃并记录错误。
3. **索引校验**：逐项与安全前缀中的真实记录比对——
   - offset 在安全前缀中不存在 → `DANGLING_INDEX_ENTRY`；
   - position 不是任何记录起点 → `BAD_INDEX_POSITION`；
   - position 是记录起点但与该 offset 不匹配 → `STALE_INDEX_POSITION`。
4. **可恢复窗口**：锚点校验通过时，窗口为 `[锚点 offset, 安全前缀末尾]`；
   锚点不一致（`ANCHOR_MISMATCH`）或越界（`ANCHOR_OUT_OF_RANGE`）时回退到
   段基 offset。
5. **重建顺序**：窗口内按 offset 严格升序输出；正确项 `keep`，缺失/损坏项
   `rebuild`，保证重建后的索引单调且物理位置来自权威日志。
6. **消费者越界**：同一消费者以最大 `epoch` 的位点为准；位点小于窗口起点
   钳制到起点，大于窗口末尾 + 1 钳制到该上界，并把 epoch 加 1 后输出到
   `consumer_resets`，避免消费者继续跳过真实消息。

### 错误码

| 错误码 | 触发条件 |
| --- | --- |
| `INDEX_CHECKSUM_MISMATCH` | 索引摘要校验和不通过 |
| `BAD_INDEX_POSITION` | 索引项指向不存在的物理位置 |
| `STALE_INDEX_POSITION` | 索引项指向错误记录的物理位置 |
| `DANGLING_INDEX_ENTRY` | 索引 offset 在安全前缀中无对应记录 |
| `DUPLICATE_INDEX_OFFSET` | 索引中出现重复 offset |
| `UNORDERED_INDEX_OFFSET` | 索引 offset 非严格递增 |
| `DUPLICATE_LOG_OFFSET` | 日志中出现重复 offset |
| `LOG_OFFSET_OUT_OF_ORDER` | 日志 offset 非严格递增 |
| `LOG_POSITION_GAP` | 日志记录物理位置不连续 |
| `BAD_CRC` | 记录 CRC 校验失败 |
| `TAIL_CORRUPT` | 记录越过日志可读尾部 |
| `UNCONFIRMED_TAIL` | 记录在崩溃前未 fsync |
| `ANCHOR_MISMATCH` | 锚点 offset/position 互相不一致 |
| `ANCHOR_OUT_OF_RANGE` | 锚点落在安全前缀之外 |
| `CONSUMER_OUT_OF_BOUNDS` | 消费者位点越过可恢复窗口 |

## 运行方式

要求 Python 3.8.2（代码仅使用 3.8 可用的语法与标准库）：

```bash
# 运行全部单元测试
python -m unittest

# 对一个本地段目录执行修复，报告写入 <segment_dir>/repair_report.json
python -m index_repair /path/to/segment_dir

# 同时在 stdout 打印完整 JSON 报告
python -m index_repair /path/to/segment_dir --report
```

也可以通过 `index_repair.storage.write_segment` / `repair_segment` 在
Python 代码中直接生成和修复本地段目录。

## 目录结构

```
index_repair/
  __init__.py      # 公共 API
  __main__.py      # python -m index_repair 入口
  cli.py           # 命令行解析与输出
  models.py        # 输入/输出数据模型
  repairer.py      # 纯函数修复引擎（错误映射、窗口、重建顺序）
  storage.py       # 本地 JSON 段文件读写
tests/
  helpers.py
  test_index_corruption.py     # 索引损坏、部分索引、重复/乱序索引
  test_tail_truncation.py      # 尾部损坏、CRC、崩溃水位、锚点回退
  test_concurrent_consumers.py # 并发消费位点、越界钳制、重复日志 offset
  test_local_storage.py        # 本地文件端到端读写与报告
```
