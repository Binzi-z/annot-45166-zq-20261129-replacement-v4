题面见 `task/PROMPT.txt`。仓库包含合成输入和对应的输入检查。

## 合成工作队列只读离线审计器

`sandbox_audit.py` 是纯 Python 3.12 标准库实现的**只读离线**审计：不创建真实进程、
不探测内存或时间，全部行为由确定性抽象机穷举。

### 建模

- 公开输入：请求编号（唯一不复用）、每次中断可见的回执、隐藏退回动作（`done` /
  `canceled` / `ack`）、确认水位、有限乱序窗口 `window`、请求到队列槽位的绑定。
- 两个被比较的世界**只在合成进程的私有工作队列上不同**：
  - `eager`：`canceled` 在退回发生的同一隐藏步立即回收槽位；
  - `lazy`：`canceled` 只标记死亡，槽位回收推迟到对应隐藏 `ack`。
  公开动作（发请求、送达回执）规则完全相同，`done`/`ack` 路径两世界一致。
- 每个 `canceled` 请求自动配一个延后隐藏 `ack`；原始退回事件按输入固定次序（中断点挂在
  这条序上），隐藏 `ack` 可在任意内部点自由交错。

### 强制不变量（每次迁移检查）

| 标签 | 含义 |
| --- | --- |
| `DOUBLE_RECLAIM` | 同一编号最多回收一次——重复取消与晚完成不能各占一个回收名额 |
| `STALE_IDENTITY` | 槽位复用后旧编号事件不得作用于新占用者——复用不继承旧编号 |
| `WINDOW_ESCAPE` | 回执提前量不得越过乱序窗口 |
| `WATERMARK_REGRESS` | 确认水位只能单调上升 |
| `REUSED_RID` | 公开请求编号不得二次发放 |

回收/复用后迟到的旧事件是**孤儿 no-op**（静默忽略并计数），不是违例。

### 用法

```bash
python sandbox_audit.py audit fixture.json            # 双世界差分审计（中文摘要）
python sandbox_audit.py audit fixture.json --json     # 同上，机器可读 JSON
python sandbox_audit.py selftest                      # 独立枚举器逐窗口交叉复验 + 不变量探针
python sandbox_audit.py demo                          # 单侧前缀证据管线 + 违例演示
python sandbox_audit.py large --scenarios 40          # 大样本：隔离证明 + 改一条确认的影响面
```

对仅在一侧可见的回执前缀，报告给出：可重放的**最短前缀**（全枚举差分按长度取首项）、
该侧公开/隐藏分列的**抽象轨迹**、以及对侧重放的**定点阻塞原因**（穷举集合已证明不可达）。

`selftest` 用一套**不共享状态机代码**的独立排列枚举器，对每个乱序窗口复验两世界前缀集合
与主枚举器一致；`large` 用全枚举（非抽样）量出改一条 `canceled -> done` 确认后实际受影响
的公开前缀状态，并结构性证明无关进程集合逐状态不变。

### 测试

```bash
python -m unittest discover -s tests -v
```

`tests/test_audit.py` 覆盖双世界等价与内部差异、逐窗口交叉复验、全部不变量、
证据管线与最短性、大样本隔离与确定性；`tests/test_fixture.py` 为原有输入检查。
