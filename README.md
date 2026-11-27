# 乱序压缩 · 顺序落盘 —— gzip 并行压制备份演练台

一个 Flask 演练页：内置备份样例被切成 16 个 48 KiB 的块，交给 **两个并行压缩位**
压缩，再由 **一个写入器按原块序** 拼成 **单个 gzip 文件**。解压后必须与内置样例
逐字节一致。页面可以拖慢指定块的压缩或写盘，也可以模拟写盘失败；还能把「压缩位空着
却领不到下一块」按卡住的块号和原因累计出等待时长。

## 快速开始

```bash
docker compose up --build
# 打开 http://localhost:8000
```

端口可用 `DRILL_PORT=8080 docker compose up --build` 覆盖。

不用 Docker 时（Python 3.11）：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
gunicorn -w 1 --threads 16 --no-control-socket -b 127.0.0.1:8000 app:app
# 或开发模式：python app.py
```

> 必须单进程（`-w 1`）：作业状态在内存里，压缩位是 OS 线程。

## 核心机制

### 1. 并行压、顺序写、单成员 gzip

- 每块用 `zlib.compressobj(level, zlib.DEFLATED, -15)` 压成 **raw deflate 片段**，
  以 `Z_SYNC_FLUSH` 收尾（片段可独立衔接）。
- 写入器先写 10 字节 gzip 头，再按块号 0→15 依次追加片段，最后追加空的结束块
  `03 00` 和 **一个** CRC32/ISIZE 尾部。
- 因此产物是标准单成员 gzip：`gzip -dc`、`zlib`、浏览器 `DecompressionStream('gzip')`
  都能直接解，不需要 `Z_FULL_FLUSH` 之类的特殊处理。
- 解压校验两处：`/api/sample` 提供原始样例；页面「在浏览器里解压校验」按钮会拉取
  `backup.gz`、`DecompressionStream` 解压并对比 SHA-256；服务端/测试另有 `gzip.decompress`
  逐字节比对。

### 2. 暂存上限 2，且「在线程里的也算」

领块采用 **准入窗口** 而不是「先压完再看能不能放」：

```
next_claim - next_write < MAX_STAGED(=2)   # 才允许领取下一块
```

领块时就占掉一个名额，压缩线程里的块、`completed` 里待写的块、正在写的块都算名额。
所以「已压好但未写完」的块在任何瞬间 ≤ 2，峰值也被同一口径统计
（`staging_peak`，页面显示为「暂存峰值」）。

### 3. 暂存的后块堵不住轮到写入的块

写入器只等 `next_write` 这一块；后块先压好只会进 `completed` 字典，不改变写入顺序。
反过来，两个压缩位可能在等名额（写入慢时），这属于正常背压——**被拖慢的块只占住它
自己的压缩位，写入器始终能拿到它当前轮次需要的块**。页面的「在途（已领未写）」
指标和「压完顺序 / 写完顺序」两行把这一点直接摊开。

### 4. 压缩位空等归因：为什么空着却领不到下一块

压缩位停顿时的等待由 `Job` 在内存里按段累计，快照以 `slot_wait` 返回：

- **只有三个条件同时成立才计时**：还有块没领（`next_claim < 16`）、至少一个压缩位
  空闲（正在等名额）、两个在途名额都占满（`next_claim - next_write == 2`）。
- **一次只算一份**：两个压缩位同时等时共用一个计时器，不会把等待翻倍；其中任意一个
  重新领到块，这段等待立即结束。
- **原因看轮到写入的那块**（`next_write`）：
  - `compressing` 还在压缩——它仍被某个压缩位压着；
  - `staged` 压好了等开写——已在暂存里，写入器还没取走；
  - `writing` 正在写盘——写入器已取走它、正在刷盘（慢写盘时最常见）。
- **按块号 + 原因累计**：`by_block` 列出 `{block, reason, seconds}`，页面显示为
  「块3·还在压缩 1.20s」这样的列表；`by_reason` 给出三类原因各自的总时长，`total`
  是单份总等待。
- **原因一变立即换段**：压缩完成、写入器取块、写入落盘等状态变化时就地切换累计段，
  不依赖页面每 250 ms 的轮询，所以两次刷新之间的短暂阶段也不会记错。
- **结束即定格**：失败或取消时在那一刻关闭当前等待段，之后快照中的统计不再增长；
  慢写盘途中取消也是如此。页面查询只读快照，不参与计时，压缩和写盘照常推进。

`slow_write_blocks` 让指定块在写入时多停留一段时间（每作业最多一块），用来制造
「两名额占满 + 写入器忙 + 两个压缩位都空闲」的场景——这是唯一能触发空等计时的形态。

### 5. 写盘失败：立即终止、释放暂存、不留残包

- 写入器先写 `backup.gz.part`，全部成功后才 `os.replace` 成 `backup.gz`。
- 任一写盘错误（预设第 N 次块写入，或运行中点击「立刻写盘失败」）→ 作业 `failed`、
  停止两个压缩位、清空暂存（页面把这些块标为「已丢弃」）、删除 `.part` 和同名最终文件。
- 下载接口只对 `complete` 放行，其余一律 `409`；页面的下载按钮保持禁用。
- 取消作业走同一条清理路径。

## 页面

| 区域 | 内容 |
| --- | --- |
| 控制 | 压缩级别、演示节奏（每块基础延迟）、拖慢指定块的压缩（最多 4 块）或写入（1 块）、预置/即时写盘失败 |
| 状态 | 压完块数、写完块数、暂存峰值（上限 2）、当前暂存、在途、压缩位空等总时长、耗时、gzip 大小、压完/写完顺序 |
| 空等归因 | 当前在等哪块、什么原因；三类原因（还在压缩 / 压好了等开写 / 正在写盘）各自累计；按块号 + 原因列出累计时长 |
| 块轨道 | 每块状态：待压 / 压缩中（显示压缩位）/ 已压好·暂存（显示压完名次）/ 已写入（显示写序名次）/ 已丢弃；被拖慢的块标「慢」或「写慢」 |
| 下载 | 完成才可下载 `backup.gz`；支持浏览器内解压并比对 SHA-256 |

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/meta` | 块数、块大小、暂存上限、样例 SHA-256 等 |
| GET | `/api/sample` | 内置备份样例原文件 |
| POST | `/api/jobs` | 创建作业：`{"level":6,"base_delay_ms":120,"slow_blocks":{"3":700},"slow_write_blocks":{"0":900},"fail_write_at":5}` |
| GET | `/api/jobs/<id>` | 作业快照（含 `compressed_order`、`written_order`、`staging_peak`、`slot_wait`、`blocks`） |
| GET | `/api/jobs/latest` | 最近一个作业 |
| POST | `/api/jobs/<id>/fail-write` | 让下一次块写入失败（运行中可用） |
| POST | `/api/jobs/<id>/cancel` | 取消并清理 |
| GET | `/api/jobs/<id>/download` | 成功才返回 `application/gzip`，否则 409 |

同一时刻只允许一个作业（状态在内存中），重复创建返回 409。

## 验证

```bash
pip install -r requirements-dev.txt
python -m pytest tests -q                 # 39 项：管线不变量 + 空等归因 + Flask API
python scripts/verify_drill.py            # 场景化演练：慢块、写盘失败、慢压缩、慢写盘、中途取消
```

慢写盘演示：页面上选「拖慢指定块写入」为块 0、加 800ms 以上，然后开始作业。约 0.8 秒
内「当前暂存」会占满 2 块、两个压缩位都空闲，页面的空等面板会显示「正在等：块 0 ·
正在写盘」并累加秒数；慢压缩（如把块 0 压缩拖慢 700ms）则显示「还在压缩」。途中点
「取消作业」，累计数值会停住不再增长。

可选的前端冒烟测试（需要 `npm i` 装 jsdom，并在 `BASE_URL` 指向的服务器运行时）：

```bash
npm install
BASE_URL=http://127.0.0.1:8000 node tests/ui_smoke.js
BASE_URL=http://127.0.0.1:8000 node tests/ui_failure_smoke.js
BASE_URL=http://127.0.0.1:8000 node tests/ui_wait_smoke.js
```

## 目录

```
app.py               Flask 路由与入参校验
compressor.py        样例、Job（两个压缩位 + 顺序写入器）、JobManager
entrypoint.py        容器内修正数据卷属主后降权执行
templates/ static/   页面
tests/               pytest + 可选 jsdom 冒烟
scripts/verify_drill.py
```

## 已知限制

- 作业状态与暂存都在进程内存里：进程重启后进行中的作业丢失，旧作业产物也会在启动时清空
  （启动时清理 `data/jobs`，包括被杀进程留下的 `.part`）；仅适用于单进程演练，不是生产级备份器。
- 「拖慢块」是 `time.sleep` 模拟，不是真实 IO 慢；用于演示调度与背压。压缩拖慢与写入
  拖慢都走同一个等待/取消路径（取消时立即跳出）。
- 样例固定 16 × 48 KiB（768 KiB），块数/块大小是常量（`compressor.py` 顶部）。
