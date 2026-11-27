# 乱序压缩 · 顺序落盘 —— gzip 并行压制备份演练台

一个 Flask 演练页：内置备份样例被切成 16 个 48 KiB 的块，交给 **两个并行压缩位**
压缩，再由 **一个写入器按原块序** 拼成 **单个 gzip 文件**。解压后必须与内置样例
逐字节一致。页面可以拖慢指定块（让后面的块先压好），也可以模拟写盘失败。

新增 **双卷模式**：一卷放不下整包时，把 gzip 字节流切成 ≤64 KiB 的分段，按每单
填写的两卷可写字节数，写满卷 A 再写卷 B；服务端只保存分段，下载时逐段流式拼回
一份标准 gzip。

## 快速开始

```bash
docker compose up --build
# 打开 http://localhost:8000
```

Compose 挂载三个本地卷：`drill-data`（单卷模式产物）、`drill-vol-a` 与
`drill-vol-b`（双卷模式分段，容器内 `/vols/a`、`/vols/b`）。
端口可用 `DRILL_PORT=8080 docker compose up --build` 覆盖。

不用 Docker 时（Python 3.11）：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
gunicorn -w 1 --threads 16 --no-control-socket -b 127.0.0.1:8000 app:app
# 或开发模式：python app.py
```

> 必须单进程（`-w 1`）：作业状态在内存里，压缩位是 OS 线程。

卷目录用环境变量指定（默认 `<数据目录>/vol_a`、`vol_b`）：

```bash
DRILL_VOLUME_A=/mnt/vol-a DRILL_VOLUME_B=/mnt/vol-b \
  gunicorn -w 1 --threads 16 --no-control-socket -b 127.0.0.1:8000 app:app
```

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

### 4. 写盘失败：立即终止、释放暂存、不留残包

- 写入器先写 `backup.gz.part`，全部成功后才 `os.replace` 成 `backup.gz`。
- 任一写盘错误（预设第 N 次块写入，或运行中点击「立刻写盘失败」）→ 作业 `failed`、
  停止两个压缩位、清空暂存（页面把这些块标为「已丢弃」）、删除 `.part` 和同名最终文件。
- 下载接口只对 `complete` 放行，其余一律 `409`；页面的下载按钮保持禁用。
- 取消作业走同一条清理路径。

### 5. 双卷模式：一卷放不下就用两卷

- 每单填写两个本地卷各自可写的字节数（`volumes: [卷A, 卷B]`）。写入器把 gzip 字节流
  （头 + 各块 deflate 片段 + 结束块 + CRC/ISIZE 尾）切成 ≤64 KiB 的分段文件，先写满
  卷 A 的配额再写卷 B。
- **按实际 gzip 字节记账**：头、片段、尾部全部计入所在卷；写入绝不超额——卷被写到
  恰好等于配额才换卷，所以两卷合计刚好等于 gzip 大小时也能成功。
- 服务端只保存分段（`<卷>/jobs/<作业id>/seg-NNNNN`），不落整包；原下载入口
  `/api/jobs/<id>/download` 按段序流式返回（每次只读 64 KiB），内存占用不随整包大小
  增长，拼出来就是一份能解压出原样例的标准 gzip。
- 空间不够（两卷合计写不下）或任一卷写盘失败 → 作业 `failed`，本单在两卷的分段全部
  删除，页面报错且下载保持禁用。页面实时显示各卷已写字节数 / 配额 / 分段数。
- 级别 6 的 gzip 大小是确定的（样例确定），`/api/meta` 的
  `dual_volume.typical_gz_size` 给出它，页面据此把两卷默认值填成「合计刚好够」。

## 页面

| 区域 | 内容 |
| --- | --- |
| 控制 | 压缩级别、演示节奏（每块基础延迟）、拖慢指定块（最多 4 块）、预置/即时写盘失败、单卷/双卷模式与各卷可写字节数 |
| 状态 | 压完块数、写完块数、暂存峰值（上限 2）、当前暂存、在途、耗时、gzip 大小、压完/写完顺序；双卷时另显示各卷已写/配额与分段数 |
| 块轨道 | 每块状态：待压 / 压缩中（显示压缩位）/ 已压好·暂存（显示压完名次）/ 已写入（显示写序名次）/ 已丢弃 |
| 下载 | 完成才可下载 `backup.gz`；支持浏览器内解压并比对 SHA-256 |

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/meta` | 块数、块大小、暂存上限、样例 SHA-256、`dual_volume`（卷目录、段上限、典型 gzip 大小、建议配额）等 |
| GET | `/api/sample` | 内置备份样例原文件 |
| POST | `/api/jobs` | 创建作业：`{"level":6,"base_delay_ms":120,"slow_blocks":{"3":700},"fail_write_at":5}`；双卷加 `"volumes":[51774,51774]` |
| GET | `/api/jobs/<id>` | 作业快照（含 `compressed_order`、`written_order`、`staging_peak`、`blocks`；双卷含 `mode:"dual"` 与 `volumes` 各卷用量） |
| GET | `/api/jobs/latest` | 最近一个作业 |
| POST | `/api/jobs/<id>/fail-write` | 让下一次块写入失败（运行中可用） |
| POST | `/api/jobs/<id>/cancel` | 取消并清理 |
| GET | `/api/jobs/<id>/download` | 成功才返回 `application/gzip`，否则 409；双卷作业按段序流式返回 |

同一时刻只允许一个作业（状态在内存中），重复创建返回 409。

## 验证

```bash
pip install -r requirements-dev.txt
python -m pytest tests -q                 # 44 项：管线不变量 + 双卷模式 + Flask API
python scripts/verify_drill.py            # 场景化演练 A–D：慢块、写盘失败、双卷恰好够、第二卷失败
```

可选的前端冒烟测试（需要 `npm i` 装 jsdom，并在 `BASE_URL` 指向的服务器运行时）：

```bash
npm install
BASE_URL=http://127.0.0.1:8000 node tests/ui_smoke.js
BASE_URL=http://127.0.0.1:8000 node tests/ui_failure_smoke.js
BASE_URL=http://127.0.0.1:8000 node tests/ui_dual_volume_smoke.js
```

## 目录

```
app.py               Flask 路由与入参校验（含双卷 volumes 校验、分段流式下载）
compressor.py        样例、Job（两个压缩位 + 顺序写入器）、ArchiveWriter / SegmentWriter、JobManager
entrypoint.py        容器内修正数据卷与两个分段卷属主后降权执行
templates/ static/   页面（含双卷模式表单与各卷用量展示）
tests/               pytest + 可选 jsdom 冒烟
scripts/verify_drill.py
```

## 已知限制

- 作业状态与暂存都在进程内存里：进程重启后进行中的作业丢失，旧作业产物也会在启动时清空
  （启动时清理 `data/jobs` 与各卷 `jobs/`，包括被杀进程留下的 `.part` 和分段）；仅适用于
  单进程演练，不是生产级备份器。
- 「各卷可写字节数」是每单的逻辑配额，由写入器记账强制执行，不代表真实磁盘剩余空间
  （不查 `statfs`）；配额之外的盘满仍以 `OSError` 走同一条失败清理路径。
- 「拖慢块」是 `time.sleep` 模拟，不是真实 IO 慢；用于演示调度与背压。
- 样例固定 16 × 48 KiB（768 KiB），块数/块大小是常量（`compressor.py` 顶部）。
