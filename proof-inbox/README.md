# proof-inbox · 校样收件服务

校样员从待校清单找新稿。本服务是一个本地 FastAPI 收件服务：

- **出图端** `POST /publish`：按唯一稿号生成并发布完稿 PDF；
- **收件**：监听出图目录，PDF 落盘即按稿号登记进待校清单（inotify 实时 + 周期全量兜底 + 锁后目录对账自动补齐）；
- **待校清单** `GET /manuscripts`：SQLite 持久化（WAL + 读写分离 + 单写线程重试队列），进程重启后原有登记继续可查，同一稿号只登记一次；
- **锁竞争韧性**：外部独立连接长期持有 `BEGIN IMMEDIATE` 写锁时，查清单与发 PDF 都毫秒级照常返回、不等登记写；`/health` 显示待补数；解锁后原进程自动枚举目录补齐期间留下的 PDF，记录解锁→补齐耗时与实际枚举项数；
- **恢复端** `POST /recover`：出图目录被改名、新目录在原路径重建后，在**原进程内**把 inotify 监听从旧目录 inode 改挂到新目录 inode，并全量补收漏单；新目录未建好时报 `409`，建好后可直接重试。

## 目录结构

```
proof-inbox/
├── app/
│   ├── main.py          # FastAPI：出图/清单/恢复/补齐/诊断接口、生命周期
│   ├── watcher.py       # ctypes 直调 inotify：监听、detached、reattach、兜底扫描
│   ├── registry.py      # SQLite WAL 登记：读写分离 + 写线程重试队列 + 锁状态
│   ├── backfill.py      # 目录对账补齐：锁阻塞 episode、解锁即补、耗时/枚举报告
│   ├── naming.py        # 稿号 ↔ 文件名口径
│   ├── logutil.py       # 带线程名/毫秒时间戳的统一日志
│   └── pdfkit_lite.py   # 零依赖最小 PDF 生成器
├── examples/
│   ├── demo.sh            # 端到端样例：换目录 + 边出图边恢复（31 项断言）
│   ├── demo_lock.sh       # 锁竞争端到端演示编排（Compose / local 两模式）
│   ├── lock_drill.py      # 锁演练核验/测量客户端（64 项断言，产出 report.json）
│   ├── lock_holder.py     # 独立 SQLite 连接持有 BEGIN IMMEDIATE 的锁器
│   ├── diagnose_inode.sh  # strace / inode 排障脚本（容器内可用）
│   └── diagnose_lock.sh   # 锁等待排障：/proc/locks + 线程日志 + strace fcntl
├── Dockerfile           # 含 strace/procps/curl，COPY app 与 examples
├── .dockerignore
├── docker-compose.yml
└── requirements.txt
```

## 快速开始

### Docker Compose（推荐）

```bash
docker compose up -d --build
curl -s localhost:8000/health | jq
bash examples/demo.sh            # 换目录/inode 恢复完整端到端样例（31 项断言）
bash examples/demo_lock.sh      # SQLite 写锁阻塞 -> 自动补齐演练（64 项断言，见下文）
```

数据持久化在宿主机 `./data`（`inbox/` 出图目录 + `registry.db`（WAL 模式另有 `registry.db-wal/-shm`））。锁演练的测量报告在 `./data/lock-drill/report.json`。

### 本机直跑（无 docker 的环境）

```bash
python3 -m pip install --target /tmp/pi-deps -r requirements.txt
MODE=local PI_DEPS=/tmp/pi-deps bash examples/demo.sh
MODE=local PI_DEPS=/tmp/pi-deps bash examples/demo_lock.sh   # 默认持锁 25s，HOLD=40 可加长
```

## API

| 方法/路径 | 说明 |
| --- | --- |
| `POST /publish` `{manuscript, title?}` | 发布完稿 PDF 到出图目录，原子写（临时文件 + rename）。重复稿号 `409`，目录缺失 `503`；**不碰登记写锁，锁阻塞时照常毫秒返回** |
| `GET /manuscripts` | 待校清单：按首次登记顺序返回全部稿号及登记明细；走独立只读连接（WAL），**登记写被锁阻塞时照常返回** |
| `GET /manuscripts/{id}` | 单个稿号登记信息 |
| `POST /recover` | 原进程内恢复收件并补收。新目录不存在返回 `409` 可重试 |
| `GET /recoveries` | 历次 inode 恢复运行报告 |
| `GET /backfills` | 历次目录对账补齐报告；锁竞争 episode 含 `unlock_to_complete_ms`、`entries_seen`、`first_seen`、`sweeps` 等 |
| `POST /backfill` | 手动触发一次目录对账补齐（自动循环/锁解除回调也会触发） |
| `GET /health` | 监听状态（路径 inode、watch 绑定 inode、detached、**watcher 线程存活**、inode 错配）+ `registered` + `backfill`（`state/pending_count/last_run`）+ `registration`（`write_blocked/queue_depth/busy_attempts_total` 等） |

`/health` 锁相关字段口径：

- `backfill.pending_count`：出图目录中存在、但登记库里还没有的合法 `<稿号>.pdf` 数——即“有稿件待补”；
- `backfill.state`：`ok` / `pending`（发现待补）/ `blocked`（登记写正被外部锁挡住）/ `draining`（锁已解除、正在确认入库）/ `detached_paused`（换目录恢复期间，对账让位给 `/recover`）；
- `backfill_pending` 是 `pending_count > 0` 的便捷布尔；
- `registration.write_blocked` 来自写线程最近一次 `database is locked` 重试状态。

恢复报告字段口径：

- `entries_seen`：恢复时对新目录**实际枚举到的目录项总数**（含非 PDF 文件/子目录）；
- `pdf_entries`：其中 PDF 项数；
- `first_seen`：靠本次补收**首次登记**的件数（已登记的不重复计数）；
- `already_known = pdf_entries - first_seen`。

## 漏单根因与 inode 定位

`inotify_add_watch` 绑定的是路径解析那一刻的**目录 inode**，不是路径名字符串：

1. `mv inbox inbox.old` 只改目录项名字，inode 不变，watch 仍挂在旧 inode 上；服务收到 `IN_MOVE_SELF` 后进入 `detached`，不再把旧 inode 上的新事件入清单；
2. 原路径 `mkdir inbox` 得到一个**新 inode**，但服务不会自动跟随，于是新目录里的稿件全部漏收；
3. 定位手段：
   - `GET /health` 直接对比 `path_inode_now` 与 `watch.bound_dir_inode`，`inode_mismatch=true` 即实锤；
   - `cat /proc/<pid>/fdinfo/<inotify-fd>` 可看到每个 watch 的 `wd` 与 `ino`；
   - `strace -f -e trace=inotify_add_watch,inotify_rm_watch,fstatat,newfstatat -p <pid>`（镜像内已装 strace，脚本见 `examples/diagnose_inode.sh`）。
4. `POST /recover` 在原进程内执行：`rm_watch(旧 wd)` → 全量枚举新目录补收 → `add_watch(新路径)`。inotify fd 全程不重建，事件线程不中断；补收期间到达的实时事件与枚举结果由 SQLite 唯一约束去重，因此**积压未补完时新稿同样能登记，且每稿只登记一次**。

## SQLite 写锁长期持有：清单超时、解锁后收不到新稿（本次修复）

### 故障复现（修复前，本机实测）

用一个**独立 SQLite 连接**对 `data/registry.db` 执行 `BEGIN IMMEDIATE` 并持有 16s（旧版 `sqlite3.connect` 默认 `timeout=5`，即应用侧写等待上限为 5s），期间出图目录**不改名、不换路径**：

1. 先经 API 准备 8 个已登记稿号 `base-001..008`，清单可查；
2. 持锁期间 `POST /publish blk-a1..3` 全部 `200`，耗时 3–4ms（出图只写文件，本就不碰库）；
3. 紧接着 `GET /manuscripts` 一次请求 **HTTP 200 但耗时 5001ms**——旧实现用单连接 + 一把 `threading.Lock` 串行所有读写，inotify/扫描线程的 `register()` 正持着这把锁等 SQLite 5s busy 超时，清单请求只能排队；返回里只有 8 个已登记稿，3 个新稿未入库；
4. 服务线程日志留下 `Exception in thread inotify-watcher ... sqlite3.OperationalError: database is locked`，异常从 `watcher._run → rescan → register` 一路抛出、**inotify 线程死亡**（周期兜底扫描也在同一线程）；
5. 锁释放后等 10s，`blk-a1..a3` 仍全部缺失；解锁后再发 `after-a1` 也永远不入清单——正是“解锁后也收不到新稿”。

根因是三件事叠加：① 读写共用一个连接和一把锁，写等锁期间读请求被线程锁挡住；② 登记是调用线程内同步写，锁冲突 `OperationalError` 没有重试/降级；③ watcher 线程没有异常边界，一次写锁超时直接杀死监听线程，之后事件与周期扫描全部停止。

### 修复架构

- **WAL + 读写连接分离**（`app/registry.py`）：写连接开 `PRAGMA journal_mode=WAL`、`busy_timeout=500ms`；读连接专跑清单/健康查询。WAL 下读者不被写锁（含外部 `BEGIN IMMEDIATE`）阻塞，持锁 40s 期间 `GET /manuscripts` 实测最大 1.5ms。
- **单写线程 + 队列 + Ticket**：所有写（登记、恢复/补齐运行记录）投递到 `registry-writer` 线程串行执行；`_on_file` 只 `submit_register()` 立即返回，inotify 线程与 FastAPI 线程都不等锁。写遇 `database is locked/busy`：置 `write_blocked`、按 1s 节流打 `REG_WRITE_BLOCKED` 线程日志（含累计尝试数/队列深度）、退避（0.05–0.25s）后**把任务重投队尾，无限重试不丢弃**；成功后打 `REG_WRITE_RECOVERED` 并回调补齐管理器。每个任务成功 commit 或失败 rollback，不留泄漏事务。
- **唯一约束仍是最终去重**：`registrations.manuscript UNIQUE`；事件、周期扫描、锁后对账可能重复投递，只有第一次 INSERT 生效（冲突按幂等跳过），每稿永远只登记一次。
- **目录对账自动补齐**（`app/backfill.py`）：`BackfillManager` 每 0.5s 以出图目录为事实源枚举全部目录项，算出“在目录但不在库”的稿号并投递登记；锁竞争期间形成一个 episode（记录各次枚举、候选稿号），写线程检测到锁解除的瞬间 kick 当次枚举为**决定性枚举**，短轮询确认全部入库后写 `backfill_runs`：`unlock_at / unlock_to_complete_ms / entries_seen / pdf_entries / first_seen / already_known / sweeps / entries_enumerated_total`。
- **监听线程韧性**（`app/watcher.py`）：事件缓冲处理、单事件回调、周期扫描全部加异常边界并记日志，任何登记错误都不再杀死 `inotify-watcher`；`/health` 的 `watch.thread_alive` 可直接核对。`reattach()` 改为等待 Ticket 取真实首次登记结果，inode 恢复报告口径不变。
- **与 inode 恢复场景共存**：watcher 处于 `detached`（目录改名/换 inode）期间，对账管理器暂停，把补收报告口径留给显式 `POST /recover`；锁竞争场景目录不变，`detached` 恒为 false，自动补齐照常。
- **可观测/可核对**：统一线程日志 `proofinbox.*`（毫秒时间戳 + 线程名），关键标记 `REG_WRITE_BLOCKED(_START)`、`REG_WRITE_RECOVERED`、`BACKFILL_EPISODE_START/SWEEP/UNLOCK_DETECTED/COMPLETE`；`GET /health` 暴露待补与锁状态；`GET /backfills` 给出补齐报告。

### API 演示与测量脚本

```bash
# Docker Compose（交付主路径；镜像已装 strace，examples 已 COPY 进镜像）
docker compose up -d --build
bash examples/demo_lock.sh                 # MODE 默认 compose，HOLD 默认 25s
HOLD=40 bash examples/demo_lock.sh         # 更强的长锁压力

# 本机直跑（本交付环境即以此方式实测；无需 docker）
python3 -m pip install --target /tmp/pi-deps -r requirements.txt
MODE=local PI_DEPS=/tmp/pi-deps bash examples/demo_lock.sh
```

`examples/demo_lock.sh` 负责起服务（compose 或本机 uvicorn），随后运行 `examples/lock_drill.py`：

1. API 发布并等待 10 个已登记稿号 `prep-001..010`；宿主侧补一个 `readme.txt` 与 `subdir/`（验证枚举口径含非 PDF 项，权限不足时自动跳过）；
2. 启动 `examples/lock_holder.py`（compose 模式经 `docker compose exec` 在容器内运行，避免宿主用户对 root 属主的 `data/registry.db` 无写权限），独立连接 `BEGIN IMMEDIATE` 持锁 `HOLD` 秒（默认 25，可选 40，均远超旧版 5s 等待）；
3. 持锁中测 3 次 `GET /manuscripts` 延迟与批次可见性、6 个 `lock-001..006` 的 `POST /publish` 延迟与落盘、3 次 `/health` 待补状态；
4. 用 `/proc/locks` 快照核对内核锁（WAL 下外部写锁是 `registry.db-shm` 偏移 120 的 `F_WRLCK`，主 db 上只有共享读锁）；增量解析服务线程日志中的锁等待标记；
5. 释放后轮询清单/健康，记录驱动侧“解锁→补齐”耗时；拉 `GET /backfills` 取服务侧耗时与 `entries_seen`，并与宿主 `os.scandir` 实际项数交叉核对；只读直连 DB 核对 `COUNT(*)=COUNT(DISTINCT manuscript)`；
6. 补齐后再发 `post-001/002`，验证新稿仍经监听秒级入列、watcher 存活、日志无 Traceback；
7. 64 项断言全部通过才以退出码 0 结束；完整数据写 `data/lock-drill/report.json`，控制台输出存 `data/lock-drill/drill.out`，服务日志存 `data/lock-drill/uvicorn.log`（compose 为 `server.log`/`container.log`）。

strace 旁证（有 docker 的机器）：

```bash
docker compose exec proof-inbox bash /srv/examples/diagnose_lock.sh 20
# 另一个终端跑 HOLD=25 bash examples/demo_lock.sh
# 重点：fcntl(F_SETLK,F_WRLCK) 反复 EAGAIN = 锁等待；释放后首次成功，
#       随后 REG_WRITE_RECOVERED / BACKFILL_COMPLETE。
```

### 实测结果（最终代码，本机 Linux 6.8 / Python 3.11.2 / sqlite 3.40.1，真实 uvicorn + inotify + WAL）

`MODE=local ... HOLD=40 bash examples/demo_lock.sh` → **`RESULT: pass=64 fail=0 skip=0`，脚本退出 0**（25s 持锁轮同样 64/64）。关键测量（40s 轮，报告 `data/lock-drill/report.json`）：

| 指标 | 实测值 |
| --- | --- |
| 外部持锁时长 | 40.0s（锁器报告 `held_ms=40000.2`，获取等待 0.1ms；旧版应用 busy 等待仅 5s） |
| 持锁时 `GET /manuscripts` 延迟 | 1.5 / 1.2 / 1.2 ms（修复前同场景曾 **5001ms**） |
| 持锁时 `POST /publish` 延迟 | 2.7–3.7 ms ×6，全部 200，PDF 均在原目录 |
| 持锁中 `/health`（t+3/4/5s） | `pending=6, state=blocked, registration.write_blocked=true, watch.thread_alive=true`，registered=10 |
| 持锁中新稿可见性 | 6 个 `lock-*` 均不在清单（写确实被挡），10 个 `prep-*` 全部可查 |
| 内核锁证据 `/proc/locks` | 持锁期间锁器 pid 持有 `registry.db-shm` 的 `POSIX ADVISORY WRITE ... 120 120`；补齐排空后无任何侧车 WRITE 锁 |
| 线程日志锁等待 | `REG_WRITE_BLOCKED` 节流记录 32 行，时间戳 `20:21:21.165 → 20:21:59.682`（约 38.5s 跨度），`busy_attempts_total=40`；`REG_WRITE_RECOVERED` 1 行 |
| 服务侧 解锁→补齐完成 | **21 ms**（`BACKFILL_COMPLETE` 日志与 `/backfills` 行一致） |
| 驱动侧 解锁→清单可见 | 320 ms（0.25s 清单轮询粒度；首个 health 采样 t+12ms 时写线程还在重试周期内） |
| 决定性枚举目录项数 | **`entries_seen=18`** = 10 prep PDF + 6 lock PDF + `lock-drill-readme.txt` + `lock-drill-subdir/`；宿主 `os.scandir` 独立计数同为 18 |
| PDF 项 / 首次登记 / 已已知 | `pdf_entries=16`，`first_seen=6`，`already_known=10`（即已登记批） |
| Episode 枚举次数 / 累计项数 | `sweeps=81`，`entries_enumerated_total=1458`（= 81×18，锁期间每 0.5s 一次对账） |
| 唯一性 | API 清单 16 条无重复；只读直连 DB `total=16 distinct=16 duplicates=[]` |
| 出图目录不变 | `data/inbox` inode 演练前后均为 `8792308`，路径不变 |
| 补齐后新稿 | `post-001/002` 发布 200，约 1.7ms 内出现在清单（inotify 实时路径）；最终 health `state=ok pending=0 write_blocked=false thread_alive=true`；日志无 Traceback |

线程日志时间线摘录（40s 轮，`data/lock-drill/uvicorn.log`）：

```
20:21:20.844 INFO  [backfill-reconcile] BACKFILL_EPISODE_START pending=6 entries_seen=18 pdf=16
20:21:21.165 WARN  [registry-writer]    REG_WRITE_BLOCKED_START kind=register manuscript=lock-001 err=database is locked ...
20:21:21.165 WARN  [registry-writer]    REG_WRITE_BLOCKED attempt=1 busy_attempts_total=1 queue_depth=11 err=database is locked
20:21:22.360 WARN  [registry-writer]    REG_WRITE_BLOCKED attempt=3 ...                         # 约每 1.2s 一条节流摘要
...
20:21:59.682 WARN  [registry-writer]    REG_WRITE_BLOCKED busy_attempts_total=...
20:22:00.714 WARN  [registry-writer]    REG_WRITE_RECOVERED block_episodes=1 busy_attempts_total=40 lock released; writer queue draining
20:22:00.715 INFO  [registry-writer]    BACKFILL_UNLOCK_DETECTED episode_candidates=6; kicked sweep
20:22:00.735 INFO  [backfill-reconcile] BACKFILL_COMPLETE run_id=1 first_seen=6 already_known=10 entries_seen=18
                                          pdf_entries=16 sweeps=81 entries_enumerated_total=1458
                                          unlock_to_complete_ms=21 blocked_seen=True
```

回归：同一最终代码上重跑原有 `examples/demo.sh`（改名→detached→409→建新目录→`/recover`→边出图边恢复→重启去重→watch 不泄漏→PDF 合法），**31 项断言全部通过**，恢复报告保持 `entries_seen=5 / pdf_entries=3 / first_seen=3 / already_known=0` 的原口径（对账管理器在 detached 期间正确暂停，不抢 `/recover` 的计数）。

## 换目录/inode 恢复场景的既有实测结果（回归基线）

`MODE=local bash examples/demo.sh`，**31 项断言全部通过**，覆盖：

- 正常出图 m-001/m-002 实时登记；
- 目录改名后服务进入 `detached`，改名后投进旧目录的 m-099 始终不入清单；
- 新目录未建时 `POST /recover` 返回 `409`，建好后重试成功；
- 漏收稿 m-003/004/005 由恢复补收首次登记（`first_seen=3`），恢复报告 `entries_seen=5`（3 PDF + readme.txt + subdir），与实际枚举一致；
- 边出图边恢复：后台 m-100..m-107 与恢复并发，全部登记、无重复、无丢失；
- 恢复后 m-200 经新 watch 实时登记；
- 进程重启后登记仍在（SQLite），重复发布同稿号 `409`；
- 连续 3 次“改名→新建→恢复”后，`/proc/<pid>/fdinfo` 中 watch 数稳定为 1，无 watch 泄漏；
- 服务生成的 PDF 经 pypdf 校验为合法单页 PDF。

fdinfo 实测证据（恢复前后）：

```
正常态:   inotify wd:1 ino:c26a8b   # watch 与路径同 inode
改名后:   inotify wd:1 ino:c26a8b   # 仍绑旧 inode
新目录:   路径 inode=12749311, watch 仍是 ino:c26a8b   # 错配 = 漏单
/recover: inotify wd:2 ino:c289ff   # 改挂新 inode，旧 watch 随即消失
```

## 设计要点与取舍

- **不引入 watchdog/inotify 第三方库**：直接用 ctypes 调 libc，依赖只有 FastAPI/uvicorn，便于在精简镜像里审计实际系统调用。
- **detached 后不自动重挂**：题目要求恢复必须由显式 API 在原进程内触发；周期兜底扫描与锁后对账管理器在 detached 期间都跳过/暂停，避免在新目录未就绪时产生歧义行为，也保证 `/recover` 的 `first_seen` 口径不被抢跑。
- **去重落在持久层**：`registrations.manuscript` 唯一约束，无论事件、兜底扫描、恢复补收还是锁后对账，同稿号只有第一次 insert 生效；队列允许重复投递，冲突按幂等处理。
- **写不挡读、写不挡请求**：WAL + 独立读连接 + 单写线程队列，是本次锁问题的核心；所有调用方（inotify 线程、FastAPI 线程、启动扫描）都不直接等待外部写锁。
- **目录是事实源，队列只是快路径**：写任务在 BUSY 时无限重试不丢弃；`BackfillManager` 每 0.5s 枚举目录对账，即使队列任务意外丢失，锁释放后也会由枚举补齐；解锁回调只做即时 kick，收尾耗时以服务内时间戳为准。
- **恢复串行化**：`_recovery_lock` 非阻塞获取，并发恢复请求返回 `409`。
- **演示测量不依赖重日志**：`lock_drill.py` 只用标准库（urllib/sqlite3/subprocess），通过 HTTP 时序、`/backfills` 报告、`/proc/locks`、服务线程日志四方交叉核对；报告 JSON 落盘可复查。

## 未完成 / 受限事项

- 本交付/验证环境**没有 docker daemon、没有 strace 二进制、没有 root**（与上一版相同的限制），因此 `docker compose` 实跑与容器内 strace 未在本机执行；已做的替代验证：① 用 YAML 解析校验 `docker-compose.yml`、核对 `lock_drill.py --holder compose` 的 `docker compose exec` argv 与 Dockerfile 的 `COPY examples`/strace 安装；② 以**真实 uvicorn + inotify + SQLite(WAL) 进程**在本机 `MODE=local` 跑通 `demo_lock.sh`（25s 与 40s 两轮，各 64/64 断言）与原 `demo.sh`（31/31），Compose 与 local 走的是同一份 `app/` 代码，差别仅在进程打包和锁器经 `docker compose exec` 启动。在有 Docker 的机器上 `docker compose up -d --build && bash examples/demo_lock.sh` 应可直接复现；`examples/diagnose_lock.sh` 提供 strace 旁证。
- 锁演练脚本会 `rm -rf ./data` 并使用固定稿号（`prep-* / lock-* / post-*`），是验证/演示工具而非自动化测试套件；其断言阈值（读 <3s、发布 <5s、补齐 deadline 45s）面向普通机器，CI 上可通过 `--hold/--base-url/--data-dir` 调整。
- Compose 模式下演练在宿主机直接只读打开 `data/registry.db` 做重复核对属于 best-effort（容器以 root 写、宿主用户可能无写权限）；失败时该检查记 SKIP，唯一性由 API 清单与 SQLite UNIQUE 约束保证；锁器本身经 `docker compose exec` 在容器内以 root 运行，不受宿主权限影响。
- WAL 模式会在 `data/` 下产生 `registry.db-wal`、`registry.db-shm` 侧车文件；备份/拷贝时需一并处理（或先 `PRAGMA wal_checkpoint`）。
- 监听基于 Linux inotify，不适用其他平台（题目环境即 Linux）。
- 当前只监听一层目录，不递归子目录（子目录项会计入 `entries_seen` 但其中 PDF 不登记）。
- PDF 为内置极简生成器，满足“按稿号出完稿 PDF”的演示需要；生产排版需替换为真实排版引擎。
