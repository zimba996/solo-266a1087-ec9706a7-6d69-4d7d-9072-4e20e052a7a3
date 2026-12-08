# proof-inbox · 校样收件服务

校样员从待校清单找新稿。本服务是一个本地 FastAPI 收件服务：

- **出图端** `POST /publish`：按唯一稿号生成并发布完稿 PDF；
- **收件**：监听出图目录，PDF 落盘即按稿号登记进待校清单（inotify 实时 + 周期全量兜底）；
- **待校清单** `GET /manuscripts`：SQLite 持久化，进程重启后原有登记继续可查，同一稿号只登记一次；
- **恢复端** `POST /recover`：出图目录被改名、新目录在原路径重建后，在**原进程内**把 inotify 监听从旧目录 inode 改挂到新目录 inode，并全量补收漏单；新目录未建好时报 `409`，建好后可直接重试。

## 目录结构

```
proof-inbox/
├── app/
│   ├── main.py          # FastAPI：出图/清单/恢复/诊断接口、生命周期
│   ├── watcher.py       # ctypes 直调 inotify：监听、detached、reattach、兜底扫描
│   ├── registry.py      # SQLite 登记（稿号唯一约束）+ 恢复运行记录
│   └── pdfkit_lite.py   # 零依赖最小 PDF 生成器
├── examples/
│   ├── demo.sh          # 端到端可运行样例（换目录 + 边出图边恢复）
│   └── diagnose_inode.sh# strace / inode 排障脚本（容器内可用）
├── Dockerfile           # 含 strace，便于现场排障
├── docker-compose.yml
└── requirements.txt
```

## 快速开始

### Docker Compose（推荐）

```bash
docker compose up -d --build
curl -s localhost:8000/health | jq
bash examples/demo.sh            # 完整端到端样例
```

数据持久化在宿主机 `./data`（`inbox/` 出图目录 + `registry.db`）。

### 本机直跑（无 docker 的环境）

```bash
python3 -m pip install --target /tmp/pi-deps -r requirements.txt
MODE=local PI_DEPS=/tmp/pi-deps bash examples/demo.sh
```

## API

| 方法/路径 | 说明 |
| --- | --- |
| `POST /publish` `{manuscript, title?}` | 发布完稿 PDF 到出图目录，原子写（临时文件 + rename）。重复稿号 `409`，目录缺失 `503` |
| `GET /manuscripts` | 待校清单：按首次登记顺序返回全部稿号及登记明细 |
| `GET /manuscripts/{id}` | 单个稿号登记信息 |
| `POST /recover` | 原进程内恢复收件并补收。新目录不存在返回 `409` 可重试 |
| `GET /recoveries` | 历次恢复运行报告 |
| `GET /health` | 监听状态：路径当前 inode、watch 绑定 inode、是否 detached、inode 是否错配 |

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

## 实测结果（本机 Linux 6.8 / Python 3.11，真实 uvicorn + inotify 进程）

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
- **detached 后不自动重挂**：题目要求恢复必须由显式 API 在原进程内触发；周期兜底扫描在 detached 期间也跳过，避免在新目录未就绪时产生歧义行为。
- **去重落在持久层**：`registrations.manuscript` 唯一约束，无论事件、兜底扫描还是恢复补收，同稿号只有第一次 insert 生效。
- **恢复串行化**：`_recovery_lock` 非阻塞获取，并发恢复请求返回 `409`。

## 未完成 / 受限事项

- 本交付环境**没有 docker  daemon、没有 root、无法安装 strace**，因此 Compose 路径与 strace 脚本未在本机实跑；已用真实 uvicorn 进程完成等价的端到端自测，inode 证据通过 `/proc/<pid>/fdinfo` 获取。Dockerfile 已内置 strace，`docker compose up -d --build && bash examples/demo.sh` 在有 Docker 的机器上可直接复现。
- 监听基于 Linux inotify，不适用其他平台（题目环境即 Linux）。
- 当前只监听一层目录，不递归子目录（子目录项会计入 `entries_seen` 但其中 PDF 不登记）。
- PDF 为内置极简生成器，满足“按稿号出完稿 PDF”的演示需要；生产排版需替换为真实排版引擎。
