# 每日快照备份派发 API（FastAPI + SQLite）

各机房站点按**当地 IANA 时区**在值班员设定的**不跨午夜、分钟粒度**窗口内，
每日派发一次快照备份任务。备份程序每次调用 `POST /claims` 领取一项任务，
服务端直接用一条带索引的 SQL 找出“当前 UTC 时刻落在窗口段内、且该站点
当地日尚未派发”的站点，无需逐站扫描。

在此基础上，v1.1 增加**值班员交班补收（超时 + 恢复记录）**能力：领用接口
返回派发编号，备份程序按编号报完成，服务端以**首次登记时间**为准；派发满
30 分钟未登记完成即记一次超时（恰在截止时刻登记也算迟到），超时记截止
时刻、恢复记首次登记时刻。迟到回执到达时，同一派发的超时与恢复都可查且
超时排在恢复前；游标翻页支持重启续读与停机积压的分批补收；多进程共用
SQLite 时重报/查询/补收并发也不会产生重复记录。详见下文
[“交班补收：超时与恢复记录”](#交班补收超时与恢复记录) 与 `DELIVERY.md`。

## 需求与实现对照

| 需求 | 实现方式 |
| --- | --- |
| 固定 IANA 时区 | `sites.timezone` 存 IANA 名，Python `zoneinfo` 计算，容器内置 `tzdata` |
| 分钟级、不跨午夜的窗口 | 窗口存为当日分钟数 `start_min/end_min`，校验 `0 <= start < end <= 1440`，拒绝跨午夜 |
| 按当地时钟、每日一次 | 每个当地日物化 UTC 段；`dispatches` 上 `UNIQUE(site_id, local_date)` 硬保证一次/日，并发与重启同样生效 |
| 领用无需逐站扫描 | 窗口预物化为 `window_segments(start_utc, end_utc)`，领用是一条区间命中 SQL（`start_utc <= now < end_utc` + `NOT EXISTS` 已派发） |
| 夏令时回拨，两个重复时段都可领 | 逐分钟 fold 0/1 往返校验，模糊分钟产生两个 UTC 段，均写入物化表，都能被区间查询命中 |
| 同一当地日只派一次 | 无论命中哪个段，唯一键是 `(site_id, local_date)`；第二段命中时该站点已存在派发记录，被 `NOT EXISTS` 过滤 |
| 春跳跳过整个窗口，当天不补派 | 缺口分钟 fold 往返校验全部失败 → 当天无段，`daily_windows.status='skipped'`，无任何可领时刻，也不会事后补派 |
| 改窗口后新领用按新窗口，已派任务可查回 | 改窗口自增 `window_ver`，使当天及以后的物化行失效并按新窗口重建；`dispatches` 快照当时的 `start_min/end_min`，永不被改动，可按站点+当地日查回 |
| 并发领用安全 | 进程内锁 + SQLite `BEGIN IMMEDIATE` 写事务 + 唯一索引兜底；竞态落败方收到 409 |
| 重启后状态一致 | WAL 持久化到卷；启动只在库为空时播种，重启不重建数据 |

### DST 段是怎么算出来的（`app/scheduling.py`）

遍历窗口内每个挂钟分钟，分别以 `fold=0/1` 构造本地时间转 UTC，再转回本地：
只有**能精确还原成同一挂钟分钟且 fold 相同**的 UTC 瞬间才有效。

- 普通分钟：仅 fold 0 有效 → 1 个瞬间；
- 回拨模糊分钟：fold 0、fold 1 各有效 → 2 个瞬间（两个重复时段都可领）；
- 春跳缺口分钟：两个 fold 都无法还原 → 丢弃；整窗全丢则当天无段。

有效分钟区间随后在 UTC 轴上合并相邻区间：普通日 1 段，回拨日通常 2 段，
回拨第二次出现跨越 fold 边界时会正确合并成一个连续 UTC 段。

## 交班补收：超时与恢复记录

### 语义（与需求逐条对应）

| 需求 | 实现方式 |
| --- | --- |
| 只跟踪上线后的新派发 | `system_meta.go_live_at` 记录跟踪上线时刻：默认在新版本首次启动时盖当前 UTC；也可用环境变量 `BACKUP_GO_LIVE_AT` 或 `PUT /admin/tracking` 设定。补收扫描只选 `dispatched_utc >= go_live_at` 的派发；更早的历史派发不报、不记 |
| 领用返回派发编号 | `POST /claims` 响应新增 `dispatch_id`（`dispatches.id` 整数）与 `dispatch_no`（`DISP-00000001` 形式）；`GET /dispatches` 同样带 `dispatch_no` |
| 按编号报完成 | `POST /dispatches/{ref}/complete`，`ref` 可填整数 id 或 `DISP-########`；返回该派发的超时/恢复记录 |
| 以服务端首次登记时间为准 | 恢复行 `occurred_at_utc` 只在首次插入时写入；重复/并发重报走存在性检查 + `UNIQUE(dispatch_id, record_type)`，永不更新该时间，响应 `idempotent_replay=true` |
| 满 30 分钟未完成记一次超时 | 截止时刻 `deadline = dispatched_utc + 30min`（阈值可用 `BACKUP_TIMEOUT_MINUTES` 调整，默认且需求值为 30）。补收扫描为每个到期且无“准时恢复”的派发插入一条 `timeout` |
| 恰在截止时登记也算迟到 | 准时判定为严格 `recovery_at < deadline`；`recovery_at == deadline` 判迟到，仍补超时（边界有参数化测试） |
| 超时记截止时刻，恢复记首次登记时刻 | `backup_records.occurred_at_utc`：超时=deadline；恢复=首次登记的服务端 UTC。另有 `registered_at_utc` 记录该行被服务端登记/补收的时刻 |
| 迟到时两条都可查、超时排在恢复前 | `GET /dispatches/{ref}/records` 按 `CASE record_type WHEN 'timeout' THEN 0 ELSE 1 END, id` 排序；新迟到对在同一事务内**先插超时再插恢复**，登记序号也保证超时在前 |
| 截止时没人查 / 服务停机也不丢 | 超时不依赖定时器恰好触发：`GET /records` 默认先做**有界**补收、`POST /records/reconcile` 手动触发、后台 sweeper 分批排空；任何时候补收都按历史 deadline 回填正确时间戳。停机期间的积压在重启后由启动即跑的 sweeper / 首次查询 / 迟到回执三条路径收敛 |
| 两进程共用数据库，并发不重复 | 每个写事务 `BEGIN IMMEDIATE` + `busy_timeout=30s`；`backup_records` 上 `UNIQUE(dispatch_id, record_type)` 硬保证每派发每类型一行；进程内 `RLock` 串行化。含真实双进程 multiprocessing 测试与 12 线程并发测试 |
| 记录带站点、派发编号、类型 | 每行冗余 `site_id/site_code`、`dispatch_id/dispatch_no`、`record_type`（`timeout`/`recovery`，响应同时给别名 `type`） |
| 游标翻页、重启后续读 | `GET /records?cursor=<opaque>&limit=<1..200>`，游标是 `base64url({"v":1,"id":<最后一条登记序号>})`；按自增 `id` 升序 keyset 分页，`next_cursor/has_more` 返回下一页；游标只依赖持久化的 `backup_records.id`，新进程用同一游标继续 |
| 停机积压时先取一页、报完成不等整批 | 补收按批处理（`BACKUP_RECONCILE_BATCH` 默认 200；`GET /records` 每次只补 `limit` 条），每批一个短事务；首页只读一页 + 至多一批；`complete` 只处理单个派发的短事务；后台 sweeper 逐批排空。测试用 12 条积压 + 批大小 5 验证首页只补 5 条且游标逐页 drain，中途完成上报正常 |

### 为什么游标按登记序号而不是事件时间

补收的超时其 `occurred_at_utc` 是过去的截止时刻，但行是在补收时才写入、
拿到新的自增 `id`。若按事件时间做 keyset 游标，晚到的补收行可能落在已翻
过的位置之后而被跳过。按单调登记序号分页把“补收日志”当作 append-only
事件流：任何后到的记录（含积压超时、迟到恢复）都在流尾，游标 `id > last`
永不丢行、不重行；事件的真实语义时间保存在 `occurred_at_utc`，单派发视图
再按类型/时间排序。这正是交班补收场景需要的语义。

### 新增 API（详见下表）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/admin/tracking` | 查看 `go_live_at_utc`、`timeout_after_minutes`、`reconcile_batch` |
| PUT | `/admin/tracking` | 设置 `{"go_live_at":"2026-12-02T00:00:00Z"}`（ISO 时刻） |
| POST | `/dispatches/{ref}/complete` | 备份程序按派发编号报完成；幂等；返回 `late` 与该派发记录对 |
| GET | `/dispatches/{ref}/records` | 单派发的超时/恢复轨迹（超时在前） |
| GET | `/records` | 游标记录流：`cursor/limit/type(dispatch_id/site_id)/reconcile` |
| POST | `/records/reconcile?limit=` | 手动触发一批超时补收，返回 `scanned/timeouts_created/pending_timeouts` |

`POST /claims` 的响应在原有字段外增加：

```json
{
  "dispatch_id": 12,
  "dispatch_no": "DISP-00000012",
  "...": "原有站点/窗口/时刻字段不变"
}
```

完成上报示例（迟到）：

```bash
curl -sS -X POST http://localhost:8000/dispatches/DISP-00000012/complete | python3 -m json.tool
# -> {"late": true, "idempotent_replay": false,
#     "records": [{"record_type":"timeout",  "occurred_at_utc":"2026-12-02T11:30:00Z", ...},
#                 {"record_type":"recovery","occurred_at_utc":"2026-12-02T11:35:10Z", ...}]}
```

## 数据模型（SQLite，WAL）

- `sites`：站点、时区、窗口分钟数、窗口版本号 `window_ver`
- `daily_windows`：每站点每当地日一行，记录窗口版本与 `open/skipped` 状态
- `window_segments`：物化 UTC 半开区间 `[start_utc, end_utc)`，回拨日多行
- `dispatches`：派发记录，`UNIQUE(site_id, local_date)`，含窗口快照；`id` 即派发编号
- `system_meta`：键值元数据，目前存 `go_live_at`（跟踪上线切点）
- `backup_records`：超时/恢复记录，`UNIQUE(dispatch_id, record_type)` 保证
  每派发每类型仅一行；`id` 是游标序号；`occurred_at_utc` 对超时为截止时刻、
  对恢复为首次登记时刻

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/sites` | 站点及当前窗口 |
| POST | `/sites` | 新建站点（code/name/timezone/window_start/window_end） |
| PATCH | `/sites/{id}/window` | 修改窗口 `{"window_start":"HH:MM","window_end":"HH:MM"}` |
| POST | `/claims?at=2026-11-01T05:45:00Z` | 领一项任务；`at` 可省略（取真实当前 UTC），演示时可指定任意 UTC 时刻；响应含 `dispatch_id`/`dispatch_no` |
| GET | `/dispatches?site_id=&local_date=YYYY-MM-DD` | 按站点/当地日查回已派任务（含 `dispatch_no`） |
| GET | `/sites/{id}/schedule?local_date=YYYY-MM-DD` | 查看某当地日物化出的 UTC 段与 `open/skipped` 状态 |
| POST | `/dispatches/{ref}/complete` | 备份程序按派发编号报完成（幂等，首次登记为准） |
| GET | `/dispatches/{ref}/records` | 该派发的超时+恢复轨迹（超时在前） |
| GET | `/records?cursor=&limit=&type=&dispatch_id=&site_id=&reconcile=` | 游标翻页的补收记录流 |
| POST | `/records/reconcile?limit=` | 手动触发一批超时补收 |
| GET/PUT | `/admin/tracking` | 查看/设置上线切点与超时阈值配置 |

交互式文档：服务启动后访问 `/docs`。

## 用 Docker Compose 启动

```bash
docker compose up --build -d
curl http://localhost:8000/health
```

SQLite 数据文件位于命名卷 `backup-data`（容器内 `/data/backups.db`）。
新增的可调环境变量（`docker-compose.yml` 已给出默认值）：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `BACKUP_TIMEOUT_MINUTES` | `30` | 超时阈值分钟数（需求固定 30） |
| `BACKUP_RECONCILE_BATCH` | `200` | 后台 sweeper / 手动补收每批最多处理的派发数 |
| `BACKUP_SWEEP_INTERVAL_SECONDS` | `30`（compose 设为 `10`） | 后台分批排空间隔；`0` 关闭后台线程（查询/上报时的惰性补收仍保证正确） |
| `BACKUP_GO_LIVE_AT` | 未设置 | 跟踪上线切点；不设则新版本首次启动盖当前 UTC。演示脚本会自行 `PUT /admin/tracking` 把切点设到 7 天前 |

可选的**双进程共用同一数据库**演示（不影响普通 `docker compose up`）：

```bash
docker compose --profile multi-process up --build
# 第二个 API 进程在宿主 8001 端口，与主服务共用 backup-data 卷
curl http://localhost:8001/health
```

跨进程并发安全的自动化证据见 `tests/test_cross_process.py`（两个 fork 进程
同时重报/补收/翻页，最终每派发恰有一条超时、一条恢复）。

## 本地运行（无 Docker 时）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
BACKUP_DB_PATH=./data/backups.db uvicorn app.main:app --reload
```

## 可指定 UTC 时刻的演示

`demo/demo.sh` 用固定 `?at=` UTC 时刻完整演示：回拨双时段、春跳整天跳过、
普通日一次/日、窗口改动后新领用按新窗口、已派任务查回、非法输入拒绝。

```bash
# 服务已在 localhost:8000 运行后：
BASE_URL=http://localhost:8000 ./demo/demo.sh
```

播种的 4 个演示站点：

| code | 时区 | 窗口（当地） | 用途 |
| --- | --- | --- | --- |
| ny-fallback | America/New_York | 01:30–02:30 | 回拨双时段（2026-11-01） |
| eu-fallback | Europe/London | 01:15–02:15 | 伦敦回拨（2026-10-25） |
| sh-fixed | Asia/Shanghai | 02:00–03:00 | 无 DST 固定偏移 |
| ny-skip | America/New_York | 02:10–02:50 | 春跳整天被跳过（2026-03-08） |

## 告警补收演示（超时 + 恢复）

`demo/demo_reconcile.sh` 是带**自检断言**的 API 请求演示（42 项检查），按
真实时钟动态构造场景，可直接对 Compose 服务运行：

```bash
docker compose up --build -d
./demo/demo_reconcile.sh            # 默认 BASE_URL=http://localhost:8000
# 或对本地 uvicorn：BASE_URL=http://127.0.0.1:8011 ./demo/demo_reconcile.sh
```

脚本流程与对应需求：

1. `GET /health`、`GET /admin/tracking` 确认 30 分钟阈值；`PUT /admin/tracking`
   把上线切点设为 7 天前（保证模拟的历史派发都在跟踪范围内）；
2. **准时完成**：新建 UTC 全天窗口站点 → `POST /claims`（返回 `dispatch_id`/
   `dispatch_no`）→ 立即 `POST /dispatches/{id}/complete`，断言 `late=false`、
   只有一条 recovery；用 `DISP-########` 编号重复上报，断言幂等且首次登记
   时间不变；
3. **停机积压**：建 6 个站点并用 `?at=` 把派发钉在 35/50/70/90/120/150 分钟
   前（截止时刻均已过）；
4. **游标补收**：`GET /records?limit=3` 首页只触发一批 3 条补收
   （响应 `reconciled` 可见 `timeouts_created=3, pending_timeouts=3`），
   随后用 `next_cursor` 逐页 drain；逐条 `GET /dispatches/{id}/records` 核对
   超时时刻恰为各自 deadline；
5. **迟到回执**：对最早一条积压派发按编号报完成，断言 `[timeout, recovery]`
   顺序、超时时间=截止时刻、恢复时间=本次首次登记；
6. **并发风暴**：8 个并行重报 + 4 个并行翻页 + 2 个并行补收，全部 200，
   事后该派发仍恰有 2 条记录、顺序不变、首次时间不变。

脚本结束时打印 `checks passed/failed`，有任何不变量失败则以非零码退出。
重复运行会使用带时间戳的新站点；若想从头看完整游标流，可
`docker compose down -v` 清卷后再跑。

## 测试

```bash
pip install -r requirements.txt pytest httpx
python -m pytest tests/ -v
```

当前共 **48 个测试全部通过**：

- `tests/test_scheduling.py`：段计算单元测试（普通日、纽约/伦敦回拨、
  春跳全跳过与部分跳过、边界短窗、时间校验）
- `tests/test_api.py`：API 端到端（一次/日、回拨两段都可领但只派一次、
  春跳不补派、窗口改动、10 线程并发、模拟重启持久化、错误输入）
- `tests/test_tracking.py`：截止时刻/迟到边界（含恰在 30 分钟）、派发编号
  解析、游标编解码与非法游标
- `tests/test_reconciliation.py`：编号返回、准时完成与重报幂等、恰好截止
  迟到、早 1 秒准时、迟到成对记录顺序与时间戳、先补超时后补恢复、游标全量
  翻页与**重启后续读**、12 条积压的有界首页与游标 drain（中途完成上报）、
  12 线程并发无重复、过滤与 400/404/422、管理端点、go-live 范围
- `tests/test_cross_process.py`：**两个 fork 进程**共用同一 SQLite 文件，
  各自 15 轮重报 + 补收 + 翻页并发，最终每派发恰 1 条 timeout + 1 条 recovery

## 目录

```
app/
  scheduling.py   # 挂钟窗口 -> UTC 段（fold 往返校验 + 合并）
  tracking.py     # 30 分钟截止/迟到判定、派发编号、游标编解码、记录序列化
  db.py           # SQLite 连接/WAL/schema（sites/windows/segments/dispatches/
                  #   system_meta/backup_records）/自动关闭连接的上下文
  service.py      # 物化、领用事务、窗口改动、完成上报、有界补收、游标查询
  main.py         # FastAPI 路由、播种、后台分批补收线程与配置
demo/
  demo.sh              # 指定 UTC 时刻的 DST 演示（原有）
  demo_reconcile.sh    # 告警补收 API 演示（42 项自检，含并发风暴）
tests/
  test_scheduling.py      # 段计算单元测试
  test_api.py             # 派发 API 端到端与并发/重启
  test_tracking.py        # 截止边界/编号/游标单元测试
  test_reconciliation.py  # 超时恢复补收端到端（含重启续读、积压、线程并发）
  test_cross_process.py   # 双进程共用 SQLite 的并发不重复测试
DELIVERY.md         # 本次交付说明：实现内容、验证结果、未完成事项
Dockerfile, docker-compose.yml, requirements.txt
```
