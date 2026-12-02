# 交付说明：交班补收备份超时与恢复记录

日期：2026-12-02
分支：`main`（工作区改动，未执行 git commit——按约定提交需用户明确要求）

## 1. 任务目标回顾

值班员交班时需要补收两类记录：备份**超时**（派发满 30 分钟未登记完成）与
**恢复**（备份程序按派发编号上报完成）。硬性约束：

1. 只跟踪上线后的新派发；领用接口返回派发编号；完成以服务端**首次登记时间**为准。
2. 满 30 分钟未完成记一次超时；**恰在截止时刻登记也算迟到**；超时记截止时刻，
   恢复记首次登记时刻。
3. 迟到回执时，该派发的超时与恢复都能查到，**超时排在恢复前**；截止时无人查询
   或服务停机都不能丢记录。
4. 两个进程共用数据库时，重报与查询并发不得产生重复记录；记录带站点、派发编号、
   类型。
5. 值班员用游标翻页，重启后可接着读；停机积压时首页可先取、完成上报不等整批
   补完。
6. Docker Compose 启动；附 API 请求演示；自测准时完成与停机后补收；写明实现、
   验证结果与未完成事项。

## 2. 实现内容

### 新增/修改文件

| 文件 | 状态 | 内容 |
| --- | --- | --- |
| `app/tracking.py` | 新增（163 行） | 30 分钟截止时刻计算、`recovery_at >= deadline` 迟到判定（等号算迟到）、`DISP-########` 编号与引用解析、不透明游标编解码（`base64url({"v":1,"id":...})`）、记录序列化 |
| `app/db.py` | 修改 | SCHEMA 新增 `system_meta`（存 `go_live_at`）与 `backup_records`（`UNIQUE(dispatch_id, record_type)`、派发/类型索引）；全部 `CREATE TABLE IF NOT EXISTS`，对旧库 additive 迁移 |
| `app/service.py` | 修改 | `Service` 增加可注入时钟与阈值/批大小配置；`claim` 返回 `dispatch_id/dispatch_no` 并使用时钟缝；新增 `get/set_go_live`、`report_completion`（幂等首次登记）、`reconcile_timeouts`（有界批次补收）、`list_records`（游标流）、`dispatch_records`（超时在前轨迹） |
| `app/main.py` | 修改 | 新增 6 个路由（见下）；环境变量配置；lifespan 中启动后台分批补收线程（可关）；版本 1.1.0 |
| `docker-compose.yml` | 修改 | 增加 `BACKUP_TIMEOUT_MINUTES/BACKUP_RECONCILE_BATCH/BACKUP_SWEEP_INTERVAL_SECONDS` 等环境变量；新增 `multi-process` profile 的可选第二进程（共用 `backup-data` 卷、宿主 8001） |
| `Dockerfile` | 修改 | 更新并发安全说明注释；启动命令不变（与本地验证命令一致） |
| `README.md` | 修改 | 新增“交班补收：超时与恢复记录”专章（需求对照、游标设计理由、API、演示、测试、目录） |
| `demo/demo_reconcile.sh` | 新增（333 行，可执行） | 42 项自检的 API 演示：准时完成+重报幂等、6 条停机积压、游标分批补收、迟到成对记录、8 路并发风暴、游标复用 |
| `tests/test_tracking.py` | 新增（81 行） | 截止边界参数化（恰 30 分钟迟到、早 1 秒准时）、编号解析、游标往返/非法游标 |
| `tests/test_reconciliation.py` | 新增（519 行） | 17 个端到端测试（见第 4 节） |
| `tests/test_cross_process.py` | 新增（106 行） | 两个 fork 进程共用同一 SQLite 文件的并发不重复测试 |
| `DELIVERY.md` | 新增 | 本文件 |

原有 `app/scheduling.py`、`app/__init__.py`、`demo/demo.sh`、
`tests/test_api.py`、`tests/test_scheduling.py`、`requirements.txt`、
`.gitignore` 未改逻辑；原 20 个测试全部保持通过。

### 新增 API

| 方法与路径 | 行为 |
| --- | --- |
| `GET /admin/tracking` | 返回 `go_live_at_utc / timeout_after_minutes=30 / reconcile_batch` |
| `PUT /admin/tracking` | 设置上线切点 `{"go_live_at":"...Z"}`（非法时刻 400） |
| `POST /dispatches/{ref}/complete` | 按编号（整数 id 或 `DISP-########`）报完成；服务端时钟首次登记为恢复时刻；迟到则同事务确保超时行；重报幂等；未知派发 404、坏编号 400 |
| `GET /dispatches/{ref}/records` | 该派发记录对，SQL `ORDER BY CASE record_type WHEN 'timeout' THEN 0 ELSE 1 END, id` |
| `GET /records` | 游标流：`cursor/limit(1..200)/type/dispatch_id/site_id/reconcile`；默认先跑一页大小的有界补收再读；返回 `items/next_cursor/has_more/reconciled` |
| `POST /records/reconcile?limit=` | 手动一批补收，返回 `scanned/timeouts_created/pending_timeouts` |

`POST /claims` 响应新增 `dispatch_id`、`dispatch_no`（原字段不变，旧演示与
旧测试无需修改）。

### 关键正确性设计

- **边界语义**：`deadline = dispatched_utc + 30min`（全部秒级 UTC 定宽字符串，
  字典序即时间序）；准时条件严格 `recovery_at < deadline`，等号判迟到。
- **不丢超时**：超时不依赖 deadline 时刻的定时器。三条收敛路径——
  `GET /records` 默认的有界补收、`POST /records/reconcile`、后台 sweeper
  启动即排空并按间隔续跑；迟到完成上报在同一短事务内自愈插入超时。补收时
  `occurred_at_utc` 一律重算为历史 deadline，因此停机多久都能补出正确时刻。
- **不重复**：`backup_records UNIQUE(dispatch_id, record_type)` 硬约束；
  所有写事务 `BEGIN IMMEDIATE` + `busy_timeout=30s`；事务内先 SELECT 存在性
  再 INSERT，`IntegrityError` 兜底；进程内 `RLock` 串行化。跨进程/跨线程均验证。
- **游标与积压**：游标是最后一条记录的自增 `id`（登记序号），按 `id ASC`
  keyset 分页。补收行携带历史事件时间但取得新序号，故晚到的补收永远在流尾，
  不会因事件时间乱序被游标跳过；游标只依赖持久化行 id，重启后用
  `next_cursor` 即可续读。每批补收有上限（首页请求只补 `limit` 条；sweeper
  每批 `BACKUP_RECONCILE_BATCH`），每批独立短事务；完成上报只触碰单个派发，
  不等待整批积压。
- **上线切点**：`system_meta.go_live_at` 首次启动盖当前 UTC（真实上线），
  可用环境变量或管理接口预置；补收 SQL 与完成上报的 tracked 判定都按
  `dispatched_utc >= go_live_at` 过滤；切点之前的旧派发可报完成但不写跟踪记录。

## 3. 自测：准时完成

- 单元层 `tests/test_tracking.py` 参数化验证：`deadline` 恰为派发 +30 分钟；
  恢复时刻等于 deadline → `late=True`；早 1 秒 → `False`。
- API 层 `test_on_time_completion_only_recovery_and_replay_keeps_first_time`：
  注入可控时钟，T0 领用、T0+5min 上报 → `late=false`、仅一条 recovery；
  T0+7min 用 `DISP-...` 编号重报 → `idempotent_replay=true` 且
  `registered_at_utc` 保持首次时间；时钟推到 T0+37 后跑补收，因恢复严格
  早于截止，**不**产生超时。
- 边界专项 `test_completion_exactly_at_deadline_counts_as_late`（时钟推进
  整 30 分钟上报）断言 `late=true`、两条记录顺序 `[timeout, recovery]`、
  两条 `occurred_at` 均为 `10:30:00Z` 且超时 `sequence` 更小；
  `test_completion_one_second_before_deadline_is_on_time` 验证早 59 秒准时。
- 真实 HTTP 演示 `demo/demo_reconcile.sh` 第 1 节用真实时钟“领用后立即上报”，
  42 项检查全过（见第 4 节）。

## 4. 自测：停机后补收与并发

- `test_timeout_can_be_backfilled_by_sweep_then_late_recovery_follows`：
  时钟过截止 31 分钟且期间无查询/上报，手动补收生成唯一超时且时间=deadline；
  再次补收 `created=0`；随后迟到上报追加 recovery，顺序仍超时在前。
- `test_late_receipt_without_prior_sweep_creates_ordered_pair`：不先补收，
  直接在 T0+35min 上报，同一事务生成 `timeout@T0+30` 与
  `recovery@T0+35`；5 轮重报 + 5 轮补收后仍恰好 2 行。
- `test_bounded_first_page_then_cursor_drains_downtime_backlog`：12 条全部
  逾期且无记录的积压，批大小配置为 5；首次 `GET /records?limit=5` 响应
  `reconciled.timeouts_created=5, pending_timeouts=7`（首页不等整批）；
  中途对未补收的一条派发报完成；随后用游标逐页 drain，最终 13 个序号
  （12 超时 + 1 恢复）无重复，`GROUP BY ... HAVING c>1` 为空。
- `test_cursor_pagination_walks_all_and_resumes_after_restart`：27 条记录
  翻页收集 27 个唯一有序序号；在第 2 页游标处用**全新 `create_app` 句柄
  打开同一 DB 文件**模拟重启，从该游标继续恰好拿到剩余记录。
- `test_concurrent_reports_and_queries_in_process_no_duplicates`：12 线程
  （6 个各 20 次重报同一派发 + 6 个各 20 次翻页/补收），事后 DB 中该派发
  `{timeout:1, recovery:1}`。
- `tests/test_cross_process.py::test_two_processes_concurrent_reports_and_sweeps_create_no_duplicates`：
  两个 fork 进程各持独立 `Database/Service`，Barrier 同步后各 15 轮
  重报+补收+翻页；两进程退出码 0、无异常；最终每派发恰 1 条 timeout、
  1 条 recovery，全表序号唯一。
- 真实 HTTP 演示（对本地 uvicorn，环境与 compose 一致）：
  - 全新库 + sweeper 关闭：`BASE_URL=http://127.0.0.1:8012 ./demo/demo_reconcile.sh`
    → `DEMO_EXIT=0`，`checks passed: 42 / failed: 0`；日志可见首页
    `timeouts_created=3, pending_timeouts=3`、次页 `created=3, pending=0`。
  - 类 Compose 环境（`BACKUP_TIMEOUT_MINUTES=30 BACKUP_RECONCILE_BATCH=200
    BACKUP_SWEEP_INTERVAL_SECONDS=10`）全新库 + 后台 sweeper：
    同样 `42 passed / 0 failed / DEMO OK`，8 路并发上报 HTTP 码全 200，
    服务日志无 traceback。
  - 对 8011（sweeper 5s）首次运行时观察到后台 sweeper 在翻页间隙排空
    剩余积压，服务日志无错误；当时脚本自身的并发码汇总有一个换行处理小 bug
    （把 `200` 拼成 `200200...` 导致 1 个脚本检查误报），已修复并在 8012/8013
    复跑全绿——服务端行为始终正确（事后记录数与顺序检查均通过）。
- 回归：原 `demo/demo.sh` 对升级后的服务（全新库）退出码 0，输出无
  Traceback/500，领用响应已带 `dispatch_id/dispatch_no`；原 20 个测试全过。
- 迁移验证：把仓库内旧 schema 的 `data/backups.db` 复制到 /tmp 后用新代码启动，
  7 张表共存、4 个播种站点正常、新流程可跑通。需要如实说明：测试中
  `from app.main import create_app` 会执行模块底部既有的 `app = create_app()`
  （原项目即如此），其默认路径 `./data/backups.db` 因此被新 SCHEMA 以
  `CREATE TABLE IF NOT EXISTS` 附加迁移（新增两张表，原 5 张表与数据不受影响）。
  该文件是 `.gitignore` 忽略的运行时产物，且 Compose 实际使用命名卷
  `/data/backups.db` 而非仓库内文件；核对后我已用基线提交中的 blob
  （`git show HEAD:data/backups.db`，49152 字节、旧 5 表、md5
  `bea1a9c8…478`）把仓库内该文件恢复为交付前原样并清理了 WAL 侧车。
  后续在本机跑 pytest/uvicorn 时它会按设计再次被幂等迁移。

## 5. 验证结果汇总（实际执行）

| 验证 | 命令 | 结果 |
| --- | --- | --- |
| 全量测试（最终） | `python3 -m pytest tests/ -q` | **48 passed, 1 warning in 6.05s**（连续 3 次运行均 48 passed） |
| 其中新增 | `pytest tests/test_tracking.py tests/test_reconciliation.py` | 27 passed |
| 跨进程 | `pytest tests/test_cross_process.py` | 1 passed |
| 原有回归 | `pytest tests/test_api.py tests/test_scheduling.py` | 20 passed |
| 新演示（类 Compose 环境） | `BASE_URL=http://127.0.0.1:8013 ./demo/demo_reconcile.sh` | 退出 0，**42/42 检查通过，DEMO OK** |
| 原 DST 演示回归 | `BASE_URL=http://127.0.0.1:8010 ./demo/demo.sh` | 退出 0，无错误 |
| 脚本语法 | `bash -n demo/demo_reconcile.sh` | OK |
| 编译 | `python3 -m compileall app tests` | OK |
| Compose YAML | `python3 -c "import yaml; yaml.safe_load(open('docker-compose.yml'))"` | 解析通过，2 个服务 + 1 卷 |
| OpenAPI | `GET /openapi.json` | 11 个路径，6 个新路径全部注册 |

测试环境说明：本沙箱系统 Python 3.11 无 pip/venv 且无 Docker CLI/daemon
（仅有 `docker-init`），因此依赖是用 `get-pip.py --user --break-system-packages`
安装到用户目录后以 `python3 -m pytest` 与 `python3 -m uvicorn app.main:app`
验证；容器内 `Dockerfile` 以 root 在 `python:3.11-slim` 中
`pip install -r requirements.txt`，依赖声明未变（`fastapi/uvicorn/pydantic/tzdata`），
新增代码只使用标准库 + 已有依赖。

## 6. Docker Compose 启动方式（交付给验收方）

```bash
cd /workspace
docker compose up --build -d
curl http://localhost:8000/health
./demo/demo_reconcile.sh            # 42 项自检；脚本默认 BASE_URL=http://localhost:8000
python3 -m pytest tests/ -v         # 如容器外有 Python 环境
```

可选双进程：`docker compose --profile multi-process up --build`
（第二进程在宿主 8001，共用 `backup-data` 卷）。

**本环境未能实际执行 `docker compose build/up`**：沙箱内没有 docker 客户端
也没有 Docker daemon/socket，且当前用户非 root、无 sudo。已用与 Dockerfile
完全相同的启动命令（`uvicorn app.main:app --host 0.0.0.0 --port 8000`）
和 compose 中相同的环境变量在本地起服务完成全部 HTTP 与演示验证，Compose
YAML 已通过解析校验。验收环境具备 Docker 时应可直接构建运行；若构建期
pip 访问 PyPI 受限，需配置镜像源（与本次改动无关的既有构建前提）。

## 7. 未完成 / 已知事项

1. **未在真实 Docker daemon 中构建镜像**（环境限制，见第 6 节）；这是唯一
   未在本机闭环的验证项，代码与启动命令已用等价方式验证。
2. **未做 git commit**：用户未要求提交；当前全部改动在工作区。仓库 git 索引
   处于平台归档快照状态（原文件在索引中标记为删除、工作区为重新展开的
   完整项目），验收以工作区文件与测试/演示结果为准。
3. 后台 sweeper 是“及时登记”的增强，不是正确性依赖：即使关闭
   （`BACKUP_SWEEP_INTERVAL_SECONDS=0`），`GET /records` 的惰性有界补收与
   完成上报事务仍保证记录齐全；sweeper 每轮只处理一批，超大积压的完全排空
   时间取决于批大小与轮询间隔（可通过环境变量调大）。
4. 管理端点 `/admin/tracking` 与完成/查询接口沿用原项目的无鉴权设计
   （内网值班工具 + 演示定位）；若要上生产，建议在反向代理层加认证/审计。
5. 游标按服务端登记序号（append log 顺序）而非事件时间排序；事件真实时间在
   `occurred_at_utc`，单派发视图按类型+时间排序。这是为保证乱序补收/重启
   续读不丢行而做的有意设计，已在 README“为什么游标按登记序号”说明。
6. 演示脚本面向全新 Compose 卷运行；重复运行会创建带时间戳的新站点且每条
   不变量都按本次派发 id 直查校验，仍会通过；但若在同一卷上大量重复运行，
   游标遍历段会经过历史行（脚本页数上限 60 页 ×3 条），干净的完整游标演示
   建议 `docker compose down -v` 后重跑。
7. 阈值 30 分钟为需求固定值，同时保留 `BACKUP_TIMEOUT_MINUTES` 配置与
   Service 构造参数以便测试和运维；生产默认值即为 30，边界语义按需求实现。
