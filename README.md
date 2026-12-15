# Meta Gateway · 个人维护分支

> 这是 [ZiChuanLan/meta-gateway](https://github.com/ZiChuanLan/meta-gateway) 的**个人 fork**，不是官方仓库。
> 基线是上游 **v4.8.3**（`de0edcc`），在其之上叠了 10 个自用补丁。上游的文档、Issue 与 Release 仍然以官方仓库为准。

上游是什么、怎么用、有哪些功能 —— 看[官方文档站](https://zichuanlan.github.io/meta-gateway/)。本文件只记录**这个 fork 和上游的差别**，以及部署与升级该怎么走。

---

## 这个 fork 做了什么

所有改动都在 `master` 上，按主题分在几条分支里（分支只用于保留各自的 PR 历史，部署一律用 `master`）。

### 路由与故障转移

| 提交 | 内容 |
| :--- | :--- |
| `eebff7f` | **路由级 `fallback_models`**：某个模型在上游全部耗尽（限额/下线/持续失败）时，按配置的链自动降级到备用模型，而不是直接把错误抛给下游 |
| `5378d0f` | **`fallback_from` 观测**：attempt 日志记录这次请求是从哪个模型降级过来的，命中率可在日志页直接看 |
| `a3ada51` | **降级时重新应用下游 key 白名单**：修掉"主模型被 key 授权、降级模型没被授权也能通"的越权漏洞 |

### 请求适配与预筛

| 提交 | 内容 |
| :--- | :--- |
| `17cfb48` | **按请求内容预筛渠道**：渠道级 `exclude_request_types`（`image`/`audio`/`video`/`file`/`tools`/`tool_choice`/`stream`/`response_format`）、`exclude_request_rules`（与 `payload_rules` 同一套 match 条件）、`max_request_body_bytes`。每个请求在选渠道之前评估一次，不适合的渠道直接移出候选池，不消耗重试、不影响渠道健康度（参考 uni-api 的 `exclude_request_rules` / `exclude_request_types`） |
| `17cfb48` | **请求体字段注入 `post_body_overrides`**：JSON 对象，路径 → 任意 JSON 值，每条走该渠道的请求都会注入，例如 `{"stream_options.include_usage": true}`，值可写整个对象/数组（参考 uni-api 的 `post_body_parameter_overrides`） |
| `17cfb48` | `payload_rules` 的 `value` 支持 `{"json": ...}` 原始 JSON 形式，可整段写入对象/数组；顺带修掉数值比较类型不一致时的 panic |
| `7754625` | **按模型的超时策略 `timeout_policy`**：渠道级 JSON，`{"default":{...},"models":{"claude-opus-*":{...}}}`，每项可写 `first_byte_seconds`（流式首字，默认 30s）、`idle_seconds`（流式两段间隔，默认 120s）、`total_seconds`（非流式预算，覆盖 `non_stream_timeout_seconds`）；通配匹配、最长模式优先，未写字段逐层继承（参考 uni-api 的 `timeout_policy`） |
| `7754625` | **上下文窗口感知路由**：按请求体估算 prompt + max output tokens，若超过目标模型元数据里声明的 `ContextWindow`，就在花掉一次尝试之前跳过该 member，交给现有的 `fallback_models` / 路由兜底落到窗口更大的模型；不消耗重试次数。元数据没写窗口（=0）时不拦（参考 LiteLLM 的 `context_window_fallbacks`、Claude Code Router 的 `longContext`） |

### 探测与自动化

| 提交 | 内容 |
| :--- | :--- |
| `3c2cb32` | **渠道级 `probe_disabled`**：给单个渠道关掉**全部自动探测**（健康巡检、自动恢复探测、定时模型探测），但正常转发照旧。用于把自动测活当违规、会封号的上游。手动点「立即探测」仍然执行 |
| `a58d558` | **额度耗尽的渠道不再被自动恢复探测"复活"** + 告警去重：之前一批额度用完的渠道会被探测唤醒、再次失败、再次告警，无限循环 |
| `5d1fc15` | **渠道删除后停止遗留的健康巡检循环** + 告警投递失败写日志（此前静默丢弃，出问题查不到） |

### 通知

| 提交 | 内容 |
| :--- | :--- |
| `1543067` | 告警正文带上**渠道名与失败详情**，不必再回控制台对着 ID 查 |

### 部署

| 提交 | 内容 |
| :--- | :--- |
| `1c231b4` | `docker-compose.yml` 的宿主端口改为 `4000:4100`，与生产一致 |

### 关于探测的默认值

这个 fork 的代码没有改探测的默认节奏，但生产实例在**运行设置**里关掉了定时模型探测（`probe_cron` 为空、`probe_auto_disable=0`）—— 那是库里的数据，不是这里的代码，重新部署不会带回来。

---

## 构建与部署

### 镜像

Docker Hub 上的 `zichuanlan/meta-gateway` 是**上游官方镜像，不含本 fork 的补丁**。要跑这些补丁必须本地构建：

```bash
cd /opt/meta-gateway
git pull                                   # 从本仓库取最新
sudo VERSION=4.8.3-local COMMIT=$(git rev-parse --short HEAD) \
  docker compose build meta-gateway
sudo docker compose up -d --no-deps meta-gateway
```

`--no-deps` 是有意的：只重建网关本身，不连带重启 `compose-updater` 侧车。漏了它，侧车会跟着一起重建，正在跑的一键更新任务就断了。

`VERSION` / `COMMIT` 会通过 `-ldflags` 编译进二进制，`GET /healthz` 会原样返回，用来确认跑的到底是哪个版本：

```bash
curl -s http://127.0.0.1:4000/healthz
# {"commit":"1c231b4","status":"ok","version":"4.8.3-local"}
```

注意 `commit` 是**构建那一刻**的 `HEAD`，不是当前 `git rev-parse HEAD`。拉了新代码但没重建，`/healthz` 还会报旧 commit —— 这正好可以用来判断"我到底有没有真的重新构建过"。

**构建很慢。** 两阶段构建，第一段是 `node:24-alpine` 里跑 `npm ci && npm run build` 生成前端产物，第二段才编译 Go。1GB 内存的机器上大约 12 分钟，前端改一行也要全量重建。建议放后台：

```bash
sudo VERSION=4.8.3-local COMMIT=$(git rev-parse --short HEAD) \
  docker compose build meta-gateway > /tmp/build.log 2>&1 &
```

### 端口

`docker-compose.yml` 里固定 `4000:4100`（宿主 4000 → 容器 4100）。容器内 `HTTP_ADDR=:4100`，健康检查也打 4100，改宿主机端口只影响外部访问。

### 必填环境变量

`.env` 不入库（在 `.gitignore` 里），首次部署从 `.env.example` 抄一份：

```bash
ADMIN_TOKEN=$(openssl rand -hex 16)      # 控制台登录密码
MASTER_KEY=$(openssl rand -hex 16)       # 32 字符，加密上游凭据
METRICS_TOKEN=$(openssl rand -hex 16)    # /metrics 抓取令牌
```

> **`MASTER_KEY` 必须和数据库一起备份、一起迁移。** 换一个 `MASTER_KEY` 打开同一个库，所有已存的上游 API Key 都解不开，只能逐个重填。

---

## 升级与同步上游

`origin` 指向本 fork，`upstream` 指向上游官方：

```bash
git remote -v
# origin    https://github.com/pz-forge/meta-gateway.git
# upstream  https://github.com/ZiChuanLan/meta-gateway.git
```

吃掉一个新版本：

```bash
git fetch upstream --tags
git checkout -b sync/vX.Y.Z
git merge upstream/vX.Y.Z          # 冲突大概率集中在 internal/store/*.sql 与 store_test.go
```

合并时最常撞的两处：

- **迁移编号冲突** —— 本 fork 占了 `145`~`149`（`145_route_fallback_models`、`146_proxy_log_fallback_from`、`147_channel_probe_disabled`、`148_channel_request_filters`、`149_channel_timeout_policy`）。上游如果也用了这几个号，把本 fork 的往后挪，并同步改 `internal/store/store_test.go` 里的 `wantMigrations` 常量（当前是 `151`）。
- **`docker-compose.yml`** —— 端口 `4000:4100`、`image:` 指向 `ghcr.io/pz-forge/meta-gateway`、`UPDATE_CHECK_REPO` 指向本 fork，这三处是本 fork 改的，冲突时保留本 fork 的版本。

改完照常验证，再重建：

```bash
go build ./... && go vet ./... && go test ./...
(cd web && npm run typecheck && npm test -- --run)
```

### 关于面板上的「一键更新」

那个按钮执行的是 `docker compose pull` + `up -d --no-build`，**拉的就是 `docker-compose.yml` 里 `image:` 那一行**，所以它装的是这个 fork 自己的镜像，不是上游的。整条链路上有三样东西，缺一个都会"看着成功、其实不对"：

| 环节 | 在哪 | 说明 |
| :--- | :--- | :--- |
| 出镜像 | `.github/workflows/release.yml` | 推 `v*` tag 才跑：等 CI 绿 → 构建 `ghcr.io/pz-forge/meta-gateway`（`:X.Y.Z`、`:X.Y`、`:latest`）→ 建 GitHub Release。推 master 不出镜像，永远不会成为一键更新的目标 |
| 检查更新 | `UPDATE_CHECK_REPO`（默认 `pz-forge/meta-gateway`） | 面板拿它去问 GitHub「有没有新版本」。指向上游的话会提示上游版本号、拉下来却是本 fork 的镜像，所以默认已经指到本 fork |
| 拉取执行 | `compose-updater` 侧车 | 只跑 `compose pull` + `up -d`，不认识镜像名，也不看版本号 |

发一个版本：

```bash
git tag v4.8.4 && git push origin v4.8.4
```

Actions 跑完（约 10 分钟）后，面板出现 v4.8.4，点更新 → 拉 `ghcr.io/pz-forge/meta-gateway:latest` → 重建容器，`/healthz` 的 `version` 变成 `v4.8.4`。

第一次要手动做两件事，之后就不用了：

- **确认 GHCR 包是 public**。workflow 用 `GITHUB_TOKEN` 推，推上去的包默认 private —— 第一次推完去仓库的 Packages 页面把 `meta-gateway` 的可见性改成 public。（或在那台机器上 `docker login ghcr.io` 一次，但那要把凭据放进生产，不推荐。）
- **首次切换镜像要手动 `docker compose pull && docker compose up -d`**：compose 里 `image:` 换了，侧车不会自己发现。之后就都能用按钮了。

不想用 GitHub Actions 也行：`image:` 指到你自己的仓库，本地 `docker build` 再 `docker tag` / `docker push` 同样成立 —— 按钮只认 `image:` 这一行。

上游的 `.github/workflows/release.yml` 只改了三处：登录从 Docker Hub 换成 GHCR（用 `GITHUB_TOKEN`，不需要任何 secret）、`images:` 换成 `ghcr.io/${{ github.repository }}`、权限加上 `packages: write`。CI 门禁、CHANGELOG 抽取、Release 创建和"Release 是否真的发出去了"的校验都原样保留。

---

## 回滚

每次重建前打一个 tag，出问题直接切回去：

```bash
REPO=ghcr.io/pz-forge/meta-gateway   # 换镜像前的旧快照在 zichuanlan/meta-gateway 名下
sudo docker tag "$REPO:latest" "$REPO:rollback-$(date +%Y%m%d-%H%M)"
```

回滚就是把 `IMAGE_TAG` 指到那个 tag 再 `up -d`。注意**迁移不会回退**：库里的 `schema_migrations` 记着已经加过的列，回滚镜像后新列还在，只是旧代码不读它 —— 通常无害，但要心里有数。

下表里的旧快照都在 `zichuanlan/meta-gateway` 名下；`image:` 换成 ghcr 之后想用它们回滚，先补一个同名的 tag（`sudo docker tag zichuanlan/meta-gateway:rollback-xxx ghcr.io/pz-forge/meta-gateway:rollback-xxx`），或者把 `image:` 临时指回 `zichuanlan/meta-gateway`。

现有的锚点（都是重建前的快照，按加补丁的顺序）：

| Tag | 说明 |
| :--- | :--- |
| `zichuanlan/meta-gateway:rollback-pre-patches` | 上游 4.8.3 原样，一条补丁都没有 |
| `zichuanlan/meta-gateway:rollback-28d4210` | 更早的一次构建（`bf9f8becb25d`） |
| `zichuanlan/meta-gateway:rollback-pre-fallback` | 加 `fallback_models` 之前 |
| `zichuanlan/meta-gateway:rollback-pre-fallback-from` | 加 `fallback_from` 之前 |
| `zichuanlan/meta-gateway:rollback-pre-fb-allowlist` | 修白名单漏洞之前 |
| `meta-gateway:rollback-pre-probe-disabled` | 加渠道级探测开关之前（`fad569557ebb`，**没有仓库前缀**，用 `IMAGE_TAG` 引用前先 `docker tag` 补上） |

用 `IMG=$(sudo docker images --format '{{.Repository}}:{{.Tag}}' | grep meta-gateway)` 先看一眼手上到底有哪些，别照着记忆猜名字。

---

## 排障常用

```bash
curl -s http://127.0.0.1:4000/healthz          # {"commit":...,"status":"ok","version":...}
curl -s http://127.0.0.1:4000/readyz           # {"status":"ok"}，库不通时 503
sudo docker logs --tail 100 meta-gateway-meta-gateway-1

# 库在哪（容器卷）
sudo sqlite3 /var/lib/docker/volumes/meta-gateway_meta-gateway-data/_data/meta-gateway.db

# 迁移到哪一条了
sudo sqlite3 <db> 'select * from schema_migrations order by rowid desc limit 3;'
# 表结构（别猜列名）
sudo sqlite3 <db> "select * from pragma_table_info('channels');"
```

数据库是 `sudo` 才能读的（`0600`，属主是容器内的 `10001`）。迁移文件名是主键，所以 `schema_migrations` 的行数等于 `internal/store/*.sql` 的文件数。

---

## 许可

上游以 **MIT License** 发布，本 fork 沿用同一许可，原始版权声明保留在 [LICENSE](LICENSE)。

仓库里不含任何上游密钥、服务器地址或用户数据；实例内的凭据由 `MASTER_KEY` 加密后存放在本地 SQLite。

上游项目：[ZiChuanLan/meta-gateway](https://github.com/ZiChuanLan/meta-gateway) · [文档站](https://zichuanlan.github.io/meta-gateway/)
