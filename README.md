# redis-bbolt

项目拆分为两个独立可执行程序，共用 `internal/store` 底层编码与 bbolt 存储逻辑（确保数据格式 100% 一致，不会漂移）：

1. **`bbolt-api`**：轻量 HTTP KV 与持久化 FIFO 队列 API 服务（不链接 `go-redis`，仅依赖标准库与 bbolt）。所有业务接口统一使用 **`POST` + JSON Body**，所有响应（含 `400`/`401`/`404`/`405`/`413`/`500`）全部返回统一 JSON 格式。
2. **`redis-bbolt-migrate`**：Redis Hash 与 bbolt 之间的严格完整双向导入导出工具。

## 目录结构

```text
redis-bbolt/
├── go.mod
├── go.sum
├── internal/store/            # 共用 bbolt 存储层（hash:<name>、queue:<name>、O(1) 计数）
├── cmd/bbolt-api/             # 独立 HTTP API 服务（全 POST JSON + 队列，零 Redis 依赖）
└── cmd/redis-bbolt-migrate/   # 独立双向迁移程序（redis-to-bbolt / bbolt-to-redis）
```

## 设计原则

- **命名空间隔离**：
  - Hash 存放在 `hash:<name>` Bucket 中，field/value 加前导零字节以无损区分空值；删除最后一个 field 时自动移除空 Bucket 及计数元数据（与 Redis Hash 语义一致）。
  - FIFO 队列存放在 `queue:<name>` Bucket 中，使用 `b.NextSequence()` 的 8 字节大端序自增 ID 保证严格 FIFO 顺序。
  - `meta:counts` 原子维护每个 Hash 和 Queue 的 O(1) 数量。
- **保留目标库其他数据 & 目标 Hash 必须不存在**：
  - `redis-to-bbolt`：写入前校验所有源 Redis Key 均为 `hash` 且目标 Bucket 均不存在；中途失败自动回滚本次新建的 Bucket（`kill -9`/断电残留需人工清理）。
  - `bbolt-to-redis`：只读打开 `data.db`，先校验所有源 Bucket 存在且目标 Redis Key 均不存在；**先将所有 Hash 写入各自临时 Key 并全部通过 `HLEN` 核对，最后由单条 Redis Lua 脚本原子确认全部目标仍不存在且 `HLEN` 一致后一次性全部 `RENAME` 发布（全有或全无）**；任一步失败均清理所有临时 Key，不污染 Redis。
- **统一 JSON 响应协议**：
  - **所有响应（包括 `404`、`405`、`401`、`400`、`413`、`500`）全部返回 JSON**，不再出现纯文本响应。
  - 所有 JSON 固定包含：
    - `"code"`：HTTP 状态码（如 `200`、`400`、`401`、`404`、`405`、`413`、`500`）。
    - `"status"`：布尔值（`true` 表示操作成功 / 记录存在；`false` 表示操作失败 / 记录不存在 / 队列为空）。
    - `"msg"`：仅在 `"status": false` 时返回，用于说明出错原因或未命中详情（如 `"field not found"`、`"queue is empty"`、`"item not found"`、`"not found"` 等）；`"status": true` 时不返回 `"msg"`。
  - `hash`（最大 `32763` 字节）、`field`（最大 `32767` 字节）、`queue`（最大 `32762` 字节）超长时提前返回 `400` JSON，不会触发 bbolt `500` 错误。
  - `/v1/field/list`、`/v1/queue/batch_pop`、`/v1/queue/peek`、`/v1/queue/rpeek` 同时受 `limit`（最多 5000 条）与单次 **4 MiB** 原始字节上限双阈值限制（单条超过 4 MiB 时仍至少返回 1 条，防止分页或队列消费卡死）。

当前迁移工具仅迁移 Redis **Hash 类型**（`HSET`），不会迁移 String/List/Set/ZSet、TTL 或 Redis 配置。

## 构建与测试

需要 Go 1.23 或更高版本：

```bash
go mod tidy
go test -v ./...

# 分别编译两个独立程序
go build -o bbolt-api ./cmd/bbolt-api
go build -o redis-bbolt-migrate ./cmd/redis-bbolt-migrate
```

## 1. 启动 HTTP API（`bbolt-api`）

### 鉴权模式（默认）

```bash
API_TOKEN='change-this-token' ./bbolt-api --db ./data.db --listen 127.0.0.1:8080
# 或
./bbolt-api --db ./data.db --listen 127.0.0.1:8080 --token 'change-this-token'
```

请求必须携带 `Authorization: Bearer change-this-token`。`/healthz` 不校验 Token。

### 无验证模式（`--no-auth`）

仅建议监听 `127.0.0.1` 或受控内网时开启（会忽略环境变量 `API_TOKEN`，不能与 `--token` 同时传入）：

```bash
./bbolt-api --db ./data.db --listen 127.0.0.1:8080 --no-auth
```

### 写入合并等待参数（`--batch-delay`）

控制单条写操作（`put` / `delete` / `queue/push` / `queue/pop` / `queue/delete`）在 `db.Batch` 中等待合并提交的最长时间：

- 默认 `1ms`：兼顾低延迟与突发并发写合并。
- 设为 `0`（推荐单客户端串行写 / 单消费者场景）：关闭等待，单条写入直接走 `db.Update` 立即落盘，无批处理等待延迟。

```bash
# 不等待直接写（单客户端写延迟最低）
./bbolt-api --db ./data.db --listen 127.0.0.1:8080 --no-auth --batch-delay 0

# 自定义批合并窗口（如 2ms）
./bbolt-api --db ./data.db --listen 127.0.0.1:8080 --no-auth --batch-delay 2ms
```

### Hash API 列表（全部 `POST` + JSON）

> 说明：字段名传 `"field"` 或 `"key"` 均可（二选一）；`/v1/field/get` 与 `/v1/field/list` 支持可选参数 `"base64": true`（默认 `false` 返回原文，设为 `true` 时将 `"value"` 编码为标准 Base64 返回）。

| Method | Path | 请求 JSON Body | 正常响应（HTTP `200`） |
|---|---|---|---|
| POST | `/healthz` | 无需 Body（也兼容 `GET`） | `{"code":200,"status":true}` |
| POST | `/v1/hash/exists` | `{"hash":"key"}` | 存在：`{"code":200,"status":true}`<br>不存在：`{"code":200,"status":false,"msg":"hash not found"}` |
| POST | `/v1/hash/count` | `{"hash":"key"}` | `{"code":200,"status":true,"count":123}` |
| POST | `/v1/field/exists` | `{"hash":"key","key":"u1"}` | 存在：`{"code":200,"status":true}`<br>不存在：`{"code":200,"status":false,"msg":"field not found"}` |
| POST | `/v1/field/get` | `{"hash":"key","key":"u1","base64":false}` | 存在：`{"code":200,"status":true,"field":"u1","value":"v1"}`<br>不存在：`{"code":200,"status":false,"field":"u1","msg":"field not found"}` |
| POST | `/v1/field/put` | `{"hash":"key","key":"u1","value":"v1"}` | `{"code":200,"status":true}` |
| POST | `/v1/field/batch_put` | `{"hash":"key","items":[{"key":"u1","value":"v1"}]}`（最多 5000 条） | `{"code":200,"status":true,"count":1}` |
| POST | `/v1/field/delete` | `{"hash":"key","key":"u1"}` | 已删：`{"code":200,"status":true}`<br>未命中：`{"code":200,"status":false,"msg":"field not found"}` |
| POST | `/v1/field/list` | `{"hash":"key","prefix":"","limit":100,"cursor":"","base64":false}` | `{"code":200,"status":true,"items":[{"field":"u1","value":"v1"}],"next_cursor":""}` |

### Queue 持久化 FIFO 队列 API 列表（全部 `POST` + JSON）

> 说明：`/v1/queue/pop`、`/v1/queue/batch_pop`、`/v1/queue/peek`、`/v1/queue/rpeek` 同样支持可选参数 `"base64": true`。队列为空时返回 `200` 且 `"status": false`、`"msg": "queue is empty"`。

| Method | Path | 请求 JSON Body | 正常响应（HTTP `200`） |
|---|---|---|---|
| POST | `/v1/queue/push` | `{"queue":"jobs","value":"task1"}` | `{"code":200,"status":true,"id":1}` |
| POST | `/v1/queue/batch_push` | `{"queue":"jobs","items":["t1","t2"]}`（最多 5000 条） | `{"code":200,"status":true,"count":2,"first_id":1,"last_id":2}` |
| POST | `/v1/queue/pop` | `{"queue":"jobs","base64":false}` | 有数据：`{"code":200,"status":true,"id":1,"value":"task1"}`<br>空队列：`{"code":200,"status":false,"msg":"queue is empty"}` |
| POST | `/v1/queue/batch_pop` | `{"queue":"jobs","limit":10,"base64":false}` | 有数据：`{"code":200,"status":true,"count":2,"items":[{"id":1,"value":"t1"}]}`<br>空队列：`{"code":200,"status":false,"count":0,"items":[],"msg":"queue is empty"}` |
| POST | `/v1/queue/peek` | `{"queue":"jobs","limit":10,"base64":false}` | 同上，仅从队头查看（最旧优先），不删除 |
| POST | `/v1/queue/rpeek` | `{"queue":"jobs","limit":10,"base64":false}` | 同上，仅从队尾反向查看（最新 / 最大 ID 优先），不删除 |
| POST | `/v1/queue/delete` | `{"queue":"jobs","id":1}` | 已删：`{"code":200,"status":true,"id":1}`<br>未命中：`{"code":200,"status":false,"id":1,"msg":"item not found"}` |
| POST | `/v1/queue/batch_delete` | `{"queue":"jobs","ids":[1,2,3]}`（最多 5000 个） | 已删：`{"code":200,"status":true,"count":2}`<br>均未命中：`{"code":200,"status":false,"count":0,"msg":"no items found"}` |
| POST | `/v1/queue/len` | `{"queue":"jobs"}` | `{"code":200,"status":true,"count":42}` |
| POST | `/v1/queue/clear` | `{"queue":"jobs"}` | `{"code":200,"status":true}` |

### 错误响应格式（所有非 200 状态码均为 JSON）

```json
{"code":400,"status":false,"msg":"hash must be a non-empty string"}
{"code":401,"status":false,"msg":"unauthorized"}
{"code":404,"status":false,"msg":"not found"}
{"code":405,"status":false,"msg":"method not allowed"}
{"code":413,"status":false,"msg":"request body too large"}
{"code":500,"status":false,"msg":"internal server error"}
```

## 2. 双向迁移工具（`redis-bbolt-migrate`）

### Redis Hash 导出到 bbolt

```bash
./redis-bbolt-migrate redis-to-bbolt \
  --redis 'redis://127.0.0.1:6379/0' \
  --db ./data.db \
  --keys key,user \
  --batch 1000
```

### bbolt 导入到 Redis（多 Hash 原子全有或全无发布）

```bash
./redis-bbolt-migrate bbolt-to-redis \
  --redis 'redis://127.0.0.1:6379/0' \
  --db ./data.db \
  --keys key,user \
  --batch 1000
```

## 3. 运维注意事项

1. 两种迁移命令都不要与持有同一 `data.db` 的 `bbolt-api` 同时运行；bbolt 只读模式也不能绕过写服务持有的文件锁。迁移完成后再启动 HTTP 服务。
2. 如需重新导入同名 Hash，请先在目标库中明确删除对应旧 Hash（避免程序误覆盖线上数据）。
3. 若启用 `--no-auth`，请勿直接暴露在公网监听地址上。
