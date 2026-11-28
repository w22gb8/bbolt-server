# bbolt-server

轻量、低内存占用的嵌入式 KV 存储服务，基于 Go 与 [bbolt](https://github.com/etcd-io/bbolt) 实现，提供类 Redis 的 **Hash** 与持久化 **FIFO 队列** HTTP JSON 接口，并附带 Redis ↔ bbolt 离线双向迁移工具。

## 特性

- **极低内存开销**：纯 Go 实现，常态堆内存（`RssAnon`）约 5–10 MiB，单文件落盘持久化；配合 `systemd` cgroup 可精确限制 `mmap` 页缓存上限。
- **类 Redis Hash 语义**：自动维护 O(1) 字段计数；删除最后一个 Field 时自动清理空 Bucket，与 Redis Hash 行为一致。
- **持久化 FIFO 队列**：基于 bbolt 自增序列严格保序，支持 `push` / `pop` / `peek` / `rpeek` / 按 `id` 删除（可组合实现 `peek` → 处理 → `delete` 的极简 ACK 消费）。
- **可控写入延迟**：通过 `--batch-delay` 自由切换合并提交窗口（默认 `1ms`）或直写模式（`0`，零批等待延迟）。
- **统一 POST JSON 协议**：所有响应（含 `404`/`405` 等错误）均返回 JSON，固定包含 `code` 与布尔值 `status`，仅在 `status: false` 时返回 `msg` 说明原因；读取类接口均支持 `"base64": true` 安全传输二进制值。
- **安全边界保护**：内置名称长度校验、32 MiB 请求体上限，以及分页/批量读取双上限（最多 5000 条或约 4 MiB 原始数据，单条超限时保证至少返回 1 条）。
- **原子化反向迁移**：`bbolt-to-redis` 先写入临时 Key 并校验 `HLEN`，再通过单条 Redis Lua 脚本实现多 Hash 全有或全无原子发布。

---

## 目录结构

```text
.
├── cmd/
│   ├── bbolt-api/            # HTTP JSON API 服务
│   └── redis-bbolt-migrate/  # Redis ↔ bbolt 离线双向迁移工具
└── internal/
    └── store/                # bbolt 存储封装（Hash / Queue / 计数元数据）
```

---

## 快速开始

### 1. 编译与测试

要求 Go 1.21+：

```bash
go test -v ./...
go build -o bbolt-api ./cmd/bbolt-api
go build -o redis-bbolt-migrate ./cmd/redis-bbolt-migrate
```

### 2. 启动 API 服务

```bash
# 默认模式（1ms 批量合并提交，兼顾单连接延迟与并发写吞吐）
./bbolt-api --db ./data.db --listen 127.0.0.1:8080 --no-auth

# 直写模式（不等待直接落盘，适合单客户端/单消费者低延迟写入）
./bbolt-api --db ./data.db --listen 127.0.0.1:8080 --no-auth --batch-delay 0
```

> 完整启动参数可通过 `./bbolt-api --help` 查看。

---

## HTTP API 协议

除 `GET /healthz` 兼容外，所有接口统一使用 `POST` + `application/json`。

### 响应约定

- **成功 / 存在 / 有数据**（不含 `msg`）：
  ```json
  {"code": 200, "status": true, "...": "..."}
  ```
- **未命中 / 空队列 / 失败**（必含 `msg`）：
  ```json
  {"code": 200, "status": false, "msg": "field not found"}
  ```
  ```json
  {"code": 400, "status": false, "msg": "..."}
  ```

### 基础接口

| 路径 | 请求 Body | 说明 |
|---|---|---|
| `POST /healthz` | 无（兼容 `GET`） | 健康检查 |

### Hash 接口

| 路径 | 请求 Body | 说明 |
|---|---|---|
| `POST /v1/hash/exists` | `{"hash":"k"}` | 判断 Hash 是否存在 |
| `POST /v1/hash/count` | `{"hash":"k"}` | 获取 Hash 字段数（O(1)） |
| `POST /v1/field/exists` | `{"hash":"k","key":"f1"}` | 判断 Field 是否存在 |
| `POST /v1/field/get` | `{"hash":"k","key":"f1","base64":false}` | 读取单个 Field，可选 Base64 输出 |
| `POST /v1/field/put` | `{"hash":"k","key":"f1","value":"v1"}` | 写入或更新单个 Field |
| `POST /v1/field/batch_put` | `{"hash":"k","items":[{"key":"f1","value":"v1"}]}` | 单事务批量写入 |
| `POST /v1/field/delete` | `{"hash":"k","key":"f1"}` | 删除 Field（最后一个删除后自动清理空 Hash） |
| `POST /v1/field/list` | `{"hash":"k","prefix":"","limit":100,"cursor":"","base64":false}` | 前缀游标分页查询（受 5000 条 / ~4 MiB 双上限约束） |

### Queue 接口（FIFO：队尾入队，队头出队）

| 路径 | 请求 Body | 说明 |
|---|---|---|
| `POST /v1/queue/push` | `{"queue":"jobs","value":"task1"}` | 队尾入队，返回自增 `id` |
| `POST /v1/queue/batch_push` | `{"queue":"jobs","items":["t1","t2"]}` | 单事务批量队尾入队 |
| `POST /v1/queue/pop` | `{"queue":"jobs","base64":false}` | 队头出队并删除 |
| `POST /v1/queue/batch_pop` | `{"queue":"jobs","limit":10,"base64":false}` | 单事务批量队头出队 |
| `POST /v1/queue/peek` | `{"queue":"jobs","limit":10,"base64":false}` | 从队头查看（最旧优先），不删除 |
| `POST /v1/queue/rpeek` | `{"queue":"jobs","limit":10,"base64":false}` | 从队尾反向查看（最新优先），不删除 |
| `POST /v1/queue/delete` | `{"queue":"jobs","id":1}` | 按指定 `id` 删除（配合 `peek` 实现消费确认） |
| `POST /v1/queue/batch_delete` | `{"queue":"jobs","ids":[1,2]}` | 单事务按 `id` 批量删除 |
| `POST /v1/queue/len` | `{"queue":"jobs"}` | 获取队列长度（O(1)） |
| `POST /v1/queue/clear` | `{"queue":"jobs"}` | 清空整个队列并重置序号 |

> **说明**：`pop` / `delete` 将队列弹空后不会删除底层 Bucket，以确保自增 `id` 持续递增不回退；仅 `clear` 会彻底移除队列 Bucket。

---

## 数据迁移

迁移工具为离线运行（执行前请先停止 `bbolt-api` 释放文件锁）：

```bash
# 查看 Redis ↔ bbolt 迁移子命令与参数说明
./redis-bbolt-migrate --help
```

- **Redis → bbolt**：通过 `HSCAN` 分批导入 Hash 数据并建立计数元数据；目标 Hash 已存在时拒绝覆盖以防误写。
- **bbolt → Redis**：先写入临时 Key 并核对 `HLEN`，最后通过 Redis Lua 脚本原子确认并一次性 `RENAME`，失败时自动清理临时 Key。

---

## 生产部署与内存控制

bbolt 通过 `mmap` 映射数据库文件，操作系统会尽可能将访问过的数据页保留在页缓存（`RssFile`）中。在内存受限的机器上，推荐使用 **systemd (cgroup v2)** 控制页缓存水位：

```ini
# /etc/systemd/system/bbolt.service
[Unit]
Description=bbolt HTTP API service
After=network.target

[Service]
Type=simple
ExecStart=/path/to/bbolt-api --db /path/to/data.db --listen 127.0.0.1:8080 --no-auth --batch-delay 0
Restart=on-failure
RestartSec=2s
MemoryHigh=32M

[Install]
WantedBy=multi-user.target
```

- `MemoryHigh`：软上限，超限时内核优先回收干净的 `mmap` 冷页，**不会触发 OOM 杀进程**。

### 压缩数据库文件

大规模乱序导入或高频增删后，可在停服后使用官方 `bbolt` CLI 进行离线压缩，以降低磁盘体积与 `mmap` 缓存上限：

```bash
systemctl stop bbolt.service
go run go.etcd.io/bbolt/cmd/bbolt@v1.4.3 compact -o data.compact.db data.db
go run go.etcd.io/bbolt/cmd/bbolt@v1.4.3 check data.compact.db
mv data.compact.db data.db
systemctl start bbolt.service
```
