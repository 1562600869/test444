# 任务依赖图执行引擎

基于Go标准库实现的任务依赖图执行引擎，支持任务依赖管理、并发执行、超时控制和失败传播。

## 启动

```bash
go run main.go
```

可选参数：

```bash
go run main.go --max-concurrency 5
```

- `--max-concurrency N`: 限制最大并发任务数，0 表示不限制（默认）

服务默认监听 `:8080` 端口。

## 接口

### 1. 提交任务图

**POST /graphs**

提交一批任务，引擎后台异步执行。

#### 请求体

```json
{
  "tasks": [
    {
      "id": "task1",
      "dependencies": [],
      "callback_url": "http://example.com/callback/task1",
      "timeout_sec": 30
    },
    {
      "id": "task2",
      "dependencies": ["task1"],
      "callback_url": "http://example.com/callback/task2",
      "timeout_sec": 10
    }
  ]
}
```

#### 字段说明

| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| tasks | array | 是 | 任务数组 |
| tasks[].id | string | 是 | 任务唯一标识 |
| tasks[].dependencies | array | 否 | 依赖的任务ID列表，空数组表示无依赖 |
| tasks[].callback_url | string | 是 | 任务执行时POST请求的回调URL |
| tasks[].timeout_sec | int | 否 | 超时时间（秒），默认30秒 |

#### 响应

```json
{
  "id": "a1b2c3d4e5f6..."
}
```

- `id`: 任务图ID，用于查询执行状态

#### 错误响应

- 400: 请求体格式错误、任务缺少ID/URL、依赖不存在、检测到循环依赖（会返回具体的循环任务链，如 `dependency cycle detected: [a b a]`）
- 405: Method Not Allowed

---

### 2. 查询执行状态

**GET /graphs/:id**

查询任务图的执行状态和每个任务的结果。

#### 请求参数

- `id`: 任务图ID（从提交接口返回）

#### 响应

```json
{
  "id": "a1b2c3d4e5f6...",
  "status": "running",
  "results": {
    "task1": {
      "id": "task1",
      "status": "success",
      "duration_ms": 1234,
      "error": ""
    },
    "task2": {
      "id": "task2",
      "status": "running",
      "duration_ms": 0,
      "error": ""
    }
  }
}
```

#### 字段说明

| 字段 | 类型 | 说明 |
|------|------|------|
| id | string | 任务图ID |
| status | string | 整体状态：`running` / `completed` |
| results | object | 各任务执行结果，key为任务ID |
| results[].id | string | 任务ID |
| results[].status | string | 任务状态：`pending` / `running` / `success` / `failed` / `skipped` |
| results[].duration_ms | int64 | 执行耗时（毫秒） |
| results[].error | string | 错误信息，成功时为空 |

#### 任务状态说明

- `pending`: 等待执行
- `running`: 正在执行
- `success`: 执行成功（回调返回2xx状态码）
- `failed`: 执行失败（请求错误、超时或回调返回非2xx）
- `skipped`: 因上游任务失败/跳过而被跳过

#### 错误响应

- 404: 任务图不存在
- 405: Method Not Allowed

---

## 核心特性

1. **依赖管理**：任务仅在所有依赖完成后才执行，自动检测循环依赖
2. **并发执行**：无依赖关系的任务自动并发执行
3. **超时控制**：每个任务可独立设置超时时间，超时标记为失败
4. **失败传播**：任务失败后，其所有下游任务自动标记为 `skipped`
5. **异步执行**：提交后立即返回，后台异步执行任务图
