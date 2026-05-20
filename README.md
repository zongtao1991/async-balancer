# 异步负载均衡器 — PRD

**技术栈:** Python

---


### 概述
基于 Python asyncio 的轻量级 HTTP 反向代理 / 负载均衡器，支持多后端分发、健康检查、熔断保护和配置热重载。

### 技术栈
- Python 3.11+
- aiohttp（异步 HTTP 服务端 + 客户端）
- PyYAML（配置解析）

### 端口
7948（代理服务监听端口，可在配置文件中修改）

### 核心功能

### 1. 请求代理
- 接收客户端 HTTP 请求，转发到后端服务器
- 保留原始请求方法、路径、查询参数、请求头、请求体
- 返回后端响应给客户端（状态码、头、体）
- 去掉 `Host`、`Transfer-Encoding` 等逐跳头

### 2. 负载均衡策略
- **加权轮询（weighted_round_robin）**：按后端权重分配请求，权重越高收到越多流量
- **最少连接（least_connections）**：优先转发到活跃连接数最少的后端
- 策略可在配置文件中切换

### 3. 健康检查
- 定期向每个后端发送 `GET /health` 探测
- 连续成功 N 次标记为健康，连续失败 M 次标记为不健康
- 不健康的后端不参与请求分发
- 检查间隔、超时、阈值均可配置

### 4. 熔断器
- 每个后端独立的熔断器实例
- 三种状态：CLOSED（正常）→ OPEN（熔断）→ HALF_OPEN（试探）
- CLOSED 状态下连续失败达到阈值，切换到 OPEN
- OPEN 状态下等待超时后切换到 HALF_OPEN，允许有限请求探测
- HALF_OPEN 状态下探测成功则恢复 CLOSED，失败则重回 OPEN

### 5. 连接池
- 全局最大连接数限制
- 每后端最大连接数限制
- 使用 asyncio.Semaphore 控制并发

### 6. 配置热重载
- 监控配置文件修改时间
- 文件变更后自动重新加载配置
- 支持动态添加/移除后端、调整权重

### 7. 管理 API
| 端点 | 方法 | 说明 |
|------|------|------|
| `/api/stats` | GET | 返回负载均衡器完整统计（后端状态、熔断器状态、连接池、计数器） |
| `/health` | GET | 代理服务自身健康检查 |
| `/api/backends` | GET | 返回后端列表及状态 |

### 配置文件格式（config/balancer.yaml）

```yaml
server:
  host: 0.0.0.0
  port: 7948

strategy: weighted_round_robin  # 或 least_connections
max_queue_size: 1000
request_timeout: 30
max_connections: 100
max_connections_per_host: 30

health_check:
  interval: 10        # 检查间隔（秒）
  timeout: 5          # 单次探测超时（秒）
  healthy_threshold: 2    # 连续成功 N 次标记健康
  unhealthy_threshold: 3  # 连续失败 M 次标记不健康

backends:
  - host: 127.0.0.1
    port: 9001
    weight: 5
    name: backend-1
    circuit_breaker_threshold: 5
    circuit_breaker_timeout: 30
  - host: 127.0.0.1
    port: 9002
    weight: 3
    name: backend-2
```

### 文件结构
```
async-balancer/
├── run.py                          # 入口
├── requirements.txt
├── config/
│   ├── __init__.py
│   ├── balancer.yaml               # 默认配置
│   └── loader.py                   # 配置加载器 + 热重载
├── core/
│   ├── __init__.py
│   ├── backend.py                  # 后端服务器定义
│   ├── balancer.py                 # 负载均衡核心（策略选择、请求转发）
│   ├── circuit_breaker.py          # 熔断器状态机
│   ├── connection_pool.py          # 连接池 + 信号量控制
│   ├── health_checker.py           # 健康检查定时器
│   └── proxy.py                    # HTTP 代理服务器
└── tests/
    └── __init__.py
```

### 启动方式
```bash
pip install -r requirements.txt
python run.py                       # 使用默认 config/balancer.yaml
python run.py /path/to/config.yaml  # 指定配置文件
```

### 要求
1. `python run.py` 即可启动，无需额外依赖
2. 可通过 YAML 配置文件调整所有参数
3. 修改配置文件后自动热重载，无需重启
4. `/api/stats` 返回完整的运行时状态

