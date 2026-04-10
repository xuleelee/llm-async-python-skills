# Python 异步编程场景完全指南（中文版）

> 核心思路：听到问题描述 → 快速分类 → 选择正确的模式组合 → 写出生产级代码。

---

## 目录

- [第一章：为什么需要异步？核心概念](#第一章为什么需要异步核心概念)
- [第二章：7个前置问题——听到题目就要想到的](#第二章7个前置问题听到题目就要想到的)
- [第三章：批处理（Batch）场景](#第三章批处理batch场景)
- [第四章：流式处理（Streaming）场景](#第四章流式处理streaming场景)
- [第五章：管道（Pipeline）场景](#第五章管道pipeline场景)
- [第六章：API 服务场景](#第六章api-服务场景)
- [第七章：混合与高级场景](#第七章混合与高级场景)
- [第八章：模式选择速查表](#第八章模式选择速查表)
- [第九章：常见陷阱与反模式](#第九章常见陷阱与反模式)

---

## 第一章：为什么需要异步？核心概念

### 同步 vs 异步的本质区别

想象你是一名服务员：
- **同步**：给1号桌点菜，站在厨房等菜做好，端上去，再去2号桌点菜。10桌客人要等很久。
- **异步**：给1号桌点菜，单子交给厨房，马上去2号桌点菜，厨房叫号了再去端。10桌同时进行。

**关键洞察**：异步适合 **I/O 密集型**任务（网络请求、数据库查询、文件读写）。等待期间 CPU 是空闲的，异步让这段空闲时间去处理其他任务。

```
同步执行（串行）：
任务A ████████ 等待 ████████ 完成
任务B                              ████████ 等待 ████████ 完成
总耗时：T(A) + T(B) + T(C)

异步执行（并发）：
任务A ████等████完
任务B ████等████完    ← 同时进行
任务C ████等████完
总耗时：max(T(A), T(B), T(C))
```

### 核心术语速记

| 术语 | 含义 | 类比 |
|---|---|---|
| `async def` | 定义协程函数 | 写一道菜谱 |
| `await` | 挂起，让出控制权 | 下单后等通知 |
| `asyncio.run()` | 启动事件循环 | 餐厅开门 |
| `asyncio.gather()` | 并发执行多个协程 | 同时给多桌点菜 |
| `asyncio.create_task()` | 创建任务（立即开始运行） | 下单后不用等，去做别的 |
| `Semaphore` | 限制并发数量 | 厨房只有5个炉子 |
| `Queue` | 生产者-消费者队列 | 传菜窗口 |
| `TaskGroup` | 结构化并发，一个失败全部取消 | 团队任务，一人失败全撤 |

---

## 第二章：7个前置问题——听到题目就要想到的

当面试官描述问题时，脑子里同步跑这7个问题：

---

### Q1：工作类型是什么？

**听到关键词 → 立刻分类：**

| 听到这些词 | 类型 | 本质 |
|---|---|---|
| "批量"、"N个请求"、"列表"、"并行处理多个" | **批处理 Batch** | 同一操作重复N次 |
| "实时"、"逐token"、"流式"、"SSE"、"WebSocket"、"边生成边返回" | **流式 Streaming** | 数据随时间到达 |
| "先...再...然后..."、"多阶段"、"上游下游"、"ETL" | **管道 Pipeline** | 多阶段串联 |
| "端点"、"接口"、"REST API"、"FastAPI"、"路由" | **API服务** | HTTP服务端 |
| 以上的组合 | **混合** | 需要组合模式 |

**判断规律：**
- **批处理**：有一个列表，对每个元素做相同操作 → `gather`
- **流式**：数据是无限的或者要边产生边消费 → `async for`
- **管道**：阶段之间有依赖，但各阶段内部可以并发 → `Queue`
- **API服务**：有HTTP入口，请求→处理→响应 → FastAPI

---

### Q2：错误处理行为是什么？

这是最关键的决策之一，直接决定用哪个并发原语。

**三种选择：**

```
选择A：弹性（Resilient）— 一个失败不影响其他
  用途：批量处理，部分结果可接受
  代码：gather(*tasks, return_exceptions=True)
  场景：批量发邮件、批量调LLM、爬虫

选择B：严格（Strict）— 一个失败立即取消其他
  用途：所有结果都必须成功，否则整体失败
  代码：asyncio.TaskGroup
  场景：组合多个微服务的数据、数据库事务

选择C：重试（Retry）— 失败后重试N次
  用途：外部API不稳定，暂时性故障
  代码：retry_with_backoff()
  场景：调用第三方API、网络请求、数据库连接
```

**判断依据：**
- 面试官说"收集所有结果"、"部分失败没关系" → **弹性**
- 面试官说"原子操作"、"要么都成功要么都失败" → **严格**
- 面试官说"不稳定的API"、"网络偶尔超时" → **重试**
- 没有特别说明，外部API场景 → 默认用**重试**+**弹性**组合

---

### Q3：并发限制是什么？

**永远要问（或者主动考虑）：有没有速率限制？**

```
无限制：asyncio.gather(*all_tasks)  ← 小心！可能打爆对方服务器

速率限制（Rate Limit）：
  固定并发数 → asyncio.Semaphore(N)
  例：LLM API限制10个并发 → Semaphore(10)

背压（Backpressure）：
  生产者太快，消费者跟不上 → asyncio.Queue(maxsize=N)
  例：爬虫爬得快，但LLM处理慢 → 队列缓冲
```

**常见速率限制参考：**
| 服务 | 典型限制 | 推荐Semaphore值 |
|---|---|---|
| OpenAI / Anthropic API | 10-60 RPM（取决于套餐） | 5-10 |
| 普通REST API | 100-1000 RPM | 10-50 |
| 数据库连接池 | 10-100个连接 | 与连接池大小一致 |
| 爬取外部网站 | 礼貌爬虫：1-5并发 | 3-5 |

---

### Q4：超时要求是什么？

**生产代码中，永远给外部调用加超时。**

```
每个任务的超时（Per-task）：
  asyncio.wait_for(call_api(), timeout=30.0)
  用途：防止单个请求卡死
  场景：几乎所有外部调用

整体超时（Global）：
  asyncio.wait_for(asyncio.gather(*tasks), timeout=60.0)
  用途：整批任务必须在N秒内完成
  场景：面向用户的API，有SLA要求

两者都要：
  先给每个任务设短超时，再给整体设长超时
  场景：用户等待的批量查询
```

**没有超时会怎样？**
- 某个API挂了 → 你的协程永远等待 → 内存泄漏 → 服务崩溃

---

### Q5：结果如何收集？

```
全部收集再处理：
  results = await asyncio.gather(*tasks)
  适合：需要所有结果才能继续（聚合、报告）

谁完成谁处理：
  done, pending = await asyncio.wait(tasks, return_when=FIRST_COMPLETED)
  适合：延迟敏感，先完成的先用

流式输出：
  async for chunk in async_generator():
  适合：LLM token流、分页查询、大文件读取

竞速（Race）：
  取第一个成功的，取消其余的
  适合：多供应商备份，取最快响应
```

---

### Q6：资源生命周期是什么？

```
共享连接池（数据库、HTTP会话）：
  → 用 async with（async context manager）
  → 在应用启动时初始化，关闭时清理
  → 错误示例：每次请求都创建新的 aiohttp.ClientSession

应用级启动/关闭：
  → FastAPI 的 lifespan
  → 在这里初始化：DB连接池、LLM客户端、缓存连接

没有共享资源：
  → 每个任务自己管理自己的资源
```

---

### Q7：有没有阻塞代码？

**这是陷阱问题——把同步阻塞代码放进async函数会冻结整个事件循环。**

```
CPU密集型（ML推理、图像处理、数据解析）：
  → asyncio.get_event_loop().run_in_executor(ProcessPoolExecutor, fn, args)
  → 原因：GIL限制，需要多进程

同步库（requests库、旧版boto3、psycopg2）：
  → asyncio.get_event_loop().run_in_executor(ThreadPoolExecutor, fn, args)
  → 原因：释放GIL，线程可以并发

原生异步（aiohttp、httpx、asyncpg、motor）：
  → 直接 await，无需executor
```

---

## 第三章：批处理（Batch）场景

批处理是最常见的异步场景。核心模式：**对一个列表中的每个元素，并发地执行相同操作。**

---

### 场景 B1：批量调用 LLM API

**面试题描述：**
> "给你100个用户的问题，需要调用LLM API为每个问题生成答案，返回所有结果。"

**真实世界例子：**
- 电商平台批量生成商品描述
- 内容平台批量生成文章摘要
- 数据分析平台批量分类用户反馈

**7维度分析：**

| 维度 | 选择 | 原因 |
|---|---|---|
| Q1 类型 | **批处理** | 对每个问题做相同操作 |
| Q2 错误 | **弹性** | 一个问题失败不应影响其他99个 |
| Q3 并发 | **Semaphore(10)** | LLM API有速率限制，默认10并发安全 |
| Q4 超时 | **每任务30秒** | LLM响应慢但不应无限等待 |
| Q5 结果 | **全部收集** | 调用者需要完整的答案列表 |
| Q6 资源 | **共享LLM客户端** | 不要每次请求都初始化客户端 |
| Q7 阻塞 | **无** | 使用异步SDK（anthropic、openai） |

**如何开口（口头表达）：**
> "这是一个批量扇出（fan-out）问题。我会用 `asyncio.gather` 并发运行所有100个调用，同时用 `Semaphore(10)` 限制并发数——LLM API 通常有速率限制。每个调用用 `wait_for` 加30秒超时防止挂死。用 `return_exceptions=True` 确保一个失败不会中断整个批次。"

**完整代码：**

```python
import asyncio
import time
from dataclasses import dataclass
from typing import Optional

@dataclass
class LLMResult:
    prompt: str
    response: Optional[str] = None
    error: Optional[str] = None
    latency_ms: float = 0.0

async def call_llm(
    prompt: str,
    semaphore: asyncio.Semaphore,
    timeout: float = 30.0,
) -> LLMResult:
    """单个LLM调用，带速率限制和超时。"""
    start = time.perf_counter()
    async with semaphore:  # 同时最多N个调用
        try:
            # 实际使用时替换为：
            # response = await client.messages.create(
            #     model="claude-opus-4-6",
            #     max_tokens=1024,
            #     messages=[{"role": "user", "content": prompt}]
            # )
            result = await asyncio.wait_for(
                _simulate_llm(prompt),
                timeout=timeout,
            )
            latency = (time.perf_counter() - start) * 1000
            return LLMResult(prompt=prompt, response=result, latency_ms=latency)
        except asyncio.TimeoutError:
            return LLMResult(prompt=prompt, error=f"超时（>{timeout}s）")
        except Exception as e:
            return LLMResult(prompt=prompt, error=str(e))

async def _simulate_llm(prompt: str) -> str:
    await asyncio.sleep(0.5)  # 模拟LLM延迟
    return f"关于 '{prompt}' 的回答"

async def batch_llm(
    prompts: list[str],
    max_concurrent: int = 10,
) -> list[LLMResult]:
    """批量调用LLM，收集所有结果（包括失败）。"""
    semaphore = asyncio.Semaphore(max_concurrent)
    tasks = [call_llm(p, semaphore) for p in prompts]

    start = time.perf_counter()
    # return_exceptions=True：失败的任务返回异常对象而不是抛出
    results: list[LLMResult] = await asyncio.gather(*tasks)
    elapsed = time.perf_counter() - start

    successes = [r for r in results if r.error is None]
    failures = [r for r in results if r.error is not None]

    print(f"完成 {len(prompts)} 个请求，耗时 {elapsed:.2f}s")
    print(f"成功: {len(successes)}，失败: {len(failures)}")

    return results

# 使用
async def main():
    prompts = [f"解释概念#{i}" for i in range(100)]
    results = await batch_llm(prompts, max_concurrent=10)

asyncio.run(main())
```

**关键设计决策说明：**
- 为什么用 `Semaphore` 而不是直接 `gather`？直接 gather 100个请求会同时发出100个，超过API限制会被429拒绝。
- 为什么 `return_exceptions=True`？默认行为是第一个异常就抛出并取消其他任务。对批处理来说，部分失败是正常的，应该继续。
- 为什么在 `LLMResult` 里记录错误而不是抛出？便于调用方区分成功和失败，统计失败率，记录日志。

---

### 场景 B2：聚合多个微服务数据

**面试题描述：**
> "用户详情页需要同时展示：用户基本信息（用户服务）、订单列表（订单服务）、推荐商品（推荐服务）。如何并发获取？"

**真实世界例子：**
- 电商商品详情页（商品信息 + 库存 + 评论 + 推荐）
- 社交媒体个人主页（用户信息 + 帖子 + 关注者数量 + 通知）
- 金融仪表盘（账户余额 + 持仓 + 近期交易 + 市场行情）

**7维度分析：**

| 维度 | 选择 | 原因 |
|---|---|---|
| Q1 类型 | **批处理（扇出聚合）** | 多个独立调用，合并结果 |
| Q2 错误 | **严格（TaskGroup）** | 任何一个服务失败，整个页面无法渲染 |
| Q3 并发 | **无限制** | 只有3个调用，无需Semaphore |
| Q4 超时 | **每服务5秒** | 用户等待，有SLA要求 |
| Q5 结果 | **全部收集** | 需要全部数据才能渲染页面 |
| Q6 资源 | **共享 aiohttp Session** | 复用TCP连接，减少握手开销 |
| Q7 阻塞 | **无** | 使用aiohttp |

**关键判断**：为什么这里用 `TaskGroup` 而不是 `gather(return_exceptions=True)`？
- 如果用户信息拿不到，页面无法渲染，返回空数据更糟糕
- 订单数据缺失显示"暂无订单"可能会误导用户
- 所以：全部成功才返回，否则让上层处理错误，告知用户"服务暂时不可用"

**完整代码：**

```python
import asyncio
import aiohttp
from typing import Optional

class ServiceError(Exception):
    def __init__(self, service: str, detail: str):
        self.service = service
        super().__init__(f"{service} 服务失败: {detail}")

async def fetch_user(session: aiohttp.ClientSession, user_id: int) -> dict:
    async with session.get(
        f"http://user-service/users/{user_id}",
        timeout=aiohttp.ClientTimeout(total=5.0),
    ) as resp:
        if resp.status != 200:
            raise ServiceError("用户服务", f"HTTP {resp.status}")
        return await resp.json()

async def fetch_orders(session: aiohttp.ClientSession, user_id: int) -> list:
    async with session.get(
        f"http://order-service/orders?user_id={user_id}",
        timeout=aiohttp.ClientTimeout(total=5.0),
    ) as resp:
        if resp.status != 200:
            raise ServiceError("订单服务", f"HTTP {resp.status}")
        return await resp.json()

async def fetch_recommendations(session: aiohttp.ClientSession, user_id: int) -> list:
    async with session.get(
        f"http://rec-service/recommend?user_id={user_id}",
        timeout=aiohttp.ClientTimeout(total=5.0),
    ) as resp:
        if resp.status != 200:
            raise ServiceError("推荐服务", f"HTTP {resp.status}")
        return await resp.json()

async def get_user_dashboard(user_id: int, session: aiohttp.ClientSession) -> dict:
    """
    并发获取三个服务的数据。
    任何一个失败 → TaskGroup 自动取消其他 → 抛出异常。
    """
    try:
        async with asyncio.TaskGroup() as tg:
            user_task = tg.create_task(fetch_user(session, user_id))
            orders_task = tg.create_task(fetch_orders(session, user_id))
            recs_task = tg.create_task(fetch_recommendations(session, user_id))
        # 到这里说明全部成功
        return {
            "user": user_task.result(),
            "orders": orders_task.result(),
            "recommendations": recs_task.result(),
        }
    except* ServiceError as eg:  # Python 3.11+ ExceptionGroup
        failed = [str(e) for e in eg.exceptions]
        raise RuntimeError(f"部分服务不可用: {failed}")
```

**与 `gather` 版本的对比：**
```python
# 方案A：TaskGroup（推荐）— 一个失败立即取消所有
async with asyncio.TaskGroup() as tg:
    t1 = tg.create_task(fetch_user(...))
    t2 = tg.create_task(fetch_orders(...))

# 方案B：gather（严格模式）— 行为类似，但错误处理不同
try:
    user, orders = await asyncio.gather(
        fetch_user(...),
        fetch_orders(...),
    )  # 第一个异常会取消其余任务并抛出
except Exception as e:
    ...

# 方案C：gather + return_exceptions（弹性）— 部分失败时继续
user, orders = await asyncio.gather(
    fetch_user(...),
    fetch_orders(...),
    return_exceptions=True,  # 失败返回异常对象
)
if isinstance(user, Exception):
    user = {"name": "未知用户"}  # 降级处理
```

---

### 场景 B3：批量健康检查 / URL探活

**面试题描述：**
> "给你10,000个URL，检查哪些能正常访问（返回200），要求在5分钟内完成。"

**真实世界例子：**
- 监控平台检查所有服务端点
- 爬虫去重：先检查URL是否可访问再爬
- 运维工具：批量检查CDN节点健康状态

**7维度分析：**

| 维度 | 选择 | 原因 |
|---|---|---|
| Q1 类型 | **批处理** | 对每个URL做相同检查 |
| Q2 错误 | **弹性** | 不可访问的URL是预期结果 |
| Q3 并发 | **Semaphore(50) + TCPConnector(limit=50)** | 10k URL需要严格限流 |
| Q4 超时 | **每URL 10秒** | 死链接会无限等待 |
| Q5 结果 | **全部收集** 或 **边处理边写** | 取决于后续是否需要内存中全量 |
| Q6 资源 | **单个共享 Session + TCPConnector** | 核心：不能每个URL创建新Session |
| Q7 阻塞 | **无** | aiohttp |

**规模注意**：10,000个任务全部塞进 `gather` 是可以的（asyncio没有任务数量限制），但要控制好并发数。否则瞬间打开5000个socket连接会导致：系统fd耗尽、对方服务器封IP、本地内存暴涨。

**完整代码：**

```python
import asyncio
import aiohttp
from dataclasses import dataclass
from typing import Optional

@dataclass
class CheckResult:
    url: str
    status: Optional[int] = None
    alive: bool = False
    error: Optional[str] = None
    latency_ms: float = 0.0

async def check_url(
    session: aiohttp.ClientSession,
    url: str,
    semaphore: asyncio.Semaphore,
) -> CheckResult:
    import time
    start = time.perf_counter()
    async with semaphore:
        try:
            async with session.head(  # HEAD请求更轻量
                url,
                timeout=aiohttp.ClientTimeout(total=10.0),
                allow_redirects=True,
            ) as resp:
                latency = (time.perf_counter() - start) * 1000
                return CheckResult(
                    url=url,
                    status=resp.status,
                    alive=(200 <= resp.status < 400),
                    latency_ms=latency,
                )
        except asyncio.TimeoutError:
            return CheckResult(url=url, error="超时")
        except aiohttp.ClientError as e:
            return CheckResult(url=url, error=str(e))

async def bulk_health_check(
    urls: list[str],
    max_concurrent: int = 50,
) -> list[CheckResult]:
    # TCPConnector 限制总连接数，Semaphore 限制并发任务数
    connector = aiohttp.TCPConnector(
        limit=max_concurrent,
        limit_per_host=5,  # 对同一主机最多5个并发，礼貌爬虫
    )
    semaphore = asyncio.Semaphore(max_concurrent)

    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [check_url(session, url, semaphore) for url in urls]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    # 处理意外异常（理论上check_url内部已捕获所有异常）
    final = []
    for url, r in zip(urls, results):
        if isinstance(r, Exception):
            final.append(CheckResult(url=url, error=str(r)))
        else:
            final.append(r)

    alive = sum(1 for r in final if r.alive)
    print(f"总计: {len(urls)}, 存活: {alive}, 失败: {len(urls)-alive}")
    return final
```

---

### 场景 B4：竞速多个LLM供应商（Race）

**面试题描述：**
> "我们同时接入了Anthropic、OpenAI、Gemini三个LLM。对于延迟敏感的请求，三个同时调用，取最快响应的那个。"

**真实世界例子：**
- LLM网关/路由服务
- 金融数据：同时查多个行情源，取最快的
- CDN：选最快的节点

**这道题的核心决策树：**

```
全都成功时取第一个？
├── YES → asyncio.wait(FIRST_COMPLETED) + 取消其余
└── NO（需要聚合所有结果）→ gather()

失败时怎么办？
├── 一个失败就取下一个 → 需要过滤done中的异常
└── 只要有一个成功就行 → 过滤异常后取第一个成功的
```

**完整代码：**

```python
import asyncio
from typing import Optional

async def call_provider(name: str, prompt: str, delay: float) -> dict:
    """模拟不同供应商的响应速度。"""
    await asyncio.sleep(delay)
    return {"provider": name, "response": f"{name}的回答: {prompt[:20]}..."}

async def race_llm_providers(prompt: str) -> Optional[dict]:
    """
    竞速模式：同时调用所有供应商，取最快成功的响应。
    """
    # 创建所有任务（立即开始执行）
    provider_tasks = {
        asyncio.create_task(
            call_provider("Anthropic", prompt, 0.8)
        ): "Anthropic",
        asyncio.create_task(
            call_provider("OpenAI", prompt, 0.5)
        ): "OpenAI",
        asyncio.create_task(
            call_provider("Gemini", prompt, 1.2)
        ): "Gemini",
    }

    winner_result = None
    pending = set(provider_tasks.keys())

    try:
        while pending:
            # 等待第一个完成的任务
            done, pending = await asyncio.wait(
                pending,
                return_when=asyncio.FIRST_COMPLETED,
                timeout=10.0,  # 全局超时
            )
            if not done:
                # 超时，所有供应商都没响应
                break

            for task in done:
                provider_name = provider_tasks[task]
                try:
                    winner_result = task.result()
                    print(f"获胜者: {provider_name}")
                    return winner_result
                except Exception as e:
                    print(f"{provider_name} 失败: {e}，继续等其他...")
    finally:
        # 无论如何，取消所有剩余任务（节省API费用）
        for task in pending:
            task.cancel()
        # 等待取消完成（让cleanup代码运行）
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

    return None  # 所有供应商都失败了

# 使用
async def main():
    result = await race_llm_providers("解释量子纠缠")
    if result:
        print(f"最终结果: {result}")
    else:
        print("所有供应商都失败了")

asyncio.run(main())
```

---

### 场景 B5：批量数据验证（带重试）

**面试题描述：**
> "需要调用第三方地址验证API，对50万条地址进行验证。该API不稳定，偶尔返回5xx错误，限制每秒100个请求。"

**这道题考察的重点：**
1. 如何在速率限制内最大化吞吐量
2. 如何正确实现指数退避重试
3. 如何在大规模场景下管理内存

**7维度分析：**

| 维度 | 选择 | 原因 |
|---|---|---|
| Q1 类型 | **批处理** | |
| Q2 错误 | **重试（3次）+ 弹性（记录失败）** | API不稳定，重试是必须的 |
| Q3 并发 | **Semaphore(50)** | 100 RPS，每个请求~0.5s，需要~50并发 |
| Q4 超时 | **每次调用15秒** | |
| Q5 结果 | **边处理边写入文件** | 50万条不能全放内存 |
| Q6 资源 | **共享Session** | |
| Q7 阻塞 | **无** | |

**计算并发数的方法：**
```
目标QPS = 100 req/s
平均延迟 = 500ms = 0.5s
需要并发数 = QPS × 延迟 = 100 × 0.5 = 50

这就是 Little's Law（利特尔定律）
```

**完整代码：**

```python
import asyncio
import aiohttp
import json
import random
from typing import AsyncIterator

async def retry_with_backoff(fn, *args, max_retries=3, base_delay=1.0):
    """通用重试装饰器（指数退避 + 抖动）。"""
    for attempt in range(max_retries):
        try:
            return await fn(*args)
        except (aiohttp.ServerError, asyncio.TimeoutError) as e:
            if attempt == max_retries - 1:
                raise
            # 指数退避 + 随机抖动（避免雷鸣群体效应）
            delay = base_delay * (2 ** attempt) * (0.5 + random.random())
            print(f"第{attempt+1}次失败: {e}，{delay:.1f}s后重试...")
            await asyncio.sleep(delay)

async def validate_address(
    session: aiohttp.ClientSession,
    address: str,
    semaphore: asyncio.Semaphore,
) -> dict:
    async with semaphore:
        result = await retry_with_backoff(
            _do_validate, session, address
        )
        return result

async def _do_validate(session, address):
    async with session.post(
        "https://api.address-validator.com/validate",
        json={"address": address},
        timeout=aiohttp.ClientTimeout(total=15.0),
    ) as resp:
        resp.raise_for_status()
        return await resp.json()

async def read_addresses_from_file(path: str) -> AsyncIterator[str]:
    """流式读取大文件，避免一次性加载到内存。"""
    # 实际实现时用 aiofiles
    with open(path) as f:
        for line in f:
            yield line.strip()

async def bulk_validate(
    input_file: str,
    output_file: str,
    max_concurrent: int = 50,
    batch_size: int = 1000,  # 每批处理1000条，控制内存
):
    semaphore = asyncio.Semaphore(max_concurrent)

    with open(output_file, "w") as out:
        batch = []
        async for address in read_addresses_from_file(input_file):
            batch.append(address)
            if len(batch) >= batch_size:
                await _process_batch(batch, semaphore, out)
                batch.clear()
        if batch:  # 处理最后一批
            await _process_batch(batch, semaphore, out)

async def _process_batch(addresses, semaphore, out_file):
    connector = aiohttp.TCPConnector(limit=50)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [validate_address(session, addr, semaphore) for addr in addresses]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for addr, result in zip(addresses, results):
            record = {"address": addr}
            if isinstance(result, Exception):
                record["error"] = str(result)
                record["valid"] = None
            else:
                record.update(result)
            out_file.write(json.dumps(record, ensure_ascii=False) + "\n")
```

---

## 第四章：流式处理（Streaming）场景

流式处理的核心特征：**数据不是一次性全部可用的，而是随时间逐步产生。**

---

### 场景 S1：LLM Token 流式输出

**面试题描述：**
> "构建一个FastAPI端点，接收用户问题，调用Claude API，并将生成的token实时流式返回给前端。"

**真实世界例子：**
- ChatGPT/Claude的打字机效果
- AI代码补全工具
- 实时翻译服务

**为什么需要流式？**

| 场景 | 非流式 | 流式 |
|---|---|---|
| 用户体验 | 等待30秒出现全文 | 立即看到第一个字，持续生成 |
| 感知延迟 | 30秒 | <1秒（到第一个token） |
| 连接超时 | 可能超过网关超时 | 分块发送，无超时问题 |
| 内存占用 | 需要存储完整响应 | 处理完立即丢弃 |

**完整代码：**

```python
import asyncio
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from contextlib import asynccontextmanager
from typing import AsyncIterator

# --- 应用状态 ---
class AppState:
    llm_semaphore: asyncio.Semaphore = None

app_state = AppState()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # 启动时初始化
    app_state.llm_semaphore = asyncio.Semaphore(20)  # 最多20个并发流
    print("LLM客户端已初始化")
    yield
    # 关闭时清理
    print("服务关闭")

app = FastAPI(lifespan=lifespan)

class ChatRequest(BaseModel):
    prompt: str
    max_tokens: int = 1024

# --- 核心流式生成器 ---
async def generate_tokens(prompt: str, max_tokens: int) -> AsyncIterator[str]:
    """
    异步生成器：每产生一个token就yield出去。
    实际使用时替换为真实的LLM streaming调用。
    """
    async with app_state.llm_semaphore:
        # 实际代码：
        # async with client.messages.stream(
        #     model="claude-opus-4-6",
        #     max_tokens=max_tokens,
        #     messages=[{"role": "user", "content": prompt}]
        # ) as stream:
        #     async for text in stream.text_stream:
        #         yield f"data: {text}\n\n"

        # 模拟token生成
        words = f"这是对 '{prompt}' 的详细回答，内容包含多个要点...".split()
        for word in words:
            await asyncio.sleep(0.05)
            # SSE格式：data: <内容>\n\n
            yield f"data: {word} \n\n"

        yield "data: [DONE]\n\n"

@app.post("/chat/stream")
async def chat_stream(request: ChatRequest):
    """
    流式聊天端点。
    返回 Server-Sent Events (SSE) 格式的响应。
    """
    if not request.prompt.strip():
        raise HTTPException(status_code=400, detail="prompt不能为空")

    return StreamingResponse(
        generate_tokens(request.prompt, request.max_tokens),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",  # 禁用Nginx缓冲
        },
    )

# 前端JavaScript消费示例（注释）:
# const eventSource = new EventSource('/chat/stream');
# eventSource.onmessage = (e) => {
#     if (e.data === '[DONE]') { eventSource.close(); return; }
#     document.getElementById('output').textContent += e.data;
# };
```

---

### 场景 S2：消费外部事件流（SSE / Kafka）

**面试题描述：**
> "我们有一个实时股票价格的SSE流，需要消费这个流，过滤出价格波动超过5%的事件，并触发告警。"

**真实世界例子：**
- 股票/加密货币价格告警
- IoT传感器数据处理
- 日志实时监控（tail -f的异步版本）

**7维度分析：**

| 维度 | 选择 | 原因 |
|---|---|---|
| Q1 类型 | **流式** | 数据持续到达，无限流 |
| Q2 错误 | **弹性 + 重连** | SSE连接会断开，必须自动重连 |
| Q3 并发 | **单流消费** | 一个连接处理即可 |
| Q4 超时 | **连接建立超时(10s) + 空闲超时** | 检测连接挂死 |
| Q5 结果 | **边处理边触发** | 不存储，来一条处理一条 |
| Q6 资源 | **共享Session** | |
| Q7 阻塞 | **无** | |

**完整代码：**

```python
import asyncio
import aiohttp
import json
import random

class StockMonitor:
    def __init__(self, stream_url: str, alert_threshold: float = 0.05):
        self.stream_url = stream_url
        self.alert_threshold = alert_threshold
        self.last_prices: dict[str, float] = {}
        self._running = False

    async def process_event(self, event_data: str):
        """处理单个价格事件。"""
        try:
            data = json.loads(event_data)
            symbol = data["symbol"]
            current_price = data["price"]

            if symbol in self.last_prices:
                prev_price = self.last_prices[symbol]
                change_pct = abs(current_price - prev_price) / prev_price
                if change_pct >= self.alert_threshold:
                    await self.trigger_alert(symbol, prev_price, current_price, change_pct)

            self.last_prices[symbol] = current_price
        except (json.JSONDecodeError, KeyError) as e:
            print(f"解析事件失败: {e}, 原始数据: {event_data}")

    async def trigger_alert(self, symbol, prev, current, pct):
        """发送告警（实际可以发邮件、Slack、PagerDuty等）。"""
        direction = "上涨" if current > prev else "下跌"
        print(f"[告警] {symbol} {direction} {pct:.1%}: {prev:.2f} → {current:.2f}")
        # await send_slack_alert(...)

    async def _connect_and_consume(self, session: aiohttp.ClientSession):
        """建立连接并消费流。可能因网络问题抛出异常。"""
        async with session.get(
            self.stream_url,
            timeout=aiohttp.ClientTimeout(connect=10.0, sock_read=30.0),
        ) as resp:
            resp.raise_for_status()
            print(f"已连接到 {self.stream_url}")

            # 按行读取SSE流
            async for line in resp.content:
                if not self._running:
                    break
                line_str = line.decode("utf-8").strip()
                if line_str.startswith("data:"):
                    event_data = line_str[5:].strip()
                    if event_data and event_data != "[PING]":
                        await self.process_event(event_data)

    async def run(self):
        """主运行循环：带指数退避的自动重连。"""
        self._running = True
        backoff = 1.0

        async with aiohttp.ClientSession() as session:
            while self._running:
                try:
                    await self._connect_and_consume(session)
                    # 正常断开（服务端关闭），立即重连
                    backoff = 1.0
                except aiohttp.ClientError as e:
                    print(f"连接错误: {e}，{backoff:.0f}s后重连...")
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 60.0)  # 最多等60秒
                except asyncio.CancelledError:
                    print("监控停止")
                    break

    async def stop(self):
        self._running = False

# 使用示例
async def main():
    monitor = StockMonitor(
        stream_url="https://api.example.com/stocks/stream",
        alert_threshold=0.05,
    )

    monitor_task = asyncio.create_task(monitor.run())

    # 运行5分钟后停止
    await asyncio.sleep(300)
    await monitor.stop()
    await monitor_task
```

---

### 场景 S3：WebSocket 实时聊天室

**面试题描述：**
> "实现一个WebSocket聊天服务器，支持多客户端连接，任何人发送的消息广播给所有人。"

**7维度分析：**

| 维度 | 选择 | 原因 |
|---|---|---|
| Q1 类型 | **流式（双向）** | 持久连接，双向消息 |
| Q2 错误 | **每连接独立** | 一个客户端断开不影响其他人 |
| Q3 并发 | **每连接一个协程** | 天然并发 |
| Q4 超时 | **心跳检测（30s ping）** | 检测静默断开 |
| Q5 结果 | **实时推送** | |
| Q6 资源 | **全局连接集合** | 需要共享，广播时用 |
| Q7 阻塞 | **无** | |

**完整代码：**

```python
import asyncio
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.websockets import WebSocketState
from typing import Optional
import json

app = FastAPI()

class ConnectionManager:
    """管理所有WebSocket连接，支持广播。"""

    def __init__(self):
        # 使用字典存储：client_id → WebSocket
        self._connections: dict[str, WebSocket] = {}
        self._lock = asyncio.Lock()  # 保护并发访问

    async def connect(self, client_id: str, ws: WebSocket):
        await ws.accept()
        async with self._lock:
            self._connections[client_id] = ws
        print(f"[{client_id}] 加入，当前在线: {len(self._connections)}")
        await self.broadcast(
            {"type": "system", "content": f"{client_id} 加入了聊天室"},
            exclude=client_id,
        )

    async def disconnect(self, client_id: str):
        async with self._lock:
            self._connections.pop(client_id, None)
        print(f"[{client_id}] 离开，当前在线: {len(self._connections)}")
        await self.broadcast(
            {"type": "system", "content": f"{client_id} 离开了聊天室"},
        )

    async def broadcast(self, message: dict, exclude: Optional[str] = None):
        """向所有连接广播消息（并发发送）。"""
        text = json.dumps(message, ensure_ascii=False)

        async with self._lock:
            targets = {
                cid: ws
                for cid, ws in self._connections.items()
                if cid != exclude
            }

        if not targets:
            return

        # 并发发送给所有人
        results = await asyncio.gather(
            *[ws.send_text(text) for ws in targets.values()],
            return_exceptions=True,
        )

        # 清理已断开的连接
        disconnected = []
        for client_id, result in zip(targets.keys(), results):
            if isinstance(result, Exception):
                disconnected.append(client_id)

        for client_id in disconnected:
            await self.disconnect(client_id)

manager = ConnectionManager()

@app.websocket("/ws/{client_id}")
async def websocket_endpoint(ws: WebSocket, client_id: str):
    await manager.connect(client_id, ws)
    try:
        while True:
            # 等待客户端消息（同时支持心跳ping）
            try:
                data = await asyncio.wait_for(
                    ws.receive_text(),
                    timeout=30.0,  # 30秒无消息视为空闲
                )
                message = {
                    "type": "message",
                    "from": client_id,
                    "content": data,
                }
                await manager.broadcast(message)
            except asyncio.TimeoutError:
                # 发送ping，检查连接是否还活着
                try:
                    await ws.send_text(json.dumps({"type": "ping"}))
                except Exception:
                    break  # ping失败，连接已死

    except WebSocketDisconnect:
        pass
    finally:
        await manager.disconnect(client_id)
```

---

## 第五章：管道（Pipeline）场景

管道的核心特征：**多个处理阶段串联，前一个阶段的输出是下一个阶段的输入，但各阶段内部可以并发。**

---

### 场景 P1：爬取 → 解析 → LLM摘要（三阶段管道）

**面试题描述：**
> "从200个新闻URL中，抓取HTML内容，提取正文文本，然后用LLM生成摘要。要求尽量快，但不要被封IP，也不要超过LLM的速率限制。"

**为什么是管道而不是批处理？**

| 场景 | 特征 | 用什么 |
|---|---|---|
| 批处理 | 同一操作，不同输入 | gather |
| 管道 | 不同操作，有先后依赖，各阶段速度不同 | Queue |

**三个阶段的速度不同：**
```
阶段1：HTTP爬取（网络I/O） → 可以50并发，速度快
阶段2：HTML解析（CPU）    → 可以多进程，速度中等
阶段3：LLM摘要（API限制） → 最多10并发，速度慢（瓶颈）
```

如果直接用 gather，阶段3会积压大量任务。用 Queue 可以让各阶段自然流动，瓶颈阶段自动产生背压。

**完整代码：**

```python
import asyncio
import aiohttp
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from typing import Optional

@dataclass
class Article:
    url: str
    html: Optional[str] = None
    text: Optional[str] = None
    summary: Optional[str] = None
    error: Optional[str] = None

# === 阶段1：爬取 ===
async def fetcher(
    urls: list[str],
    fetch_queue: asyncio.Queue,
    semaphore: asyncio.Semaphore,
    session: aiohttp.ClientSession,
):
    """爬取HTML，放入解析队列。"""
    async def fetch_one(url: str):
        async with semaphore:
            try:
                async with session.get(
                    url,
                    timeout=aiohttp.ClientTimeout(total=15.0),
                ) as resp:
                    html = await resp.text()
                    await fetch_queue.put(Article(url=url, html=html))
            except Exception as e:
                await fetch_queue.put(Article(url=url, error=f"爬取失败: {e}"))

    await asyncio.gather(*[fetch_one(url) for url in urls])

    # 发送结束信号（每个解析worker一个）
    for _ in range(3):  # 3个解析worker
        await fetch_queue.put(None)

# === 阶段2：解析（CPU密集型，放进线程池）===
def parse_html(html: str) -> str:
    """同步HTML解析，在线程池中运行。"""
    # 实际使用 BeautifulSoup
    # from bs4 import BeautifulSoup
    # soup = BeautifulSoup(html, 'html.parser')
    # return soup.get_text(separator='\n', strip=True)
    return f"提取的正文（{len(html)}字符）"

async def parser(
    fetch_queue: asyncio.Queue,
    llm_queue: asyncio.Queue,
    executor: ProcessPoolExecutor,
):
    """从爬取队列读取，解析HTML，放入LLM队列。"""
    loop = asyncio.get_running_loop()
    while True:
        article = await fetch_queue.get()
        fetch_queue.task_done()

        if article is None:  # 终止信号
            break

        if article.error:
            await llm_queue.put(article)  # 直接传递错误
            continue

        try:
            # CPU密集型解析放进线程池
            text = await loop.run_in_executor(executor, parse_html, article.html)
            article.text = text
            await llm_queue.put(article)
        except Exception as e:
            article.error = f"解析失败: {e}"
            await llm_queue.put(article)

    await llm_queue.put(None)  # 通知LLM worker结束

# === 阶段3：LLM摘要 ===
async def llm_summarizer(
    llm_queue: asyncio.Queue,
    results: list[Article],
    semaphore: asyncio.Semaphore,
):
    """从解析队列读取，调用LLM生成摘要。"""
    while True:
        article = await llm_queue.get()
        llm_queue.task_done()

        if article is None:
            break

        if article.error or not article.text:
            results.append(article)
            continue

        async with semaphore:  # LLM速率限制
            try:
                # 实际：response = await client.messages.create(...)
                await asyncio.sleep(0.3)
                article.summary = f"摘要: {article.text[:100]}..."
                results.append(article)
            except Exception as e:
                article.error = f"LLM失败: {e}"
                results.append(article)

# === 主管道协调器 ===
async def scrape_and_summarize(urls: list[str]) -> list[Article]:
    fetch_queue: asyncio.Queue = asyncio.Queue(maxsize=50)   # 背压：爬取不能太快
    llm_queue: asyncio.Queue = asyncio.Queue(maxsize=20)     # 背压：解析不能超过LLM处理速度
    results: list[Article] = []

    fetch_semaphore = asyncio.Semaphore(30)   # 爬取：30并发
    llm_semaphore = asyncio.Semaphore(10)     # LLM：10并发

    connector = aiohttp.TCPConnector(limit=30)

    with ProcessPoolExecutor(max_workers=4) as executor:
        async with aiohttp.ClientSession(connector=connector) as session:
            await asyncio.gather(
                # 阶段1：1个fetcher（内部并发30）
                fetcher(urls, fetch_queue, fetch_semaphore, session),
                # 阶段2：3个parser worker
                *[parser(fetch_queue, llm_queue, executor) for _ in range(3)],
                # 阶段3：5个LLM worker（共享semaphore限制总并发为10）
                *[llm_summarizer(llm_queue, results, llm_semaphore) for _ in range(5)],
            )

    return results
```

---

### 场景 P2：消费队列 → API enrichment → 写数据库

**面试题描述：**
> "从RabbitMQ消费用户事件，对每个事件调用地理位置API补充用户位置信息，然后写入PostgreSQL。"

**关键设计问题：**
- 如何处理消费者和生产者速度不匹配？→ asyncio.Queue 背压
- 地理位置API不稳定怎么办？→ 重试
- 数据库连接如何管理？→ 连接池 + async context manager
- 消费者崩溃，消息如何不丢失？→ 消息确认（ack）

**完整代码：**

```python
import asyncio
import asyncpg
from dataclasses import dataclass
from typing import Optional

@dataclass
class UserEvent:
    event_id: str
    user_id: int
    ip_address: str
    location: Optional[dict] = None
    processed: bool = False

class EventProcessor:
    def __init__(self, db_pool: asyncpg.Pool):
        self.db_pool = db_pool
        self.geo_semaphore = asyncio.Semaphore(20)  # 地理位置API限流
        self.db_semaphore = asyncio.Semaphore(50)   # 数据库连接控制

    async def enrich_with_location(self, event: UserEvent) -> UserEvent:
        """调用地理位置API，带重试。"""
        async with self.geo_semaphore:
            for attempt in range(3):
                try:
                    # 实际：async with session.get(f"https://ipapi.co/{event.ip_address}/json/") as resp:
                    await asyncio.sleep(0.1)  # 模拟API调用
                    event.location = {"city": "上海", "country": "CN"}
                    return event
                except Exception as e:
                    if attempt == 2:
                        print(f"地理位置API失败(event={event.event_id}): {e}")
                    await asyncio.sleep(2 ** attempt)
        return event

    async def save_to_db(self, event: UserEvent):
        """写入PostgreSQL。"""
        async with self.db_semaphore:
            async with self.db_pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO user_events (event_id, user_id, ip_address, location, processed_at)
                    VALUES ($1, $2, $3, $4, NOW())
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    event.event_id,
                    event.user_id,
                    event.ip_address,
                    str(event.location),
                )

    async def process_event(self, event: UserEvent):
        """处理单个事件的完整流程。"""
        event = await self.enrich_with_location(event)
        await self.save_to_db(event)
        event.processed = True

async def consumer_worker(
    event_queue: asyncio.Queue,
    processor: EventProcessor,
    worker_id: int,
):
    """消费者worker：从队列取事件，处理，直到收到终止信号。"""
    print(f"Worker-{worker_id} 启动")
    while True:
        event = await event_queue.get()
        if event is None:  # 终止信号
            event_queue.task_done()
            break

        try:
            await processor.process_event(event)
        except Exception as e:
            print(f"Worker-{worker_id} 处理事件 {event.event_id} 失败: {e}")
            # 生产环境：发送到死信队列
        finally:
            event_queue.task_done()

    print(f"Worker-{worker_id} 退出")

async def main():
    # 初始化数据库连接池
    db_pool = await asyncpg.create_pool(
        "postgresql://user:password@localhost/mydb",
        min_size=5,
        max_size=20,
    )

    try:
        processor = EventProcessor(db_pool)
        event_queue: asyncio.Queue = asyncio.Queue(maxsize=100)  # 背压
        num_workers = 10

        # 启动消费者
        workers = [
            asyncio.create_task(consumer_worker(event_queue, processor, i))
            for i in range(num_workers)
        ]

        # 模拟从消息队列接收事件（实际使用aio_pika等库）
        for i in range(1000):
            event = UserEvent(
                event_id=f"evt-{i:04d}",
                user_id=i % 100,
                ip_address=f"192.168.1.{i % 256}",
            )
            await event_queue.put(event)  # 队列满时自动阻塞（背压）

        # 发送终止信号
        for _ in range(num_workers):
            await event_queue.put(None)

        await asyncio.gather(*workers)
        await event_queue.join()
        print("所有事件处理完成")

    finally:
        await db_pool.close()
```

---

## 第六章：API 服务场景

---

### 场景 A1：FastAPI 批量推理接口（含所有生产特性）

**面试题描述：**
> "设计一个FastAPI服务，接收多个prompt，并发调用LLM，返回所有结果。需要考虑：连接复用、优雅关闭、健康检查、超时控制。"

这道题考察你对 FastAPI 生产部署的理解。

**完整代码（含所有生产特性）：**

```python
import asyncio
import time
import logging
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# === 全局状态管理 ===
class AppState:
    llm_semaphore: asyncio.Semaphore
    http_session: object  # aiohttp.ClientSession
    start_time: float
    request_count: int = 0

state = AppState()

# === 生命周期管理 ===
@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用启动和关闭时执行。"""
    logger.info("服务启动中...")
    state.llm_semaphore = asyncio.Semaphore(20)
    state.start_time = time.time()
    # 实际：state.http_session = aiohttp.ClientSession()
    # 实际：state.db_pool = await asyncpg.create_pool(DATABASE_URL)
    logger.info("服务启动完成")

    yield  # 服务运行中

    logger.info("服务关闭中...")
    # 实际：await state.http_session.close()
    # 实际：await state.db_pool.close()
    logger.info("服务已关闭")

app = FastAPI(title="LLM批量推理服务", lifespan=lifespan)

# === 请求/响应模型 ===
class InferenceRequest(BaseModel):
    prompts: list[str] = Field(..., min_length=1, max_length=100)
    timeout_per_call: float = Field(default=30.0, gt=0, le=120)
    max_concurrent: Optional[int] = Field(default=None, gt=0, le=20)

class InferenceResult(BaseModel):
    index: int
    prompt: str
    response: Optional[str] = None
    error: Optional[str] = None
    latency_ms: float

class BatchResponse(BaseModel):
    total: int
    succeeded: int
    failed: int
    results: list[InferenceResult]
    total_latency_ms: float

# === 核心推理函数 ===
async def call_llm(
    index: int,
    prompt: str,
    semaphore: asyncio.Semaphore,
    timeout: float,
) -> InferenceResult:
    start = time.perf_counter()
    async with semaphore:
        try:
            # 实际替换为真实LLM调用
            response = await asyncio.wait_for(
                _simulate_llm_call(prompt),
                timeout=timeout,
            )
            latency = (time.perf_counter() - start) * 1000
            return InferenceResult(
                index=index,
                prompt=prompt,
                response=response,
                latency_ms=latency,
            )
        except asyncio.TimeoutError:
            return InferenceResult(
                index=index, prompt=prompt,
                error=f"超时（>{timeout}s）",
                latency_ms=timeout * 1000,
            )
        except Exception as e:
            logger.error(f"推理失败 index={index}: {e}", exc_info=True)
            return InferenceResult(
                index=index, prompt=prompt,
                error=str(e),
                latency_ms=(time.perf_counter() - start) * 1000,
            )

async def _simulate_llm_call(prompt: str) -> str:
    await asyncio.sleep(0.3)
    return f"回答: {prompt[:50]}..."

# === API端点 ===
@app.post("/v1/batch-inference", response_model=BatchResponse)
async def batch_inference(request: InferenceRequest, req: Request):
    """批量LLM推理，并发执行，独立超时控制。"""
    state.request_count += 1

    # 使用请求级别的semaphore，或限制用全局的
    semaphore = asyncio.Semaphore(
        request.max_concurrent or 10
    )

    batch_start = time.perf_counter()

    tasks = [
        call_llm(i, prompt, semaphore, request.timeout_per_call)
        for i, prompt in enumerate(request.prompts)
    ]
    results: list[InferenceResult] = await asyncio.gather(*tasks)

    total_latency = (time.perf_counter() - batch_start) * 1000
    succeeded = sum(1 for r in results if r.error is None)

    return BatchResponse(
        total=len(request.prompts),
        succeeded=succeeded,
        failed=len(request.prompts) - succeeded,
        results=sorted(results, key=lambda r: r.index),
        total_latency_ms=total_latency,
    )

@app.get("/health")
async def health():
    """存活检查（liveness）：只要进程活着就返回200。"""
    return {"status": "ok", "uptime_seconds": time.time() - state.start_time}

@app.get("/ready")
async def readiness():
    """就绪检查（readiness）：检查所有依赖是否正常。"""
    checks = {}
    all_ready = True

    # 检查LLM API可达性
    try:
        await asyncio.wait_for(_check_llm_api(), timeout=2.0)
        checks["llm_api"] = "ok"
    except Exception as e:
        checks["llm_api"] = f"失败: {e}"
        all_ready = False

    if not all_ready:
        return JSONResponse(status_code=503, content={"status": "not ready", "checks": checks})

    return {"status": "ready", "checks": checks}

async def _check_llm_api():
    await asyncio.sleep(0.01)  # 模拟健康检查
```

---

### 场景 A2：聚合多下游服务（含降级）

**面试题描述：**
> "构建一个API，需要聚合5个下游服务的数据。但其中推荐系统（Recommendation Service）不是必须的，即使它挂了也要返回结果（只是没有推荐）。"

**关键洞察**：这种场景需要**混合错误策略**：
- 核心服务（用户、订单）：严格，任何失败返回500
- 非核心服务（推荐、广告）：降级，失败返回空值

```python
import asyncio
from typing import Optional
from dataclasses import dataclass

@dataclass
class DashboardData:
    user: dict
    orders: list
    inventory: dict
    recommendations: Optional[list] = None  # 可选
    promotions: Optional[list] = None       # 可选

async def fetch_with_fallback(
    coro,
    fallback,
    service_name: str,
):
    """执行协程，失败时返回fallback值（用于非核心服务）。"""
    try:
        return await asyncio.wait_for(coro, timeout=3.0)
    except Exception as e:
        print(f"[降级] {service_name} 不可用: {e}，使用默认值")
        return fallback

async def get_dashboard(user_id: int) -> DashboardData:
    """
    混合策略：
    - 核心服务：TaskGroup（一个失败 → 全部取消）
    - 可选服务：独立运行，失败降级
    """
    # 先并发请求所有服务（包括可选服务）
    # 可选服务立即开始，让它们在后台运行
    rec_task = asyncio.create_task(
        fetch_with_fallback(fetch_recommendations(user_id), [], "推荐服务")
    )
    promo_task = asyncio.create_task(
        fetch_with_fallback(fetch_promotions(user_id), [], "促销服务")
    )

    # 核心服务：任何一个失败 → 取消其他 → 抛出异常
    try:
        async with asyncio.TaskGroup() as tg:
            user_task = tg.create_task(
                asyncio.wait_for(fetch_user(user_id), timeout=5.0)
            )
            order_task = tg.create_task(
                asyncio.wait_for(fetch_orders(user_id), timeout=5.0)
            )
            inventory_task = tg.create_task(
                asyncio.wait_for(fetch_inventory(user_id), timeout=5.0)
            )
    except Exception as e:
        # 核心服务失败，取消可选服务任务
        rec_task.cancel()
        promo_task.cancel()
        raise HTTPException(status_code=503, detail=f"核心服务不可用: {e}")

    # 等待可选服务完成（它们已经在跑了）
    recommendations, promotions = await asyncio.gather(rec_task, promo_task)

    return DashboardData(
        user=user_task.result(),
        orders=order_task.result(),
        inventory=inventory_task.result(),
        recommendations=recommendations,
        promotions=promotions,
    )
```

---

## 第七章：混合与高级场景

---

### 场景 M1：生产级数据处理管道（包含所有生产模式）

**面试题描述：**
> "构建一个生产级系统：从S3读取文件，对每条记录调用LLM分类，结果写回数据库。需要支持10万条记录，有速率限制，要有重试，要能优雅关闭。"

这是一道综合题，考察所有模式的组合。

**设计思路：**

```
文件读取（流式）
    ↓  [asyncio.Queue, maxsize=500, 背压]
批量分组（每100条一批）
    ↓  [Semaphore(10), 限制LLM并发]
LLM分类（retry_with_backoff, 每批）
    ↓  [Semaphore(20), 限制DB并发]
批量写入数据库
    ↓
完成，统计报告
```

**完整代码（精简版）：**

```python
import asyncio
import signal
import time
from dataclasses import dataclass, field
from typing import Optional

@dataclass
class Record:
    id: str
    content: str
    category: Optional[str] = None
    error: Optional[str] = None

class ProductionPipeline:
    def __init__(self):
        self.llm_sem = asyncio.Semaphore(10)
        self.db_sem = asyncio.Semaphore(20)
        self._shutdown = asyncio.Event()
        self._tasks: set[asyncio.Task] = set()

        # 统计
        self.processed = 0
        self.failed = 0
        self.start_time = time.time()

    def _install_signal_handlers(self):
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._handle_shutdown)

    def _handle_shutdown(self):
        print("\n收到关闭信号，等待当前任务完成...")
        self._shutdown.set()

    async def classify_batch(self, records: list[Record]) -> list[Record]:
        """LLM批量分类，带重试。"""
        async with self.llm_sem:
            for attempt in range(3):
                try:
                    await asyncio.wait_for(
                        self._do_classify(records),
                        timeout=60.0,
                    )
                    return records
                except asyncio.TimeoutError:
                    if attempt == 2:
                        for r in records:
                            r.error = "LLM超时"
                    await asyncio.sleep(2 ** attempt)
        return records

    async def _do_classify(self, records: list[Record]):
        await asyncio.sleep(0.5)  # 模拟LLM调用
        for r in records:
            r.category = "科技"  # 模拟分类结果

    async def write_batch(self, records: list[Record]):
        """批量写入数据库。"""
        async with self.db_sem:
            await asyncio.sleep(0.1)  # 模拟DB写入
            self.processed += len([r for r in records if not r.error])
            self.failed += len([r for r in records if r.error])

    async def process_file(self, file_path: str):
        """主处理循环。"""
        self._install_signal_handlers()

        record_queue: asyncio.Queue = asyncio.Queue(maxsize=500)
        batch_size = 100

        # 读取任务
        reader = asyncio.create_task(
            self._read_file(file_path, record_queue)
        )

        # 处理循环
        batch = []
        while not (self._shutdown.is_set() and record_queue.empty()):
            try:
                record = await asyncio.wait_for(record_queue.get(), timeout=1.0)
                if record is None:
                    break
                batch.append(record)
                record_queue.task_done()

                if len(batch) >= batch_size:
                    batch = await self.classify_batch(batch)
                    await self.write_batch(batch)
                    batch.clear()
                    self._print_progress()

            except asyncio.TimeoutError:
                continue  # 等待更多数据

        # 处理最后一批
        if batch:
            batch = await self.classify_batch(batch)
            await self.write_batch(batch)

        await reader

        elapsed = time.time() - self.start_time
        print(f"\n完成！处理: {self.processed}, 失败: {self.failed}, 耗时: {elapsed:.1f}s")
        print(f"吞吐量: {self.processed / elapsed:.1f} 条/秒")

    async def _read_file(self, path: str, queue: asyncio.Queue):
        """流式读取文件，放入队列。"""
        # 模拟读取
        for i in range(100000):
            if self._shutdown.is_set():
                break
            await queue.put(Record(id=f"rec-{i}", content=f"内容{i}"))
        await queue.put(None)  # 终止信号

    def _print_progress(self):
        elapsed = time.time() - self.start_time
        rate = self.processed / elapsed if elapsed > 0 else 0
        print(f"\r进度: {self.processed:,} 处理, {self.failed:,} 失败 | {rate:.0f}/s", end="")

async def main():
    pipeline = ProductionPipeline()
    await pipeline.process_file("data/records.jsonl")

asyncio.run(main())
```

---

### 场景 M2：高并发ML推理服务（CPU + 异步混合）

**面试题描述：**
> "用FastAPI构建一个ML推理服务。模型推理是CPU密集型的（用PyTorch），但HTTP处理应该是异步的。如何设计？"

**核心矛盾：**
- FastAPI/asyncio：单线程事件循环，擅长I/O
- PyTorch推理：CPU密集，会阻塞事件循环

**解决方案对比：**

| 方案 | 优点 | 缺点 | 适用 |
|---|---|---|---|
| `run_in_executor(ThreadPool)` | 简单 | GIL限制，CPU利用率低 | 轻量推理 |
| `run_in_executor(ProcessPool)` | 真正并行 | 进程间通信开销，模型需重复加载 | 中等推理 |
| 独立推理服务（gRPC/ZMQ） | 最优性能 | 架构复杂 | 重量级推理 |
| Batching + background task | 高吞吐 | 延迟稍高 | 批量推理优先 |

**生产推荐：ProcessPoolExecutor + 模型预加载**

```python
import asyncio
from concurrent.futures import ProcessPoolExecutor
from fastapi import FastAPI
from contextlib import asynccontextmanager
import time

# 进程池：模型在子进程中加载，主进程异步接收请求
_process_pool: ProcessPoolExecutor = None

def load_and_infer(inputs: list[str]) -> list[str]:
    """
    在子进程中运行（绕过GIL）。
    注意：这个函数在子进程中运行，需要重新导入模块。
    生产环境：模型应该在子进程启动时就加载好，不要每次推理都加载。
    """
    # from myproject.model import model  # 子进程中加载模型
    # return [model.predict(inp) for inp in inputs]
    time.sleep(0.1 * len(inputs))  # 模拟CPU推理
    return [f"预测结果: {inp[:20]}" for inp in inputs]

@asynccontextmanager
async def lifespan(app: FastAPI):
    global _process_pool
    # 启动时创建进程池（CPU核心数量的进程）
    _process_pool = ProcessPoolExecutor(max_workers=4)
    print("进程池已就绪（4个worker进程）")
    yield
    _process_pool.shutdown(wait=True)
    print("进程池已关闭")

app = FastAPI(lifespan=lifespan)

@app.post("/predict")
async def predict(inputs: list[str]):
    """
    接收HTTP请求（异步I/O）→
    推理放进进程池（CPU并行）→
    返回结果（异步I/O）
    """
    loop = asyncio.get_running_loop()

    start = time.perf_counter()
    # run_in_executor：让进程池中的进程执行CPU密集型推理
    # 主事件循环不会被阻塞，可以同时处理其他HTTP请求
    results = await loop.run_in_executor(
        _process_pool,
        load_and_infer,
        inputs,
    )
    latency = (time.perf_counter() - start) * 1000

    return {
        "predictions": results,
        "count": len(results),
        "latency_ms": latency,
    }
```

---

## 第八章：模式选择速查表

### 按问题描述快速定位

```
问题中有...                    → 用这个
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
"N个"、"列表"、"批量"            → gather() 批处理
"不能停"、"部分失败"             → gather(return_exceptions=True)
"全部要成功"、"原子"             → TaskGroup
"重试"、"不稳定"                → retry_with_backoff
"速率限制"、"throttle"          → Semaphore(N)
"来一个处理一个"、"背压"          → Queue(maxsize=N)
"超时"、"SLA"、"deadline"       → wait_for(coro, timeout=N)
"流式"、"逐步"、"token by token" → async generator + async for
"竞速"、"最快的"、"第一个"        → wait(FIRST_COMPLETED) + cancel
"CPU密集"、"ML推理"             → run_in_executor(ProcessPool)
"旧库"、"同步SDK"               → run_in_executor(ThreadPool)
"启动时初始化"                   → FastAPI lifespan
"响应后再做"、"不用等"            → BackgroundTasks
"WebSocket"、"实时推送"          → 每连接一个协程 + 连接集合广播
"多阶段"、"先...再..."           → Queue连接各阶段
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
```

### gather vs TaskGroup 的选择

```
问题：一个任务失败时，其他任务应该怎样？

继续运行，收集所有结果 → gather(return_exceptions=True)
  示例：批量发邮件，一封失败不影响其他

立即取消所有其他任务 → TaskGroup（Python 3.11+）
  示例：聚合多服务数据，缺一不可

抛出第一个异常，取消其余 → gather()（默认行为）
  示例：同gather，但不需要收集所有结果
```

### 错误处理模式对比

```python
# 模式1：弹性批处理（最常用）
results = await asyncio.gather(*tasks, return_exceptions=True)
successes = [r for r in results if not isinstance(r, Exception)]
failures = [(i, r) for i, r in enumerate(results) if isinstance(r, Exception)]

# 模式2：严格批处理（全部成功）
async with asyncio.TaskGroup() as tg:
    tasks = [tg.create_task(coro) for coro in coros]
# 到这里说明全部成功，否则已经抛出异常

# 模式3：带降级的混合
result = await asyncio.gather(
    critical_service(),          # 失败会抛出
    optional_service(),          # 失败需要捕获
    return_exceptions=True,
)
main_result, optional_result = result
if isinstance(optional_result, Exception):
    optional_result = DEFAULT_VALUE  # 降级

# 模式4：重试后弹性
async def resilient_call(item):
    try:
        return await retry_with_backoff(call_api, item)
    except Exception as e:
        return {"error": str(e), "item": item}  # 最终失败，记录错误

results = await asyncio.gather(*[resilient_call(i) for i in items])
```

---

## 第九章：常见陷阱与反模式

### 陷阱1：在async函数中使用同步sleep

```python
# ❌ 错误：time.sleep() 会冻结整个事件循环
async def bad():
    import time
    time.sleep(5)  # 所有其他协程都被阻塞！

# ✅ 正确
async def good():
    await asyncio.sleep(5)  # 让出控制权，其他协程可以运行
```

### 陷阱2：每次请求创建新的 ClientSession

```python
# ❌ 错误：每次都创建新Session（TCP连接无法复用，性能极差）
async def bad_handler(url: str):
    async with aiohttp.ClientSession() as session:  # 每次请求都创建！
        async with session.get(url) as resp:
            return await resp.json()

# ✅ 正确：Session在应用级别创建，跨请求复用
# 在 lifespan 中初始化：
# app.state.session = aiohttp.ClientSession()
async def good_handler(url: str, session: aiohttp.ClientSession):
    async with session.get(url) as resp:
        return await resp.json()
```

### 陷阱3：忘记 await

```python
# ❌ 错误：只是创建了协程对象，没有执行
result = fetch_data(url)  # 返回的是 coroutine 对象！
print(result)  # <coroutine object fetch_data at 0x...>

# ✅ 正确
result = await fetch_data(url)
```

### 陷阱4：asyncio.run() 嵌套

```python
# ❌ 错误：asyncio.run() 内部不能再调用 asyncio.run()
async def bad():
    asyncio.run(some_coro())  # RuntimeError: 事件循环已在运行

# ✅ 正确：直接 await
async def good():
    await some_coro()
```

### 陷阱5：吞掉 CancelledError

```python
# ❌ 错误：任务永远无法被取消
async def bad():
    try:
        while True:
            await asyncio.sleep(1)
    except asyncio.CancelledError:
        pass  # 错误！CancelledError 被吞掉，任务没有真正停止

# ✅ 正确：清理后重新抛出
async def good():
    try:
        while True:
            await asyncio.sleep(1)
    except asyncio.CancelledError:
        print("清理资源...")
        await cleanup()
        raise  # 必须重新抛出！
```

### 陷阱6：无限制地 gather 大量任务

```python
# ❌ 错误：10000个任务同时运行，可能耗尽系统资源
urls = [...]  # 10000个URL
results = await asyncio.gather(*[fetch(url) for url in urls])  # 危险！

# ✅ 正确：用 Semaphore 限制并发数
semaphore = asyncio.Semaphore(50)
async def limited_fetch(url):
    async with semaphore:
        return await fetch(url)
results = await asyncio.gather(*[limited_fetch(url) for url in urls])
```

### 陷阱7：在 gather 中混用 asyncio.run()

```python
# ❌ 错误：你可能想让同步函数异步化，但这样是错的
def sync_work(x):
    asyncio.run(some_async_coro(x))  # 如果在已有事件循环中调用会报错

# ✅ 正确：同步代码放进 executor，异步代码直接 await
async def async_work(x):
    loop = asyncio.get_event_loop()
    result = await loop.run_in_executor(None, blocking_sync_function, x)
    return result
```

---

## 附录：完整模式对照表

| 模式 | asyncio原语 | 适用场景 | 关键参数 |
|---|---|---|---|
| 并发执行等待所有 | `gather(*tasks)` | 独立任务，需要全部结果 | - |
| 并发执行收集错误 | `gather(*tasks, return_exceptions=True)` | 批处理，允许部分失败 | - |
| 结构化并发 | `TaskGroup` | 全部必须成功，任一失败取消全部 | Python 3.11+ |
| 后台任务 | `create_task(coro)` | 不立即需要结果，异步执行 | `name=` 便于调试 |
| 限制并发 | `Semaphore(N)` | 速率限制，资源限制 | N=并发上限 |
| 生产者消费者 | `Queue(maxsize=N)` | 多阶段管道，背压控制 | maxsize=0表示无限 |
| 单任务超时 | `wait_for(coro, timeout=N)` | 外部调用，防挂死 | timeout=秒 |
| 竞速取最快 | `wait(tasks, FIRST_COMPLETED)` | 多供应商，取最快响应 | 需要手动取消其余 |
| 指数退避重试 | `retry_with_backoff()` | 不稳定外部服务 | max_retries, base_delay |
| 阻塞代码异步化 | `run_in_executor(pool, fn, args)` | CPU密集或同步库 | ThreadPool/ProcessPool |
| 异步上下文管理 | `async with` | 连接池、会话、文件 | `__aenter__`/`__aexit__` |
| 应用生命周期 | FastAPI `lifespan` | 启动/关闭资源管理 | yield分隔 |
| 响应后执行 | FastAPI `BackgroundTasks` | 异步副作用（邮件、日志）| - |
| 流式输出 | `async def gen(): yield` + `async for` | LLM token、分页、大文件 | - |
| 优雅关闭 | `signal` + 取消所有任务 | 长运行服务 | 等待cleanup完成 |
