# dsh-http-bridge 设计

本文记录 `@miorin/dsh-http-bridge` 的定位、边界、关键不变量与可观察的成功标准。

## 动机

DeepSeek Harness 插件在宿主与客户端之间建立私有通信时，
主要依赖 `ctx.connection.fetch.register` 注册的精确 `/api/*` Fetch 路由（仅限 owner Peer 访问）。
此前二十余个插件各自重复编写路由路径与方法校验、插件卸载 `AbortController` 生命周期、
`Cache-Control: no-store` 与 `Content-Type` 400/413/415 校验、JSON 响应封装以及 SSE 帧编解码与慢消费者背压流。

在客户端，多数插件直接裸调 `globalThis.fetch(...)` 或 `new EventSource(...)`，
绕过了宿主或预览壳可能注入的 `globalThis.__DSH_TRANSPORT__.fetch` 载体；
同时各自实现的 SSE 解析器在面对跨分块拆分的 `\r\n` 行尾与多字节 UTF-8 字符时容易出现解析偏差。

`@miorin/dsh-http-bridge` 将这些通用协议与传输逻辑收束为零依赖同构共享包，
供独立插件仓库置于 `devDependencies` 并在构建期内联进 `index.js` 与 `client.js`。

## 定位与边界

| 提供 | 不提供 |
| --- | --- |
| `./host`：精确 `/api/*` 路由校验与注册、插件生命周期 `AbortSignal` 合成、有界 JSON 请求体读取、统一 JSON/204 响应与背压安全 SSE 响应 | DSH 自身的 `ctx.connection.rpc` 逻辑通道、Typert Gateway 或 `/api/remote.mux` WebSocket 多路复用 |
| `./sse`：WHATWG SSE 帧格式化（`event`/`id`/`retry`/`data`/注释）、支持跨分块 `\r\n` 的增量解析器与顺序消费 `readSseStream` | 业务事件 schema、插件私有状态机或跨重启消息持久队列 |
| `./client`：`__DSH_TRANSPORT__.fetch` 优先载体解析、惰性 fetch 包装、统一 `HttpBridgeError`、JSON 请求助手、`streamSse` 与基于 `fetch` 流的重连订阅器 `subscribeSse` | 原生 `EventSource` 封装（统一走 `ReadableStream` 以兼容非同源传输载体与 Node/JSDOM 单测） |
| 根入口 `.` 与 `protocol`：路由语法校验、标准响应头常量、`isPlainObject` 与 `readMediaType` | 认证凭证、Origin 信任栅栏或宿主补丁（均由 DSH `connection` 拥有） |

## 关键不变量

1. **零运行时依赖与纯标准 API 同构**：`package.json` 不声明 `dependencies` 或 `peerDependencies`。
   `tsconfig.build.json` 固定 `"types": []`，确保构建期仅依赖 ES2023 与 WHATWG 标准 API；
   `dist/` 下所有 `.js` 与 `.d.ts` 产物不包含 `@deepseek-ai/*` 或 `node:*` 导入。
2. **与 DSH 路由语法严格一致**：
   `isValidApiRoutePath` / `assertApiRoutePath` 与 `@deepseek-ai/dsh-client-connection` 的精确 Fetch 路由校验规则一致：
   必须以 `/api/` 开头、不含 `?` 或 `#`、每段非空且拒绝 `.` / `..` 与非法字符。
   `registerFetchRoutes` 在注册任意路由前先全量校验，避免部分注册残留。
3. **插件卸载即中止在途工作**：`registerFetchRoute` / `registerFetchRoutes` 内部维护插件生命周期 `AbortController`，
   通过 `AbortSignal.any` 将 `request.signal`、插件卸载信号与可选外部信号合成为 `context.signal`，
   并在幂等 `dispose()` 时先中止信号再逆序注销路由。
4. **客户端传输载体优先级**：`resolveTransportFetch` 按「显式覆盖 → `globalThis.__DSH_TRANSPORT__.fetch`
   （绑定原载体对象）→ `globalThis.fetch`」顺序解析；`createLazyTransportFetch` 在每次发起请求时重新解析，
   既兼容静态壳在启动后注入传输层，也兼容单测动态替换 `globalThis.fetch`。
5. **分块边界安全与慢消费者背压**：`createSseParser` 跨 `push()` 维护 `pendingCr` 与行缓冲，
   正确处理被切开的 `\r\n` 与流首 BOM；
   `readSseStream` 使用流式 `TextDecoder('utf-8', { stream: true })` 并严格按到达顺序串行等待异步 `onEvent`。
   `createLatestSseResponse` 在 `controller.desiredSize <= 0` 时仅标记 `dirty`，在 `pull()` 时补发最新帧，
   避免慢消费者积压过期快照。
6. **统一长连接订阅语义**：`subscribeSse` 基于 `fetchBridge` 与 `readSseStream`，在重连时自动携带 `Last-Event-ID`，
   支持服务端 `retry:` 覆写退避、`reconnectNow()` 立即重连，并在 `401`/`403`/`404`/`415` 时默认停止重试；
   `close()` 后保证不再触发任何回调。

## 成功标准

| 场景 | 可观察结果 |
| --- | --- |
| 产物隔离 | `dist/` 中全部 `.js` 与 `.d.ts` 文件均不含 `@deepseek-ai/` 或 `node:`。 |
| 路由校验与卸载取消 | 非法路径、空方法集、重复方法或重复路径在注册前抛 `TypeError`；方法不匹配返回 `405` 与 `Allow`；卸载宿主作用域立即中止在途处理器 `context.signal`。 |
| JSON 请求体边界 | 缺/错 `Content-Type` 返回 `415`（可配 `allowMissingContentType`），超限 UTF-8 字节返回 `413`，坏 JSON 或非普通对象返回 `400`。 |
| SSE 分块与背压 | `\r\n` 切分与三字节中文字符跨块解码无乱码、无重复或丢失事件；背压下未拉取期间的中间帧被合并为最新帧。 |
| 客户端载体与重连 | 安装 `__DSH_TRANSPORT__.fetch` 时所有请求与 `subscribeSse` 均优先走该载体；断线重连携带 `Last-Event-ID`，`403` 默认停止重试，`close()` 后无晚到回调。 |
