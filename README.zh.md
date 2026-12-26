# @miorin/dsh-http-bridge

[English](README.md) | 中文

面向 DeepSeek Harness 插件的零依赖同构 HTTP/SSE 桥接库：封装宿主侧 `ctx.connection.fetch` 精确路由注册、生命周期取消、
有界 JSON 读取与背压安全 SSE 推流，以及客户端侧优先使用 `globalThis.__DSH_TRANSPORT__.fetch` 的请求与重连订阅助手。
设计边界与不变量见 [DESIGN.md](DESIGN.md)。

## 安装与构建期规则

在消费插件的 `devDependencies` 中安装本包（构建期内联，不作为运行时依赖发布）：

```sh
pnpm add -D @miorin/dsh-http-bridge
```

> 在采用 `dsh-plugin-ts` 标准 `scripts/build.mts` 的插件中，请在 `src/host/*` 与 `src/client/*` 中导入运行时函数，
> 以便 esbuild 将其内联进 `index.js` 与 `client.js`。
> 若 `src/lib/*` 仍采用 `bundle: false` 单模块编译，请只在 `src/lib/*` 中使用 `import type`
> （除非该插件的构建脚本显式打包 `lib/`）。

## 导出入口

- `@miorin/dsh-http-bridge/host`：`registerFetchRoute`、`registerFetchRoutes`、`composeAbortSignal`、
  `readJsonBody`、`readJsonObjectBody`、`jsonResponse`、`errorJsonResponse`、`noContentResponse`、
  `createSseStreamResponse`、`createLatestSseResponse`。
- `@miorin/dsh-http-bridge/client`：`resolveTransportFetch`、`createLazyTransportFetch`、`buildBridgeUrl`、
  `fetchBridge`、`requestJsonResult`、`requestJson`、`getJson`、`postJson`、`streamSse`、`subscribeSse`、
  `HttpBridgeError`、`isHttpBridgeError`。
- `@miorin/dsh-http-bridge/sse`：`formatSseFrame`、`formatSseJsonFrame`、`formatSseComment`、
  `createSseParser`、`readSseStream`。
- `@miorin/dsh-http-bridge`：上述全部导出及路由校验/头常量（`API_ROUTE_PREFIX`、`isValidApiRoutePath`、
  `assertApiRoutePath`、`NO_STORE_HEADERS`、`JSON_RESPONSE_HEADERS`、`SSE_RESPONSE_HEADERS`、
  `isPlainObject`、`readMediaType`）。

## 最小示例

### 宿主路由（`src/host/route.ts`）

```ts
import type { Context } from '@deepseek-ai/cordis'
import type {} from '@deepseek-ai/dsh-client-connection'
import { jsonResponse, readJsonObjectBody, registerFetchRoute } from '@miorin/dsh-http-bridge/host'

export function registerExampleRoute(scope: Context): void {
  registerFetchRoute(scope, {
    path: '/api/example/echo',
    methods: ['POST'],
    async handle(request, { signal }) {
      const body = await readJsonObjectBody(request)
      if (!body.ok) return body.response
      signal.throwIfAborted()
      return jsonResponse({ ok: true, value: body.value })
    },
  })
}
```

### 客户端请求与 SSE 订阅（`src/client/api.ts`）

```ts
import { postJson, subscribeSse } from '@miorin/dsh-http-bridge/client'

const data = await postJson<{ ok: true }>('/api/example/echo', { text: 'hello' })

const sub = subscribeSse('/api/example/events', {
  onEvent(event) {
    console.log(event.event, event.data)
  },
})
// 插件卸载时调用 sub.close()；连接重置时可调用 sub.reconnectNow()
```

## 校验

```sh
npm run check
npm pack --dry-run
```
