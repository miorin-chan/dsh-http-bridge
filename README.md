# @miorin/dsh-http-bridge

English | [中文](README.zh.md)

Zero-dependency isomorphic HTTP and SSE bridge helpers for DeepSeek Harness plugins.
It wraps Host `ctx.connection.fetch` exact-route registration, plugin-lifetime cancellation, bounded JSON decoding,
and backpressure-safe SSE responses alongside Client helpers that prefer `globalThis.__DSH_TRANSPORT__.fetch`.
See [DESIGN.md](DESIGN.md) for boundaries and invariants.

## Install and build rule

Add the package to `devDependencies` so plugin builds inline it instead of shipping a runtime dependency:

```sh
pnpm add -D @miorin/dsh-http-bridge
```

> In plugins using the standard `dsh-plugin-ts` `scripts/build.mts`, import runtime helpers from
> `src/host/*` and `src/client/*` so esbuild bundles them into `index.js` and `client.js`.
> Keep `src/lib/*` to `import type` unless the plugin's build script explicitly bundles `lib/`.

## Entry points

- `@miorin/dsh-http-bridge/host`: `registerFetchRoute`, `registerFetchRoutes`, `composeAbortSignal`,
  `readJsonBody`, `readJsonObjectBody`, `jsonResponse`, `errorJsonResponse`, `noContentResponse`,
  `createSseStreamResponse`, `createLatestSseResponse`.
- `@miorin/dsh-http-bridge/client`: `resolveTransportFetch`, `createLazyTransportFetch`, `buildBridgeUrl`,
  `fetchBridge`, `requestJsonResult`, `requestJson`, `getJson`, `postJson`, `streamSse`, `subscribeSse`,
  `HttpBridgeError`, `isHttpBridgeError`.
- `@miorin/dsh-http-bridge/sse`: `formatSseFrame`, `formatSseJsonFrame`, `formatSseComment`,
  `createSseParser`, `readSseStream`.
- `@miorin/dsh-http-bridge`: re-exports all of the above plus `API_ROUTE_PREFIX`, `isValidApiRoutePath`,
  `assertApiRoutePath`, `NO_STORE_HEADERS`, `JSON_RESPONSE_HEADERS`, `SSE_RESPONSE_HEADERS`, `isPlainObject`,
  and `readMediaType`.

## Quick start

### Host route (`src/host/route.ts`)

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

### Client JSON call and SSE subscription (`src/client/api.ts`)

```ts
import { postJson, subscribeSse } from '@miorin/dsh-http-bridge/client'

const data = await postJson<{ ok: true }>('/api/example/echo', { text: 'hello' })

const sub = subscribeSse('/api/example/events', {
  onEvent(event) {
    console.log(event.event, event.data)
  },
})
// Call sub.close() on plugin disposal, and sub.reconnectNow() on connection/reset.
```

## Verify

```sh
npm run check
npm pack --dry-run
```
