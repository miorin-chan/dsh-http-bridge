# Changelog

## 0.1.0 — 2026-12-26

- Initial release of `@miorin/dsh-http-bridge`.
- Added shared route-path grammar (`isValidApiRoutePath`, `assertApiRoutePath`), standard header presets,
  `isPlainObject`, and `readMediaType`.
- Added chunk-safe WHATWG SSE frame formatting, incremental parser (`pendingCr` split `\r\n` and BOM handling),
  and sequential `readSseStream`.
- Added Host helpers (`registerFetchRoute`, `registerFetchRoutes`, `composeAbortSignal`, `readJsonBody`,
  `readJsonObjectBody`, `jsonResponse`, `errorJsonResponse`, `noContentResponse`, `createSseStreamResponse`,
  `createLatestSseResponse`).
- Added Client helpers (`resolveTransportFetch`, `createLazyTransportFetch`, `buildBridgeUrl`, `fetchBridge`,
  `requestJsonResult`, `requestJson`, `getJson`, `postJson`, `streamSse`, `subscribeSse`,
  `HttpBridgeError`, `isHttpBridgeError`).
