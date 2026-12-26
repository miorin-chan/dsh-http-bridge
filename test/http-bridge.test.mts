import assert from 'node:assert/strict'
import { readdir, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { test } from 'node:test'
import { fileURLToPath } from 'node:url'
import {
  API_ROUTE_PREFIX,
  HttpBridgeError,
  assertApiRoutePath,
  buildBridgeUrl,
  createLatestSseResponse,
  createLazyTransportFetch,
  createSseParser,
  createSseStreamResponse,
  errorJsonResponse,
  fetchBridge,
  formatSseComment,
  formatSseFrame,
  formatSseJsonFrame,
  getJson,
  isHttpBridgeError,
  isPlainObject,
  isValidApiRoutePath,
  jsonResponse,
  noContentResponse,
  postJson,
  readJsonBody,
  readJsonObjectBody,
  readMediaType,
  readSseStream,
  registerFetchRoute,
  registerFetchRoutes,
  requestJson,
  requestJsonResult,
  resolveTransportFetch,
  streamSse,
  subscribeSse,
  type HostEffectScopeLike,
  type HostFetchRouteLike,
  type ParsedSseEvent,
  type SseSubscriptionState,
} from '../dist/index.js'

function bytesStream(chunks: readonly Uint8Array[]): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(chunk)
      controller.close()
    },
  })
}

async function waitFor(predicate: () => boolean, timeoutMs = 2000): Promise<void> {
  const start = Date.now()
  while (!predicate()) {
    if (Date.now() - start > timeoutMs) throw new Error('Timed out waiting for condition')
    await new Promise(resolve => setTimeout(resolve, 10))
  }
}

test('protocol validates exact DSH API route paths, plain objects, and media types', () => {
  assert.equal(API_ROUTE_PREFIX, '/api')
  assert.equal(isValidApiRoutePath('/api/example/echo'), true)
  assert.equal(isValidApiRoutePath('/api/plugin.status'), true)
  assert.equal(isValidApiRoutePath('/api/v1/items_2$a-b'), true)
  assert.equal(assertApiRoutePath('/api/ok'), '/api/ok')

  for (const bad of ['/foo', '/api', '/api/', '/api//a', '/api/../secret', '/api/./a', '/api/a?x=1', '/api/a#h', '/api/a b']) {
    assert.equal(isValidApiRoutePath(bad), false, `expected invalid: ${bad}`)
    assert.throws(() => assertApiRoutePath(bad), TypeError)
  }

  assert.equal(isPlainObject({}), true)
  assert.equal(isPlainObject(Object.create(null)), true)
  assert.equal(isPlainObject(null), false)
  assert.equal(isPlainObject([]), false)
  assert.equal(isPlainObject(new Date()), false)
  assert.equal(isPlainObject('text'), false)

  assert.equal(readMediaType(new Headers({ 'Content-Type': 'Application/JSON; charset=utf-8' })), 'application/json')
  assert.equal(readMediaType(new Headers({ 'Content-Type': '   ' })), undefined)
  assert.equal(readMediaType(new Headers()), undefined)
})

test('SSE formatter validates header fields and handles multi-line payloads', () => {
  assert.equal(
    formatSseFrame({ event: 'update', id: '42', retry: 2500, data: 'line1\r\nline2\nline3\rline4' }),
    'event: update\nid: 42\nretry: 2500\ndata: line1\ndata: line2\ndata: line3\ndata: line4\n\n',
  )
  assert.equal(formatSseJsonFrame({ ok: true }, { event: 'meta' }), 'event: meta\ndata: {"ok":true}\n\n')
  assert.equal(formatSseComment(), ': keepalive\n\n')
  assert.equal(formatSseComment('ping'), ': ping\n\n')

  assert.throws(() => formatSseFrame({ event: '', data: 'x' }), TypeError)
  assert.throws(() => formatSseFrame({ event: 'a\nb', data: 'x' }), TypeError)
  assert.throws(() => formatSseFrame({ id: 'a\0b', data: 'x' }), TypeError)
  assert.throws(() => formatSseFrame({ id: 'a\rb', data: 'x' }), TypeError)
  assert.throws(() => formatSseFrame({ retry: -1, data: 'x' }), TypeError)
  assert.throws(() => formatSseFrame({ retry: 1.5, data: 'x' }), TypeError)
  assert.throws(() => formatSseComment('bad\ncomment'), TypeError)
})

test('SSE parser handles BOM, split CRLF, comments, persistent id, reset, and finish', () => {
  const events: ParsedSseEvent[] = []
  const comments: string[] = []
  const parser = createSseParser(event => events.push(event), { onComment: c => comments.push(c) })

  parser.push('\uFEFF: hello\r')
  parser.push('\nevent: state\r')
  parser.push('\nid: rev-1\r')
  parser.push('\nretry: 1200\r')
  parser.push('\ndata: first\r')
  parser.push('\ndata: second\r')
  parser.push('\n\r')
  parser.push('\ndata: third')
  parser.finish()

  assert.deepEqual(comments, ['hello'])
  assert.equal(parser.lastEventId, 'rev-1')
  assert.deepEqual(events, [
    { event: 'state', data: 'first\nsecond', lastEventId: 'rev-1', retry: 1200 },
    { event: 'message', data: 'third', lastEventId: 'rev-1' },
  ])

  // Ignore ids containing NUL; ignore non-digit retry values; reset clears state.
  parser.push('id: bad\0id\nretry: abc\ndata: kept\n\n')
  assert.equal(events.at(-1)?.lastEventId, 'rev-1')
  assert.equal(events.at(-1)?.retry, undefined)
  parser.reset()
  assert.equal(parser.lastEventId, '')
})

test('readSseStream decodes split UTF-8 CJK bytes in order and respects abort', async () => {
  const encoder = new TextEncoder()
  const raw = encoder.encode('data: 你好世界\n\ndata: second\n\n')
  const splitAt = raw.indexOf(0xbd) // inside multi-byte UTF-8 sequence of '好' or '你'
  assert.ok(splitAt > 0 && splitAt < raw.length - 1)

  const received: string[] = []
  await readSseStream(bytesStream([raw.slice(0, splitAt), raw.slice(splitAt)]), async event => {
    await new Promise(resolve => setTimeout(resolve, event.data === '你好世界' ? 15 : 1))
    received.push(event.data)
  })
  assert.deepEqual(received, ['你好世界', 'second'])

  const controller = new AbortController()
  let cancelled = false
  const infinite = new ReadableStream<Uint8Array>({
    start(ctrl) {
      ctrl.enqueue(encoder.encode('data: first\n\n'))
    },
    cancel() {
      cancelled = true
    },
  })
  const seen: string[] = []
  await assert.rejects(
    readSseStream(infinite, event => {
      seen.push(event.data)
      controller.abort(new Error('stop'))
    }, { signal: controller.signal }),
  )
  assert.deepEqual(seen, ['first'])
  assert.equal(cancelled, true)
})

test('registerFetchRoute and registerFetchRoutes wire lifecycle abort, 405, and atomic validation', async () => {
  const routes: HostFetchRouteLike[] = []
  const disposers: (() => void | Promise<void>)[] = []
  const scope: HostEffectScopeLike = {
    connection: {
      fetch: {
        register(route) {
          routes.push(route)
          return () => {
            const index = routes.indexOf(route)
            if (index >= 0) routes.splice(index, 1)
          }
        },
      },
    },
    effect(setup) {
      const dispose = setup()
      disposers.push(dispose)
      return dispose
    },
  }

  // Atomic check: second route invalid means zero routes get registered.
  assert.throws(() => registerFetchRoutes(scope, [
    { path: '/api/demo/a', methods: ['GET'], handle: () => jsonResponse({ a: 1 }) },
    { path: '/bad-path', methods: ['GET'], handle: () => jsonResponse({ b: 2 }) },
  ]), TypeError)
  assert.equal(routes.length, 0)

  // Duplicate methods / empty methods / duplicate paths rejected.
  assert.throws(() => registerFetchRoute(scope, { path: '/api/demo/m', methods: [], handle: () => noContentResponse() }), TypeError)
  assert.throws(() => registerFetchRoute(scope, { path: '/api/demo/m', methods: ['GET', 'GET'], handle: () => noContentResponse() }), TypeError)
  assert.throws(() => registerFetchRoutes(scope, [
    { path: '/api/demo/dup', methods: ['GET'], handle: () => noContentResponse() },
    { path: '/api/demo/dup', methods: ['POST'], handle: () => noContentResponse() },
  ]), TypeError)
  assert.equal(routes.length, 0)

  let inFlightSignal: AbortSignal | undefined
  let markStarted!: () => void
  const started = new Promise<void>(resolve => { markStarted = resolve })
  const dispose = registerFetchRoute(scope, {
    path: '/api/demo/wait',
    methods: ['POST'],
    handle: async (_req, { signal, url }) => {
      inFlightSignal = signal
      assert.equal(url.pathname, '/api/demo/wait')
      markStarted()
      await new Promise<void>(resolve => {
        signal.addEventListener('abort', () => resolve(), { once: true })
      })
      return jsonResponse({ aborted: signal.aborted })
    },
  })
  assert.equal(routes.length, 1)

  const methodMismatch = await routes[0]!.fetch(new Request('http://localhost/api/demo/wait', { method: 'GET' }))
  assert.equal(methodMismatch.status, 405)
  assert.equal(methodMismatch.headers.get('allow'), 'POST')

  const pending = routes[0]!.fetch(new Request('http://localhost/api/demo/wait', { method: 'POST' }))
  await started
  assert.equal(inFlightSignal?.aborted, false)

  // Calling dispose twice is idempotent and aborts the active handler signal.
  await Promise.all([dispose(), dispose()])
  assert.equal(inFlightSignal?.aborted, true)
  const answer = await pending
  assert.deepEqual(await answer.json(), { aborted: true })
  assert.equal(routes.length, 0)

  // Direct HostConnectionLike form also works.
  const directRoutes: HostFetchRouteLike[] = []
  const directDispose = registerFetchRoute({
    fetch: {
      register(route) {
        directRoutes.push(route)
        return () => { directRoutes.length = 0 }
      },
    },
  }, { path: '/api/demo/direct', methods: ['GET'], handle: () => errorJsonResponse('nope', 'bad', 422, { ok: false }) })
  assert.equal(directRoutes.length, 1)
  const errRes = await directRoutes[0]!.fetch(new Request('http://localhost/api/demo/direct'))
  assert.equal(errRes.status, 422)
  assert.equal(errRes.headers.get('cache-control'), 'no-store')
  assert.deepEqual(await errRes.json(), { ok: false, error: { code: 'nope', message: 'bad' } })
  await directDispose()
  assert.equal(directRoutes.length, 0)
})

test('readJsonBody and readJsonObjectBody enforce media type, UTF-8 byte cap, JSON, and plain object', async () => {
  const wrongType = await readJsonBody(new Request('http://localhost/api/x', {
    method: 'POST', headers: { 'content-type': 'text/plain' }, body: '{}',
  }))
  assert.equal(wrongType.ok, false)
  assert.equal(wrongType.status, 415)
  assert.equal(wrongType.reason, 'unsupported-media-type')

  const noTypeReq = new Request('http://localhost/api/x', {
    method: 'POST', body: '{"hello":"world"}',
  })
  noTypeReq.headers.delete('content-type')
  const missingAllowed = await readJsonObjectBody(noTypeReq, { allowMissingContentType: true })
  assert.deepEqual(missingAllowed, { ok: true, value: { hello: 'world' } })

  // UTF-8 byte cap catches multi-byte payloads even when Content-Length is omitted.
  const tooBig = await readJsonBody(new Request('http://localhost/api/x', {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ text: '你好世界' }),
  }), { maxBytes: 12 })
  assert.equal(tooBig.ok, false)
  assert.equal(tooBig.status, 413)
  assert.equal(tooBig.reason, 'payload-too-large')

  const badJson = await readJsonBody(new Request('http://localhost/api/x', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: '{broken',
  }), {
    formatError: failure => jsonResponse({ custom: failure.reason }, failure.status),
  })
  assert.equal(badJson.ok, false)
  assert.equal(badJson.status, 400)
  assert.deepEqual(await badJson.response.json(), { custom: 'invalid-json' })

  const arrayBody = await readJsonObjectBody(new Request('http://localhost/api/x', {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: '[1,2,3]',
  }))
  assert.equal(arrayBody.ok, false)
  assert.equal(arrayBody.status, 400)
  assert.equal(arrayBody.reason, 'not-an-object')
})

test('createSseStreamResponse and createLatestSseResponse handle abort and backpressure coalescing', async () => {
  let producerAborted = false
  const streamRes = createSseStreamResponse(async writer => {
    writer.sendJson({ step: 1 }, { event: 'tick', id: '1' })
    writer.signal.addEventListener('abort', () => { producerAborted = true }, { once: true })
    writer.sendComment('hb')
    writer.close()
  })
  assert.equal(streamRes.headers.get('content-type'), 'text/event-stream; charset=utf-8')
  const received: ParsedSseEvent[] = []
  const comments: string[] = []
  await readSseStream(streamRes.body!, ev => { received.push(ev) }, { onComment: c => comments.push(c) })
  assert.deepEqual(received, [{ event: 'tick', data: '{"step":1}', lastEventId: '1' }])
  assert.deepEqual(comments, ['hb'])
  assert.equal(producerAborted, true)

  // Latest-value stream coalesces updates while the reader has not pulled them.
  let current = 0
  const listeners = new Set<() => void>()
  const ac = new AbortController()
  const latestRes = createLatestSseResponse({
    getFrame: () => ({ event: 'state', id: String(current), data: JSON.stringify({ current }) }),
    subscribe: notify => {
      listeners.add(notify)
      return () => { listeners.delete(notify) }
    },
  }, { signal: ac.signal })

  // Push several updates before consuming the stream.
  for (const next of [1, 2, 3, 4]) {
    current = next
    for (const notify of listeners) notify()
  }

  const reader = latestRes.body!.getReader()
  const decoder = new TextDecoder()
  const first = decoder.decode((await reader.read()).value)
  assert.ok(first.includes('"current":0'))
  // Reading chunk 0 immediately pulled the coalesced snapshot (4), skipping 1..3.
  for (const next of [5, 6, 7]) {
    current = next
    for (const notify of listeners) notify()
  }
  const second = decoder.decode((await reader.read()).value)
  assert.ok(second.includes('"current":4'))
  const third = decoder.decode((await reader.read()).value)
  assert.ok(third.includes('"current":7'))

  ac.abort()
  await waitFor(() => listeners.size === 0)
  reader.releaseLock()
})

test('client transport prefers __DSH_TRANSPORT__.fetch, falls back lazily, and normalizes errors', async () => {
  const calls: string[] = []
  const carrierTarget = {
    marker: 'carrier',
    async fetch(input: string) {
      calls.push(`carrier:${this.marker}:${input}`)
      return jsonResponse({ ok: true, via: 'carrier' })
    },
  }
  const fakeGlobal = {
    __DSH_TRANSPORT__: carrierTarget,
    fetch: (async (input: RequestInfo | URL) => {
      calls.push(`global:${String(input)}`)
      return jsonResponse({ ok: true, via: 'global' })
    }) as typeof fetch,
  }

  assert.equal(buildBridgeUrl('/api/a?x=1', { y: 2, skip: undefined, nil: null }), '/api/a?x=1&y=2')
  assert.equal(buildBridgeUrl('/api/a#hash', { k: 'v' }), '/api/a?k=v#hash')
  assert.equal(buildBridgeUrl(new URL('http://localhost/api/a'), { q: '1' }), 'http://localhost/api/a?q=1')

  const urlCalls: Array<{ input: string; mode: RequestMode | undefined }> = []
  await postJson(new URL('http://localhost/api/demo'), { x: 1 }, {
    mode: 'same-origin',
    fetch: async (input, init) => {
      urlCalls.push({ input, mode: init?.mode })
      return jsonResponse({ ok: true })
    },
  })
  assert.deepEqual(urlCalls, [{ input: 'http://localhost/api/demo', mode: 'same-origin' }])

  const data = await getJson<{ ok: boolean; via: string }>('/api/demo', { globalObject: fakeGlobal })
  assert.deepEqual(data, { ok: true, via: 'carrier' })
  assert.deepEqual(calls, ['carrier:carrier:/api/demo'])

  // Lazy wrapper reflects runtime swaps on globalObject.
  const lazy = createLazyTransportFetch(undefined, { fetch: fakeGlobal.fetch })
  assert.equal(typeof lazy, 'function')
  const fallback = await postJson<{ via: string }>('/api/demo', { a: 1 }, {
    globalObject: { fetch: fakeGlobal.fetch },
  })
  assert.equal(fallback.via, 'global')
  assert.throws(() => resolveTransportFetch(undefined, {}), (error: unknown) =>
    isHttpBridgeError(error) && error.kind === 'unavailable')

  // Non-2xx JSON returns cleanly in requestJsonResult and throws structured HttpBridgeError in requestJson.
  const res = await requestJsonResult('/api/fail', {
    fetch: async () => errorJsonResponse('denied', 'no access', 403),
  })
  assert.equal(res.ok, false)
  assert.equal(res.status, 403)
  await assert.rejects(
    requestJson('/api/fail', { fetch: async () => errorJsonResponse('denied', 'no access', 403) }),
    (error: unknown) => error instanceof HttpBridgeError && error.kind === 'http' && error.status === 403 && error.code === 'denied',
  )

  // Invalid JSON on 200 -> parse; failed validator -> invalid; aborted -> aborted.
  await assert.rejects(
    requestJson('/api/bad', { fetch: async () => new Response('not-json', { status: 200 }) }),
    (error: unknown) => isHttpBridgeError(error) && error.kind === 'parse',
  )
  await assert.rejects(
    getJson('/api/bad', {
      fetch: async () => jsonResponse({ n: 'oops' }),
      validate: (value): value is { n: number } => typeof value === 'object' && value !== null && typeof (value as { n?: unknown }).n === 'number',
    }),
    (error: unknown) => isHttpBridgeError(error) && error.kind === 'invalid',
  )
  const aborted = new AbortController()
  aborted.abort()
  await assert.rejects(
    fetchBridge('/api/aborted', { signal: aborted.signal }),
    (error: unknown) => isHttpBridgeError(error) && error.kind === 'aborted',
  )
})

test('streamSse sends POST JSON and surfaces non-2xx errors', async () => {
  const events: ParsedSseEvent[] = []
  await streamSse('/api/stream', {
    json: { prompt: 'hi' },
    fetch: async (_url, init) => {
      assert.equal(init?.method, 'POST')
      assert.equal(new Headers(init?.headers).get('accept'), 'text/event-stream')
      return new Response(bytesStream([new TextEncoder().encode('event: delta\ndata: ok\n\n')]), {
        status: 200,
        headers: { 'content-type': 'text/event-stream' },
      })
    },
    onEvent: event => { events.push(event) },
  })
  assert.deepEqual(events, [{ event: 'delta', data: 'ok', lastEventId: '' }])

  await assert.rejects(
    streamSse('/api/stream', {
      fetch: async () => errorJsonResponse('rate-limit', 'slow down', 429),
      onEvent: () => {},
    }),
    (error: unknown) => isHttpBridgeError(error) && error.kind === 'http' && error.status === 429 && error.code === 'rate-limit',
  )
})

test('subscribeSse resumes with Last-Event-ID, supports reconnectNow, stops on 403, and silences close', async () => {
  let attempt = 0
  const seenHeaders: (string | null)[] = []
  const events: ParsedSseEvent[] = []
  const states: SseSubscriptionState[] = []
  const encoder = new TextEncoder()

  const sub = subscribeSse('/api/events', {
    initialDelayMs: 20,
    maxDelayMs: 40,
    fetch: async (_url, init) => {
      attempt += 1
      seenHeaders.push(new Headers(init?.headers).get('last-event-id'))
      if (attempt === 1) {
        return new Response(bytesStream([encoder.encode('id: evt-1\nretry: 15\ndata: first\n\n')]), {
          status: 200,
          headers: { 'content-type': 'text/event-stream' },
        })
      }
      if (attempt === 2) {
        return new Response(new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(encoder.encode('id: evt-2\ndata: second\n\n'))
          },
        }), { status: 200, headers: { 'content-type': 'text/event-stream' } })
      }
      return errorJsonResponse('forbidden', 'stopped', 403)
    },
    onEvent: event => { events.push(event) },
    onStateChange: state => { states.push(state) },
  })

  await waitFor(() => events.length >= 2)
  assert.equal(seenHeaders[0], null)
  assert.equal(seenHeaders[1], 'evt-1')

  // Trigger an immediate reconnect; attempt 3 returns 403 which stops retrying.
  sub.reconnectNow()
  await waitFor(() => sub.closed)
  assert.equal(seenHeaders[2], 'evt-2')
  assert.equal(states.includes('open'), true)
  assert.equal(states.at(-1), 'closed')

  // Closing silences any subsequent events on a live stream.
  let lateEvents = 0
  let streamController: ReadableStreamDefaultController<Uint8Array> | undefined
  const sub2 = subscribeSse('/api/events-2', {
    fetch: async () => new Response(new ReadableStream<Uint8Array>({
      start(controller) { streamController = controller },
    }), { status: 200, headers: { 'content-type': 'text/event-stream' } }),
    onEvent: () => { lateEvents += 1 },
  })
  await waitFor(() => streamController !== undefined)
  sub2.close()
  streamController?.enqueue(encoder.encode('data: late\n\n'))
  await new Promise(resolve => setTimeout(resolve, 20))
  assert.equal(lateEvents, 0)
})

test('published dist artifacts contain zero @deepseek-ai/* or node:* leaks', async () => {
  const distDir = fileURLToPath(new URL('../dist', import.meta.url))
  const entries = await readdir(distDir)
  const files = entries.filter(name => name.endsWith('.js') || name.endsWith('.d.ts'))
  assert.ok(files.length >= 10)
  for (const file of files) {
    const content = await readFile(join(distDir, file), 'utf8')
    assert.equal(content.includes('@deepseek-ai/'), false, `${file} leaks @deepseek-ai/`)
    assert.equal(/(?:from|import\()\s*['"]node:/.test(content), false, `${file} leaks node: import`)
  }
})
