/**
 * Host helpers for registering exact DSH `connection.fetch` routes, composing
 * plugin-lifetime `AbortSignal`s, reading bounded JSON bodies, building
 * consistent JSON responses, and serving backpressure-safe SSE streams.
 */

import {
  JSON_RESPONSE_HEADERS,
  NO_STORE_HEADERS,
  SSE_RESPONSE_HEADERS,
  assertApiRoutePath,
  isPlainObject,
  readMediaType,
} from './protocol.js'
import {
  formatSseComment,
  formatSseFrame,
  formatSseJsonFrame,
  type SseFrameInput,
} from './sse.js'

/** HTTP methods accepted by DSH exact `connection.fetch` routes. */
export type BridgeHttpMethod = 'GET' | 'HEAD' | 'POST'

/** How the DSH HTTP bridge delivers a route's request body. */
export type BridgeRequestBodyMode = 'buffered' | 'streaming'

/** Synchronous or asynchronous cleanup returned by route registration. */
export type RouteDisposer = () => void | Promise<void>

/** Structural shape matching DSH's `ConnectionFetchRoute`. */
export interface HostFetchRouteLike {
  readonly path: string
  readonly methods: readonly BridgeHttpMethod[]
  readonly requestBody: BridgeRequestBodyMode
  readonly fetch: (request: Request) => Promise<Response>
}

/** Structural shape matching DSH's `ctx.connection`. */
export interface HostConnectionLike {
  readonly fetch: {
    register(route: HostFetchRouteLike): RouteDisposer
  }
}

/** Structural shape matching a Cordis scope carrying `connection` and `effect()`. */
export interface HostEffectScopeLike {
  readonly connection: HostConnectionLike
  effect(setup: () => RouteDisposer, description?: string): unknown
}

/** Context supplied to each route handler invocation. */
export interface BridgeRequestContext {
  readonly request: Request
  readonly url: URL
  readonly signal: AbortSignal
}

/** Declarative specification for one exact `connection.fetch` route. */
export interface FetchRouteSpec {
  readonly path: string
  readonly methods: readonly BridgeHttpMethod[]
  readonly requestBody?: BridgeRequestBodyMode
  readonly description?: string
  readonly signal?: AbortSignal
  readonly handle: (request: Request, context: BridgeRequestContext) => Response | Promise<Response>
}

/** Options shared when registering multiple routes together. */
export interface RegisterFetchRoutesOptions {
  readonly description?: string
  readonly signal?: AbortSignal
}

/** Default size cap (1 MiB) enforced by `readJsonBody` and `readJsonObjectBody`. */
export const DEFAULT_MAX_JSON_BODY_BYTES = 1_048_576

/** Machine-readable failure reason emitted by JSON body readers. */
export type JsonBodyFailureReason =
  | 'unsupported-media-type'
  | 'body-read-error'
  | 'payload-too-large'
  | 'invalid-json'
  | 'not-an-object'

/** Diagnostic details passed to `formatError` when reading a JSON body fails. */
export interface JsonBodyFailure {
  readonly status: 400 | 413 | 415
  readonly reason: JsonBodyFailureReason
  readonly message: string
}

/** Options controlling bounded JSON request body decoding. */
export interface ReadJsonBodyOptions {
  readonly maxBytes?: number
  readonly allowMissingContentType?: boolean
  readonly formatError?: (failure: JsonBodyFailure) => Response
}

/** Discriminated result returned by `readJsonBody` and `readJsonObjectBody`. */
export type ReadJsonBodyResult<T> =
  | { readonly ok: true; readonly value: T }
  | {
    readonly ok: false
    readonly status: 400 | 413 | 415
    readonly reason: JsonBodyFailureReason
    readonly message: string
    readonly response: Response
  }

/** Imperative writer handed to `createSseStreamResponse` producers. */
export interface SseStreamWriter {
  send(frame: string | SseFrameInput): boolean
  sendJson(value: unknown, options?: Omit<SseFrameInput, 'data'>): boolean
  sendComment(comment?: string): boolean
  close(): void
  readonly closed: boolean
  readonly desiredSize: number | null
  readonly signal: AbortSignal
}

/** Options for `createSseStreamResponse`. */
export interface SseStreamResponseOptions {
  readonly signal?: AbortSignal
  readonly keepaliveMs?: number
  readonly keepaliveComment?: string
  readonly headers?: HeadersInit
  readonly onError?: (error: unknown, writer: SseStreamWriter) => void
}

/** Push source adapted into a backpressure-safe latest-value SSE stream. */
export interface LatestSseSource {
  getFrame(): string | SseFrameInput | Uint8Array | undefined
  subscribe(notify: () => void): () => void
}

/** Options for `createLatestSseResponse`. */
export interface LatestSseResponseOptions {
  readonly signal?: AbortSignal
  readonly coalesceMs?: number
  readonly keepaliveMs?: number
  readonly keepaliveComment?: string
  readonly emitInitial?: boolean
  readonly headers?: HeadersInit
}

const VALID_METHODS: ReadonlySet<string> = new Set(['GET', 'HEAD', 'POST'])
const TEXT_ENCODER = new TextEncoder()

function unrefTimer(timer: unknown): void {
  if (
    typeof timer === 'object'
    && timer !== null
    && 'unref' in timer
    && typeof (timer as { unref: unknown }).unref === 'function'
  ) {
    (timer as { unref: () => void }).unref()
  }
}

function mergeHeaders(base: Readonly<Record<string, string>>, extra?: HeadersInit): Headers {
  const headers = new Headers(base)
  if (extra !== undefined) {
    for (const [key, value] of new Headers(extra).entries()) {
      headers.set(key, value)
    }
  }
  return headers
}

function isEffectScope(
  target: HostConnectionLike | HostEffectScopeLike,
): target is HostEffectScopeLike {
  return 'connection' in target && typeof (target as HostEffectScopeLike).effect === 'function'
}

function validateRouteSpec(spec: FetchRouteSpec): void {
  assertApiRoutePath(spec.path)
  if (spec.methods.length === 0) {
    throw new TypeError(`Route ${JSON.stringify(spec.path)} must declare at least one method`)
  }
  const seen = new Set<string>()
  for (const method of spec.methods) {
    if (!VALID_METHODS.has(method)) {
      throw new TypeError(`Unsupported HTTP method ${JSON.stringify(method)} on ${JSON.stringify(spec.path)}`)
    }
    if (seen.has(method)) {
      throw new TypeError(`Duplicate HTTP method ${JSON.stringify(method)} on ${JSON.stringify(spec.path)}`)
    }
    seen.add(method)
  }
}

function createRouteEntry(
  spec: FetchRouteSpec,
  lifetimeSignal: AbortSignal,
  sharedSignal?: AbortSignal,
): HostFetchRouteLike {
  const methods = [...spec.methods]
  const methodSet = new Set<string>(methods)
  return {
    path: spec.path,
    methods,
    requestBody: spec.requestBody ?? 'buffered',
    async fetch(request: Request): Promise<Response> {
      if (!methodSet.has(request.method)) {
        return new Response(null, {
          status: 405,
          headers: {
            ...NO_STORE_HEADERS,
            Allow: methods.join(', '),
          },
        })
      }
      const url = new URL(request.url, 'http://dsh.internal')
      const signal = composeAbortSignal(request.signal, lifetimeSignal, spec.signal, sharedSignal)
      return await spec.handle(request, { request, url, signal })
    },
  }
}

/** Combine a primary `AbortSignal` with optional extra signals into one composite signal. */
export function composeAbortSignal(
  primary: AbortSignal,
  ...extra: readonly (AbortSignal | undefined)[]
): AbortSignal {
  const signals = [primary, ...extra.filter((item): item is AbortSignal => item !== undefined)]
  return signals.length === 1 ? signals[0]! : AbortSignal.any(signals)
}

/**
 * Register one exact `connection.fetch` route, wiring plugin-lifetime cancellation
 * into `context.signal` and returning an idempotent async disposer.
 */
export function registerFetchRoute(
  target: HostConnectionLike | HostEffectScopeLike,
  spec: FetchRouteSpec,
): () => Promise<void> {
  validateRouteSpec(spec)
  const description = spec.description ?? `http-bridge: ${spec.path}`
  return registerFetchRoutes(target, [spec], { description })
}

/**
 * Validate and register multiple exact `connection.fetch` routes atomically under
 * one shared lifetime `AbortController`. If any spec is invalid, no route is registered.
 */
export function registerFetchRoutes(
  target: HostConnectionLike | HostEffectScopeLike,
  specs: readonly FetchRouteSpec[],
  options: RegisterFetchRoutesOptions = {},
): () => Promise<void> {
  const seenPaths = new Set<string>()
  for (const spec of specs) {
    validateRouteSpec(spec)
    if (seenPaths.has(spec.path)) {
      throw new TypeError(`Duplicate route path ${JSON.stringify(spec.path)}`)
    }
    seenPaths.add(spec.path)
  }

  let disposedPromise: Promise<void> | undefined
  let disposeInternal: () => Promise<void> = async () => {}

  const mount = (): (() => Promise<void>) => {
    const connection = isEffectScope(target) ? target.connection : target
    const lifetime = new AbortController()
    const disposers: RouteDisposer[] = []

    const teardown = (): Promise<void> => {
      if (disposedPromise !== undefined) return disposedPromise
      lifetime.abort()
      disposedPromise = (async () => {
        const errors: unknown[] = []
        for (const dispose of [...disposers].reverse()) {
          try {
            await dispose()
          } catch (error) {
            errors.push(error)
          }
        }
        if (errors.length === 1) throw errors[0]
        if (errors.length > 1) throw new AggregateError(errors, 'Failed to dispose fetch routes')
      })()
      return disposedPromise
    }

    try {
      for (const spec of specs) {
        const route = createRouteEntry(spec, lifetime.signal, options.signal)
        disposers.push(connection.fetch.register(route))
      }
    } catch (error) {
      void teardown().catch(() => undefined)
      throw error
    }

    disposeInternal = teardown
    return teardown
  }

  if (isEffectScope(target)) {
    const description = options.description ?? `http-bridge: ${specs.length} route(s)`
    target.effect(mount, description)
  } else {
    mount()
  }

  return () => disposeInternal()
}

/** Build a `no-store` UTF-8 JSON `Response` from any JSON-serializable value. */
export function jsonResponse(body: unknown, init?: number | ResponseInit): Response {
  if (typeof init === 'number') {
    return new Response(JSON.stringify(body), {
      status: init,
      headers: mergeHeaders(JSON_RESPONSE_HEADERS),
    })
  }
  return new Response(JSON.stringify(body), {
    ...init,
    status: init?.status ?? 200,
    headers: mergeHeaders(JSON_RESPONSE_HEADERS, init?.headers),
  })
}

/** Build a standard `{ ok: false, error: { code, message }, ...extra }` JSON error response. */
export function errorJsonResponse(
  code: string,
  message: string,
  status = 400,
  extra?: Readonly<Record<string, unknown>>,
): Response {
  return jsonResponse({ ok: false, error: { code, message }, ...extra }, status)
}

/** Build a bodyless `204` or `304` response with `Cache-Control: no-store`. */
export function noContentResponse(status: 204 | 304 = 204, headers?: HeadersInit): Response {
  return new Response(null, {
    status,
    headers: mergeHeaders(NO_STORE_HEADERS, headers),
  })
}

function defaultJsonErrorResponse(failure: JsonBodyFailure): Response {
  return errorJsonResponse(failure.reason, failure.message, failure.status)
}

function jsonFailure(
  status: 400 | 413 | 415,
  reason: JsonBodyFailureReason,
  message: string,
  formatError?: ReadJsonBodyOptions['formatError'],
): ReadJsonBodyResult<never> {
  const failure: JsonBodyFailure = { status, reason, message }
  return {
    ok: false,
    status,
    reason,
    message,
    response: (formatError ?? defaultJsonErrorResponse)(failure),
  }
}

/**
 * Validate `Content-Type`, enforce a UTF-8 byte cap, parse JSON, and optionally
 * transform the value with `parse`. Returns an error `Response` on failure.
 */
export async function readJsonBody<T = unknown>(
  request: Request,
  options: ReadJsonBodyOptions & { readonly parse?: (raw: unknown) => T } = {},
): Promise<ReadJsonBodyResult<T>> {
  const maxBytes = options.maxBytes ?? DEFAULT_MAX_JSON_BODY_BYTES
  const mediaType = readMediaType(request.headers)
  const isJsonMediaType = mediaType === 'application/json' || (mediaType?.endsWith('+json') ?? false)
  if (mediaType === undefined) {
    if (options.allowMissingContentType !== true) {
      return jsonFailure(415, 'unsupported-media-type', 'Content-Type must be application/json.', options.formatError)
    }
  } else if (!isJsonMediaType) {
    return jsonFailure(415, 'unsupported-media-type', 'Content-Type must be application/json.', options.formatError)
  }

  const declaredLength = request.headers.get('content-length')?.trim()
  if (declaredLength !== undefined && /^\d+$/.test(declaredLength) && Number(declaredLength) > maxBytes) {
    return jsonFailure(413, 'payload-too-large', `Request body exceeds ${maxBytes} bytes.`, options.formatError)
  }

  let text: string
  try {
    text = await request.text()
  } catch {
    return jsonFailure(400, 'body-read-error', 'Could not read request body.', options.formatError)
  }

  if (TEXT_ENCODER.encode(text).byteLength > maxBytes) {
    return jsonFailure(413, 'payload-too-large', `Request body exceeds ${maxBytes} bytes.`, options.formatError)
  }

  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch {
    return jsonFailure(400, 'invalid-json', 'Request body must be valid JSON.', options.formatError)
  }

  if (options.parse !== undefined) {
    try {
      return { ok: true, value: options.parse(parsed) }
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Request body failed validation.'
      return jsonFailure(400, 'invalid-json', message, options.formatError)
    }
  }

  return { ok: true, value: parsed as T }
}

/** Decode a bounded JSON body and verify that the root value is a plain JSON object. */
export async function readJsonObjectBody(
  request: Request,
  options: ReadJsonBodyOptions = {},
): Promise<ReadJsonBodyResult<Record<string, unknown>>> {
  const result = await readJsonBody(request, options)
  if (!result.ok) return result
  if (!isPlainObject(result.value)) {
    return jsonFailure(400, 'not-an-object', 'Request body must be a JSON object.', options.formatError)
  }
  return { ok: true, value: result.value }
}

/**
 * Create an imperative Server-Sent Events `Response`. Cancelling the response stream
 * or aborting `options.signal` immediately aborts `writer.signal` and clears keepalive timers.
 */
export function createSseStreamResponse(
  producer: (writer: SseStreamWriter) => void | Promise<void>,
  options: SseStreamResponseOptions = {},
): Response {
  const abortController = new AbortController()
  let cleanup = (): void => {}

  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      let closed = false
      let keepaliveTimer: ReturnType<typeof setInterval> | undefined

      const enqueueRaw = (raw: string): boolean => {
        if (closed) return false
        try {
          controller.enqueue(TEXT_ENCODER.encode(raw))
          return true
        } catch {
          return false
        }
      }

      const close = (): void => {
        if (closed) return
        closed = true
        cleanup()
        if (!abortController.signal.aborted) abortController.abort()
        try {
          controller.close()
        } catch {
          // Stream may already be closed or cancelled.
        }
      }

      const writer: SseStreamWriter = {
        send: frame => enqueueRaw(formatSseFrame(frame)),
        sendJson: (value, frameOptions) => enqueueRaw(formatSseJsonFrame(value, frameOptions)),
        sendComment: (comment = options.keepaliveComment ?? 'keepalive') => enqueueRaw(formatSseComment(comment)),
        close,
        get closed() { return closed },
        get desiredSize() { return closed ? null : controller.desiredSize },
        signal: abortController.signal,
      }

      const onAbort = (): void => {
        close()
      }

      cleanup = (): void => {
        if (keepaliveTimer !== undefined) {
          clearInterval(keepaliveTimer)
          keepaliveTimer = undefined
        }
        options.signal?.removeEventListener('abort', onAbort)
      }

      if (options.signal?.aborted) {
        close()
        return
      }
      options.signal?.addEventListener('abort', onAbort, { once: true })

      if (options.keepaliveMs !== undefined && options.keepaliveMs > 0) {
        const comment = formatSseComment(options.keepaliveComment ?? 'keepalive')
        keepaliveTimer = setInterval(() => {
          if (!closed && (controller.desiredSize ?? 0) > 0) {
            enqueueRaw(comment)
          }
        }, options.keepaliveMs)
        unrefTimer(keepaliveTimer)
      }

      Promise.resolve()
        .then(() => producer(writer))
        .catch(error => {
          if (!closed && options.onError !== undefined) {
            options.onError(error, writer)
          }
        })
        .finally(() => {
          close()
        })
    },
    cancel() {
      cleanup()
      if (!abortController.signal.aborted) abortController.abort()
    },
  })

  return new Response(body, {
    status: 200,
    headers: mergeHeaders(SSE_RESPONSE_HEADERS, options.headers),
  })
}

/**
 * Create a backpressure-safe latest-value SSE `Response`. When the consumer falls
 * behind (`desiredSize <= 0`), intermediate notifications are coalesced so only
 * the newest frame returned by `source.getFrame()` is sent on the next pull.
 */
export function createLatestSseResponse(
  source: LatestSseSource,
  options: LatestSseResponseOptions = {},
): Response {
  const emitInitial = options.emitInitial ?? true
  const coalesceMs = options.coalesceMs ?? 0
  let cleanup = (): void => {}
  let pullFlush = (): void => {}

  const body = new ReadableStream<Uint8Array>({
    start(controller) {
      let closed = false
      let dirty = false
      let lastSentKey: string | Uint8Array | undefined
      let coalesceTimer: ReturnType<typeof setTimeout> | undefined
      let keepaliveTimer: ReturnType<typeof setInterval> | undefined
      let unsubscribe = (): void => {}

      const clearCoalesce = (): void => {
        if (coalesceTimer !== undefined) {
          clearTimeout(coalesceTimer)
          coalesceTimer = undefined
        }
      }

      const close = (): void => {
        if (closed) return
        closed = true
        cleanup()
        try {
          controller.close()
        } catch {
          // Stream may already be closed or cancelled.
        }
      }

      const flush = (): void => {
        if (closed || (controller.desiredSize ?? 0) <= 0) {
          if (!closed) dirty = true
          return
        }
        const frame = source.getFrame()
        if (frame === undefined) {
          dirty = false
          return
        }

        let key: string | Uint8Array
        let bytes: Uint8Array
        if (frame instanceof Uint8Array) {
          key = frame
          bytes = frame
        } else if (typeof frame === 'string') {
          key = frame
          bytes = TEXT_ENCODER.encode(frame)
        } else {
          const encoded = formatSseFrame(frame)
          key = encoded
          bytes = TEXT_ENCODER.encode(encoded)
        }

        if (key === lastSentKey) {
          dirty = false
          return
        }
        try {
          controller.enqueue(bytes)
          lastSentKey = key
          dirty = false
        } catch {
          close()
        }
      }

      pullFlush = (): void => {
        if (dirty) flush()
      }

      const schedule = (): void => {
        if (closed) return
        if ((controller.desiredSize ?? 0) <= 0) {
          dirty = true
          return
        }
        if (coalesceMs > 0) {
          dirty = true
          if (coalesceTimer === undefined) {
            coalesceTimer = setTimeout(() => {
              coalesceTimer = undefined
              if (dirty) flush()
            }, coalesceMs)
            unrefTimer(coalesceTimer)
          }
          return
        }
        flush()
      }

      const onAbort = (): void => {
        close()
      }

      cleanup = (): void => {
        clearCoalesce()
        if (keepaliveTimer !== undefined) {
          clearInterval(keepaliveTimer)
          keepaliveTimer = undefined
        }
        unsubscribe()
        unsubscribe = (): void => {}
        options.signal?.removeEventListener('abort', onAbort)
        pullFlush = (): void => {}
      }

      if (options.signal?.aborted) {
        close()
        return
      }
      options.signal?.addEventListener('abort', onAbort, { once: true })
      unsubscribe = source.subscribe(schedule)

      if (options.keepaliveMs !== undefined && options.keepaliveMs > 0) {
        const keepaliveBytes = TEXT_ENCODER.encode(formatSseComment(options.keepaliveComment ?? 'keepalive'))
        keepaliveTimer = setInterval(() => {
          if (!closed && (controller.desiredSize ?? 0) > 0) {
            try {
              controller.enqueue(keepaliveBytes)
            } catch {
              close()
            }
          }
        }, options.keepaliveMs)
        unrefTimer(keepaliveTimer)
      }

      if (emitInitial) flush()
    },
    pull(controller) {
      if ((controller.desiredSize ?? 0) > 0) {
        pullFlush()
      }
    },
    cancel() {
      cleanup()
    },
  })

  return new Response(body, {
    status: 200,
    headers: mergeHeaders(SSE_RESPONSE_HEADERS, options.headers),
  })
}
