/**
 * Client HTTP and SSE helpers honoring DSH's `__DSH_TRANSPORT__.fetch` carrier
 * with fallback to `globalThis.fetch`, typed error normalization, and a
 * `ReadableStream`-based long-lived SSE subscriber that needs no `EventSource`.
 */

import { isPlainObject } from './protocol.js'
import { readSseStream, type ParsedSseEvent } from './sse.js'

/** Fetch-compatible carrier signature matching `window.__DSH_TRANSPORT__.fetch`. */
export type TransportFetch = (input: string, init?: RequestInit) => Promise<Response>

/** Minimal global object exposing an optional DSH shell transport and `fetch`. */
export interface DshTransportGlobal {
  readonly __DSH_TRANSPORT__?: {
    readonly fetch?: TransportFetch
  }
  readonly fetch?: typeof fetch
}

/** Normalized failure category emitted by Client bridge helpers. */
export type HttpBridgeErrorKind =
  | 'aborted'
  | 'unavailable'
  | 'network'
  | 'http'
  | 'parse'
  | 'invalid'

/** Optional metadata attached to an `HttpBridgeError`. */
export interface HttpBridgeErrorOptions {
  readonly status?: number
  readonly code?: string
  readonly body?: unknown
  readonly cause?: unknown
}

/** Structured error thrown by Client HTTP and SSE bridge helpers. */
export class HttpBridgeError extends Error {
  readonly kind: HttpBridgeErrorKind
  readonly status?: number
  readonly code?: string
  readonly body?: unknown

  constructor(kind: HttpBridgeErrorKind, message: string, options: HttpBridgeErrorOptions = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause })
    this.name = 'HttpBridgeError'
    this.kind = kind
    if (options.status !== undefined) this.status = options.status
    if (options.code !== undefined) this.code = options.code
    if (options.body !== undefined) this.body = options.body
  }
}

/** Check whether an unknown value is an `HttpBridgeError`. */
export function isHttpBridgeError(value: unknown): value is HttpBridgeError {
  return value instanceof HttpBridgeError
}

/** Input path or URL accepted by Client bridge helpers. */
export type BridgePathInput = string | URL

/** Query parameter dictionary accepted by `buildBridgeUrl` and request helpers. */
export type QueryParams = Readonly<Record<string, string | number | boolean | null | undefined>>

/** Base options for `fetchBridge`. */
export interface ClientRequestOptions {
  readonly method?: string
  readonly query?: QueryParams
  readonly headers?: HeadersInit
  readonly body?: BodyInit | null
  readonly json?: unknown
  readonly signal?: AbortSignal
  readonly keepalive?: boolean
  readonly mode?: RequestMode
  readonly cache?: RequestCache
  readonly credentials?: RequestCredentials
  readonly fetch?: TransportFetch
  readonly globalObject?: DshTransportGlobal
}

/** Options for `requestJsonResult`. */
export type ClientJsonRequestOptions = ClientRequestOptions

/** Options for typed JSON helpers (`requestJson`, `getJson`, `postJson`). */
export interface ClientTypedJsonOptions<T> extends ClientJsonRequestOptions {
  readonly validate?: (data: unknown) => data is T
  readonly parse?: (data: unknown) => T
}

/** Result returned by `requestJsonResult` without throwing on non-2xx JSON payloads. */
export interface JsonRequestResult {
  readonly ok: boolean
  readonly status: number
  readonly headers: Headers
  readonly data: unknown
}

/** Options for one-shot SSE streaming via `streamSse`. */
export interface StreamSseOptions {
  readonly method?: 'GET' | 'POST'
  readonly query?: QueryParams
  readonly headers?: HeadersInit
  readonly json?: unknown
  readonly body?: BodyInit | null
  readonly signal?: AbortSignal
  readonly fetch?: TransportFetch
  readonly globalObject?: DshTransportGlobal
  readonly initialLastEventId?: string
  readonly onEvent: (event: ParsedSseEvent) => void | Promise<void>
  readonly onComment?: (comment: string) => void
}

/** Connection state reported by `subscribeSse`. */
export type SseSubscriptionState = 'connecting' | 'open' | 'reconnecting' | 'closed'

/** Options for a reconnecting long-lived SSE subscription via `subscribeSse`. */
export interface SubscribeSseOptions {
  readonly query?: QueryParams
  readonly headers?: HeadersInit
  readonly signal?: AbortSignal
  readonly fetch?: TransportFetch
  readonly globalObject?: DshTransportGlobal
  readonly initialLastEventId?: string
  readonly initialDelayMs?: number
  readonly maxDelayMs?: number
  readonly factor?: number
  readonly shouldReconnect?: (error: HttpBridgeError) => boolean
  readonly onOpen?: () => void
  readonly onEvent: (event: ParsedSseEvent) => void | Promise<void>
  readonly onComment?: (comment: string) => void
  readonly onError?: (error: HttpBridgeError) => void
  readonly onStateChange?: (state: SseSubscriptionState) => void
}

/** Controller returned by `subscribeSse`. */
export interface SseSubscription {
  close(): void
  reconnectNow(): void
  readonly closed: boolean
}

const DEFAULT_NON_RETRYABLE_STATUSES: ReadonlySet<number> = new Set([401, 403, 404, 415])

function isAbortFailure(error: unknown, signal?: AbortSignal): boolean {
  if (signal?.aborted) return true
  return (
    typeof error === 'object'
    && error !== null
    && 'name' in error
    && (error as { name?: unknown }).name === 'AbortError'
  )
}

function mergeRequestHeaders(
  defaults: Readonly<Record<string, string>>,
  extra?: HeadersInit,
): Headers {
  const headers = new Headers(defaults)
  if (extra !== undefined) {
    for (const [key, value] of new Headers(extra).entries()) {
      headers.set(key, value)
    }
  }
  return headers
}

function extractErrorEnvelope(
  data: unknown,
  status: number,
): { readonly code?: string; readonly message: string } {
  if (isPlainObject(data)) {
    const nested = data.error
    if (isPlainObject(nested)) {
      const code = typeof nested.code === 'string' && nested.code !== '' ? nested.code : undefined
      const message = typeof nested.message === 'string' && nested.message !== ''
        ? nested.message
        : `Request failed (HTTP ${status})`
      return { ...(code === undefined ? {} : { code }), message }
    }
    if (typeof nested === 'string' && nested !== '') {
      const message = typeof data.message === 'string' && data.message !== '' ? data.message : nested
      return { code: nested, message }
    }
    if (typeof data.reason === 'string' && data.reason !== '') {
      const message = typeof data.message === 'string' && data.message !== '' ? data.message : data.reason
      return { code: data.reason, message }
    }
    if (typeof data.message === 'string' && data.message !== '') {
      return { message: data.message }
    }
  }
  return { message: `Request failed (HTTP ${status})` }
}

/**
 * Resolve the active Fetch transport, preferring an explicit override, then
 * `globalThis.__DSH_TRANSPORT__.fetch`, and finally `globalThis.fetch`.
 */
export function resolveTransportFetch(
  override?: TransportFetch,
  targetGlobal?: DshTransportGlobal,
): TransportFetch {
  if (override !== undefined) return override
  const host = targetGlobal ?? (globalThis as DshTransportGlobal)
  const transport = host.__DSH_TRANSPORT__
  if (transport !== undefined && typeof transport.fetch === 'function') {
    return transport.fetch.bind(transport)
  }
  if (typeof host.fetch === 'function') {
    return host.fetch.bind(host)
  }
  throw new HttpBridgeError('unavailable', 'Fetch transport is unavailable')
}

/**
 * Return a transport function that resolves `__DSH_TRANSPORT__.fetch` or
 * `globalThis.fetch` lazily on each call (safe across test mock swaps).
 */
export function createLazyTransportFetch(
  override?: TransportFetch,
  targetGlobal?: DshTransportGlobal,
): TransportFetch {
  return (input, init) => resolveTransportFetch(override, targetGlobal)(input, init)
}

/** Append defined query entries to `path` without discarding an existing query string. */
export function buildBridgeUrl(path: BridgePathInput, query?: QueryParams): string {
  const rawPath = typeof path === 'string' ? path : path.href
  if (query === undefined) return rawPath
  const entries = Object.entries(query).filter(
    (entry): entry is [string, string | number | boolean] =>
      entry[1] !== undefined && entry[1] !== null,
  )
  if (entries.length === 0) return rawPath

  const hashIndex = rawPath.indexOf('#')
  const withoutHash = hashIndex === -1 ? rawPath : rawPath.slice(0, hashIndex)
  const hash = hashIndex === -1 ? '' : rawPath.slice(hashIndex)
  const queryIndex = withoutHash.indexOf('?')
  const basePath = queryIndex === -1 ? withoutHash : withoutHash.slice(0, queryIndex)
  const params = new URLSearchParams(queryIndex === -1 ? '' : withoutHash.slice(queryIndex + 1))

  for (const [key, value] of entries) {
    params.set(key, String(value))
  }
  const serialized = params.toString()
  return `${basePath}${serialized === '' ? '' : `?${serialized}`}${hash}`
}

/** Execute one request over the resolved DSH transport with normalized error kinds. */
export async function fetchBridge(
  path: BridgePathInput,
  options: ClientRequestOptions = {},
): Promise<Response> {
  if (options.signal?.aborted) {
    throw new HttpBridgeError('aborted', 'Request was aborted')
  }
  const send = resolveTransportFetch(options.fetch, options.globalObject)
  const url = buildBridgeUrl(path, options.query)
  const hasJson = Object.prototype.hasOwnProperty.call(options, 'json') && options.json !== undefined
  const headers = mergeRequestHeaders(
    hasJson ? { 'content-type': 'application/json' } : {},
    options.headers,
  )
  const method = options.method ?? (hasJson ? 'POST' : 'GET')
  const body = hasJson ? JSON.stringify(options.json) : options.body

  try {
    return await send(url, {
      method,
      cache: options.cache ?? 'no-store',
      credentials: options.credentials ?? 'same-origin',
      headers,
      ...(body === undefined ? {} : { body }),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
      ...(options.keepalive === undefined ? {} : { keepalive: options.keepalive }),
      ...(options.mode === undefined ? {} : { mode: options.mode }),
    })
  } catch (error) {
    if (isAbortFailure(error, options.signal)) {
      throw new HttpBridgeError('aborted', 'Request was aborted', { cause: error })
    }
    const message = error instanceof Error ? error.message : String(error)
    throw new HttpBridgeError('network', message, { cause: error })
  }
}

async function readJsonSafely(
  response: Response,
  signal?: AbortSignal,
): Promise<{ readonly parsed: boolean; readonly data: unknown }> {
  if (response.status === 204 || response.status === 205 || response.status === 304) {
    return { parsed: true, data: undefined }
  }
  let rawText: string
  try {
    rawText = typeof response.text === 'function'
      ? await response.text()
      : JSON.stringify(await response.json())
  } catch (error) {
    if (isAbortFailure(error, signal)) {
      throw new HttpBridgeError('aborted', 'Request was aborted', { cause: error })
    }
    throw new HttpBridgeError('parse', 'Could not read response body', {
      status: response.status,
      cause: error,
    })
  }
  if (signal?.aborted) {
    throw new HttpBridgeError('aborted', 'Request was aborted')
  }
  if (rawText.trim() === '') return { parsed: true, data: undefined }
  try {
    return { parsed: true, data: JSON.parse(rawText) }
  } catch {
    return { parsed: false, data: undefined }
  }
}

/**
 * Fetch a JSON endpoint and return `{ ok, status, headers, data }` without throwing
 * on non-2xx JSON payloads. Throws `HttpBridgeError('parse')` if an `ok` response
 * contains non-empty invalid JSON.
 */
export async function requestJsonResult(
  path: BridgePathInput,
  options: ClientJsonRequestOptions = {},
): Promise<JsonRequestResult> {
  const response = await fetchBridge(path, options)
  const decoded = await readJsonSafely(response, options.signal)
  if (response.ok && !decoded.parsed) {
    throw new HttpBridgeError('parse', `Response body is not valid JSON (HTTP ${response.status})`, {
      status: response.status,
    })
  }
  return {
    ok: response.ok,
    status: response.status,
    headers: response.headers,
    data: decoded.data,
  }
}

/**
 * Fetch a JSON endpoint, throwing `HttpBridgeError('http')` for non-2xx status codes
 * and optionally validating or parsing the decoded body.
 */
export async function requestJson<T = unknown>(
  path: BridgePathInput,
  options: ClientTypedJsonOptions<T> = {},
): Promise<T> {
  const result = await requestJsonResult(path, options)
  if (!result.ok) {
    const info = extractErrorEnvelope(result.data, result.status)
    throw new HttpBridgeError('http', info.message, {
      status: result.status,
      ...(info.code === undefined ? {} : { code: info.code }),
      ...(result.data === undefined ? {} : { body: result.data }),
    })
  }
  if (options.parse !== undefined) {
    try {
      return options.parse(result.data)
    } catch (error) {
      const message = error instanceof Error ? error.message : 'Response payload failed validation'
      throw new HttpBridgeError('invalid', message, {
        status: result.status,
        body: result.data,
        cause: error,
      })
    }
  }
  if (options.validate !== undefined && !options.validate(result.data)) {
    throw new HttpBridgeError('invalid', 'Response payload failed validation', {
      status: result.status,
      body: result.data,
    })
  }
  return result.data as T
}

/** Send a `GET` request expecting a JSON payload. */
export function getJson<T = unknown>(
  path: BridgePathInput,
  options: Omit<ClientTypedJsonOptions<T>, 'method' | 'json' | 'body'> = {},
): Promise<T> {
  return requestJson<T>(path, { ...options, method: 'GET' })
}

/** Send a `POST` request with a JSON body expecting a JSON payload. */
export function postJson<T = unknown>(
  path: BridgePathInput,
  body: unknown,
  options: Omit<ClientTypedJsonOptions<T>, 'method' | 'json' | 'body'> = {},
): Promise<T> {
  return requestJson<T>(path, { ...options, method: 'POST', json: body })
}

/** Open a one-shot SSE stream via `fetchBridge` and consume it with `readSseStream`. */
export async function streamSse(path: BridgePathInput, options: StreamSseOptions): Promise<void> {
  const hasJson = Object.prototype.hasOwnProperty.call(options, 'json') && options.json !== undefined
  const headers = mergeRequestHeaders(
    {
      accept: 'text/event-stream',
      ...(hasJson ? { 'content-type': 'application/json' } : {}),
    },
    options.headers,
  )
  const response = await fetchBridge(path, {
    method: options.method ?? (hasJson ? 'POST' : 'GET'),
    query: options.query,
    headers,
    json: options.json,
    body: options.body,
    signal: options.signal,
    fetch: options.fetch,
    globalObject: options.globalObject,
  })
  if (!response.ok) {
    const decoded = await readJsonSafely(response, options.signal)
    const info = extractErrorEnvelope(decoded.data, response.status)
    throw new HttpBridgeError('http', info.message, {
      status: response.status,
      ...(info.code === undefined ? {} : { code: info.code }),
      ...(decoded.data === undefined ? {} : { body: decoded.data }),
    })
  }
  if (response.body === null) {
    throw new HttpBridgeError('parse', 'SSE response has no readable body', { status: response.status })
  }
  try {
    await readSseStream(response.body, options.onEvent, {
      signal: options.signal,
      onComment: options.onComment,
      initialLastEventId: options.initialLastEventId,
    })
  } catch (error) {
    if (isHttpBridgeError(error)) throw error
    if (isAbortFailure(error, options.signal)) {
      throw new HttpBridgeError('aborted', 'Stream was aborted', { cause: error })
    }
    const message = error instanceof Error ? error.message : String(error)
    throw new HttpBridgeError('network', message, { cause: error })
  }
}

function defaultShouldReconnect(error: HttpBridgeError): boolean {
  if (error.kind === 'unavailable') return false
  if (error.kind === 'http' && error.status !== undefined && DEFAULT_NON_RETRYABLE_STATUSES.has(error.status)) {
    return false
  }
  return true
}

/**
 * Subscribe to a long-lived `GET` SSE endpoint over `__DSH_TRANSPORT__.fetch` +
 * `ReadableStream` (no `EventSource` dependency), with `Last-Event-ID` resume,
 * exponential backoff, server `retry:` support, and immediate `reconnectNow()`.
 */
export function subscribeSse(path: BridgePathInput, options: SubscribeSseOptions): SseSubscription {
  const initialDelayMs = options.initialDelayMs ?? 500
  const maxDelayMs = options.maxDelayMs ?? 15_000
  const factor = options.factor ?? 2
  const shouldReconnect = options.shouldReconnect ?? defaultShouldReconnect

  let closed = false
  let state: SseSubscriptionState | undefined
  let lastEventId = options.initialLastEventId ?? ''
  let attempt = 0
  let retryOverrideMs: number | undefined
  let activeAbort: AbortController | undefined
  let delayAbort: AbortController | undefined
  let manualReconnect = false

  const emitState = (next: SseSubscriptionState): void => {
    if (state === next) return
    state = next
    options.onStateChange?.(next)
  }

  const close = (): void => {
    if (closed) return
    closed = true
    options.signal?.removeEventListener('abort', close)
    activeAbort?.abort()
    delayAbort?.abort()
    activeAbort = undefined
    delayAbort = undefined
    emitState('closed')
  }

  const reconnectNow = (): void => {
    if (closed) return
    attempt = 0
    if (delayAbort !== undefined) {
      delayAbort.abort()
      return
    }
    if (activeAbort !== undefined) {
      manualReconnect = true
      activeAbort.abort()
    }
  }

  const waitDelay = (ms: number): Promise<void> =>
    new Promise(resolve => {
      if (closed || ms <= 0) {
        resolve()
        return
      }
      const controller = new AbortController()
      delayAbort = controller
      const timer = setTimeout(done, ms)
      const onAbort = (): void => { done() }
      controller.signal.addEventListener('abort', onAbort, { once: true })
      function done(): void {
        clearTimeout(timer)
        controller.signal.removeEventListener('abort', onAbort)
        if (delayAbort === controller) delayAbort = undefined
        resolve()
      }
    })

  const runLoop = async (): Promise<void> => {
    while (!closed) {
      const controller = new AbortController()
      activeAbort = controller
      manualReconnect = false
      emitState(attempt === 0 ? 'connecting' : 'reconnecting')

      const headers = mergeRequestHeaders(
        {
          accept: 'text/event-stream',
          ...(lastEventId === '' ? {} : { 'last-event-id': lastEventId }),
        },
        options.headers,
      )

      let failed: HttpBridgeError | undefined
      try {
        const response = await fetchBridge(path, {
          method: 'GET',
          query: options.query,
          headers,
          signal: controller.signal,
          fetch: options.fetch,
          globalObject: options.globalObject,
        })
        if (!response.ok) {
          const decoded = await readJsonSafely(response, controller.signal)
          const info = extractErrorEnvelope(decoded.data, response.status)
          throw new HttpBridgeError('http', info.message, {
            status: response.status,
            ...(info.code === undefined ? {} : { code: info.code }),
            ...(decoded.data === undefined ? {} : { body: decoded.data }),
          })
        }
        if (response.body === null) {
          throw new HttpBridgeError('parse', 'SSE response has no readable body', { status: response.status })
        }
        if (closed) break
        attempt = 0
        emitState('open')
        options.onOpen?.()
        await readSseStream(
          response.body,
          async event => {
            if (closed || controller.signal.aborted) return
            if (event.lastEventId !== '') lastEventId = event.lastEventId
            if (event.retry !== undefined) retryOverrideMs = event.retry
            await options.onEvent(event)
          },
          {
            signal: controller.signal,
            initialLastEventId: lastEventId,
            onComment: options.onComment === undefined
              ? undefined
              : comment => {
                if (!closed && !controller.signal.aborted) options.onComment?.(comment)
              },
          },
        )
      } catch (error) {
        if (closed) break
        if (controller.signal.aborted && manualReconnect) {
          if (activeAbort === controller) activeAbort = undefined
          continue
        }
        failed = isHttpBridgeError(error)
          ? error
          : new HttpBridgeError(
            isAbortFailure(error, controller.signal) ? 'aborted' : 'network',
            error instanceof Error ? error.message : String(error),
            { cause: error },
          )
      } finally {
        if (activeAbort === controller) activeAbort = undefined
      }

      if (closed) break
      if (failed !== undefined) {
        options.onError?.(failed)
        if (!shouldReconnect(failed)) {
          close()
          break
        }
      }

      const delayMs = retryOverrideMs ?? Math.min(maxDelayMs, initialDelayMs * (factor ** attempt))
      attempt += 1
      emitState('reconnecting')
      await waitDelay(delayMs)
    }
  }

  if (options.signal?.aborted) {
    close()
  } else {
    options.signal?.addEventListener('abort', close, { once: true })
    void runLoop()
  }

  return {
    close,
    reconnectNow,
    get closed() { return closed },
  }
}
