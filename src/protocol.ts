/**
 * Shared route-path grammar, HTTP header presets, and narrow JSON guards
 * shared by the Host and Client halves of `@miorin/dsh-http-bridge`.
 */

/** Shared DSH API prefix under which exact Fetch routes live. */
export const API_ROUTE_PREFIX = '/api'

const ENDPOINT_SEGMENT_PATTERN = /^[A-Za-z0-9_$.-]+$/

/** Default cache header disabling intermediary and browser response caching. */
export const NO_STORE_HEADERS = {
  'Cache-Control': 'no-store',
} as const

/** Default headers for UTF-8 JSON responses. */
export const JSON_RESPONSE_HEADERS = {
  'Content-Type': 'application/json; charset=utf-8',
  'Cache-Control': 'no-store',
} as const

/** Default headers for Server-Sent Events responses. */
export const SSE_RESPONSE_HEADERS = {
  'Content-Type': 'text/event-stream; charset=utf-8',
  'Cache-Control': 'no-store, no-transform',
  'X-Accel-Buffering': 'no',
} as const

/** Structured error payload carried by bridge JSON error responses. */
export interface BridgeErrorDetail {
  readonly code: string
  readonly message: string
}

/** Standard `{ ok: false, error }` envelope for failed JSON routes. */
export interface BridgeErrorEnvelope {
  readonly ok: false
  readonly error: BridgeErrorDetail
}

/**
 * Check whether `path` matches DSH's exact `connection.fetch` route grammar:
 * starts with `/api/`, contains no query or fragment, and uses safe non-empty
 * segments (rejecting `.` and `..`).
 */
export function isValidApiRoutePath(path: string): boolean {
  if (!path.startsWith(`${API_ROUTE_PREFIX}/`)) return false
  if (path.includes('?') || path.includes('#')) return false
  const endpoint = path.slice(API_ROUTE_PREFIX.length + 1)
  const segments = endpoint.split('/')
  return segments.every(
    segment =>
      segment !== ''
      && segment !== '.'
      && segment !== '..'
      && ENDPOINT_SEGMENT_PATTERN.test(segment),
  )
}

/** Return `path` when valid for `connection.fetch`, or throw a `TypeError`. */
export function assertApiRoutePath(path: string): string {
  if (!isValidApiRoutePath(path)) {
    throw new TypeError(`Invalid DSH API route path: ${JSON.stringify(path)}`)
  }
  return path
}

/** Check whether `value` is a plain JSON-style object (`{}` or `Object.create(null)`). */
export function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false
  const proto = Object.getPrototypeOf(value) as unknown
  return proto === Object.prototype || proto === null
}

/** Extract the lowercased media type before any `;` parameter, or `undefined` when absent. */
export function readMediaType(headers: Pick<Headers, 'get'>): string | undefined {
  const raw = headers.get('content-type')
  if (raw === null) return undefined
  const mediaType = raw.split(';', 1)[0]?.trim().toLowerCase() ?? ''
  return mediaType === '' ? undefined : mediaType
}
