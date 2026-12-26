/**
 * Chunk-safe WHATWG Server-Sent Events (SSE) frame formatting, incremental
 * parsing (including `\r\n` split across chunks), and `ReadableStream` reading.
 */

/** Input describing one outbound SSE event frame. */
export interface SseFrameInput {
  readonly data: string
  readonly event?: string
  readonly id?: string
  readonly retry?: number
}

/** One parsed SSE event emitted on block dispatch. */
export interface ParsedSseEvent {
  readonly event: string
  readonly data: string
  readonly lastEventId: string
  readonly retry?: number
}

/** Options for incremental SSE parsing. */
export interface SseParserOptions {
  readonly onComment?: (comment: string) => void
  readonly initialLastEventId?: string
}

/** Stateful incremental SSE frame parser. */
export interface SseParser {
  push(chunk: string): void
  finish(): void
  reset(): void
  readonly lastEventId: string
}

/** Options for consuming a byte-based SSE `ReadableStream`. */
export interface ReadSseStreamOptions extends SseParserOptions {
  readonly signal?: AbortSignal
}

/** Format one SSE event frame, validating header fields and splitting multi-line data. */
export function formatSseFrame(input: string | SseFrameInput): string {
  const frame: SseFrameInput = typeof input === 'string' ? { data: input } : input
  const lines: string[] = []

  if (frame.event !== undefined) {
    if (frame.event === '' || frame.event.includes('\r') || frame.event.includes('\n')) {
      throw new TypeError(`Invalid SSE event name: ${JSON.stringify(frame.event)}`)
    }
    lines.push(`event: ${frame.event}`)
  }

  if (frame.id !== undefined) {
    if (frame.id.includes('\r') || frame.id.includes('\n') || frame.id.includes('\0')) {
      throw new TypeError(`Invalid SSE event id: ${JSON.stringify(frame.id)}`)
    }
    lines.push(`id: ${frame.id}`)
  }

  if (frame.retry !== undefined) {
    if (!Number.isSafeInteger(frame.retry) || frame.retry < 0) {
      throw new TypeError(`Invalid SSE retry value: ${String(frame.retry)}`)
    }
    lines.push(`retry: ${frame.retry}`)
  }

  for (const dataLine of frame.data.split(/\r\n|\r|\n/)) {
    lines.push(`data: ${dataLine}`)
  }

  return `${lines.join('\n')}\n\n`
}

/** Format a JSON-serialized value as one SSE event frame. */
export function formatSseJsonFrame(
  value: unknown,
  options?: Omit<SseFrameInput, 'data'>,
): string {
  return formatSseFrame({ ...options, data: JSON.stringify(value) })
}

/** Format one SSE comment frame (commonly used for keepalive heartbeats). */
export function formatSseComment(comment = 'keepalive'): string {
  if (comment.includes('\r') || comment.includes('\n')) {
    throw new TypeError(`Invalid SSE comment: ${JSON.stringify(comment)}`)
  }
  return `: ${comment}\n\n`
}

/**
 * Create an incremental WHATWG SSE parser safe across arbitrary chunk boundaries,
 * including `\r\n` line breaks split between consecutive `push()` calls.
 */
export function createSseParser(
  onEvent: (event: ParsedSseEvent) => void,
  options: SseParserOptions = {},
): SseParser {
  const initialLastEventId = options.initialLastEventId ?? ''
  let started = false
  let pendingCr = false
  let lineBuffer = ''
  let eventType = ''
  let dataLines: string[] = []
  let hasData = false
  let blockRetry: number | undefined
  let lastEventId = initialLastEventId

  const resetBlock = (): void => {
    eventType = ''
    dataLines = []
    hasData = false
    blockRetry = undefined
  }

  const dispatchBlock = (): void => {
    if (!hasData) {
      resetBlock()
      return
    }
    const event: ParsedSseEvent = {
      event: eventType === '' ? 'message' : eventType,
      data: dataLines.join('\n'),
      lastEventId,
      ...(blockRetry === undefined ? {} : { retry: blockRetry }),
    }
    resetBlock()
    onEvent(event)
  }

  const processLine = (line: string): void => {
    if (line === '') {
      dispatchBlock()
      return
    }
    if (line.startsWith(':')) {
      const rawComment = line.slice(1)
      options.onComment?.(rawComment.startsWith(' ') ? rawComment.slice(1) : rawComment)
      return
    }
    const colon = line.indexOf(':')
    const field = colon === -1 ? line : line.slice(0, colon)
    const rawValue = colon === -1 ? '' : line.slice(colon + 1)
    const value = rawValue.startsWith(' ') ? rawValue.slice(1) : rawValue

    switch (field) {
      case 'data':
        dataLines.push(value)
        hasData = true
        break
      case 'event':
        eventType = value
        break
      case 'id':
        if (!value.includes('\0')) lastEventId = value
        break
      case 'retry':
        if (/^\d+$/.test(value)) {
          const parsed = Number(value)
          if (Number.isSafeInteger(parsed)) blockRetry = parsed
        }
        break
      default:
        break
    }
  }

  return {
    push(chunk: string): void {
      if (chunk === '') return
      let index = 0
      if (!started) {
        started = true
        if (chunk.charCodeAt(0) === 0xfeff) index = 1
      }
      if (pendingCr) {
        pendingCr = false
        if (index < chunk.length && chunk.charCodeAt(index) === 0x0a) index += 1
      }

      while (index < chunk.length) {
        const cr = chunk.indexOf('\r', index)
        const lf = chunk.indexOf('\n', index)
        let end = -1
        if (cr !== -1 && (lf === -1 || cr < lf)) end = cr
        else if (lf !== -1) end = lf

        if (end === -1) {
          lineBuffer += chunk.slice(index)
          break
        }

        lineBuffer += chunk.slice(index, end)
        const current = lineBuffer
        lineBuffer = ''
        processLine(current)

        if (chunk.charCodeAt(end) === 0x0d) {
          if (end + 1 < chunk.length) {
            index = chunk.charCodeAt(end + 1) === 0x0a ? end + 2 : end + 1
          } else {
            pendingCr = true
            index = chunk.length
          }
        } else {
          index = end + 1
        }
      }
    },
    finish(): void {
      pendingCr = false
      if (lineBuffer !== '') {
        const current = lineBuffer
        lineBuffer = ''
        processLine(current)
      }
      dispatchBlock()
    },
    reset(): void {
      started = false
      pendingCr = false
      lineBuffer = ''
      lastEventId = initialLastEventId
      resetBlock()
    },
    get lastEventId(): string {
      return lastEventId
    },
  }
}

/**
 * Decode a UTF-8 SSE `ReadableStream<Uint8Array>` until EOF or abort,
 * awaiting async `onEvent` handlers strictly in arrival order.
 */
export async function readSseStream(
  body: ReadableStream<Uint8Array>,
  onEvent: (event: ParsedSseEvent) => void | Promise<void>,
  options: ReadSseStreamOptions = {},
): Promise<void> {
  const { signal, onComment, initialLastEventId } = options
  if (signal?.aborted) {
    signal.throwIfAborted()
  }

  const reader = body.getReader()
  const decoder = new TextDecoder('utf-8')
  const pending: ParsedSseEvent[] = []
  const parser = createSseParser(
    event => { pending.push(event) },
    { onComment, initialLastEventId },
  )

  const onAbort = (): void => {
    void reader.cancel().catch(() => undefined)
  }
  signal?.addEventListener('abort', onAbort, { once: true })

  const drainPending = async (): Promise<void> => {
    while (pending.length > 0) {
      const event = pending.shift()!
      signal?.throwIfAborted()
      await onEvent(event)
    }
  }

  try {
    for (;;) {
      signal?.throwIfAborted()
      const { done, value } = await reader.read()
      if (done) break
      if (value !== undefined && value.byteLength > 0) {
        parser.push(decoder.decode(value, { stream: true }))
        await drainPending()
      }
    }
    const tail = decoder.decode()
    if (tail !== '') parser.push(tail)
    parser.finish()
    await drainPending()
    signal?.throwIfAborted()
  } catch (error) {
    if (signal?.aborted) signal.throwIfAborted()
    throw error
  } finally {
    signal?.removeEventListener('abort', onAbort)
    try {
      reader.releaseLock()
    } catch {
      // Lock may already be released after a cancelled reader.
    }
  }
}
