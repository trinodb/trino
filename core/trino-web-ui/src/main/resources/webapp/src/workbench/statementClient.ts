/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
export interface Column {
    name: string
    type: string
}

export interface StatementStats {
    state: string
    queued: boolean
    scheduled: boolean
    progressPercentage?: number
    nodes: number
    totalSplits: number
    queuedSplits: number
    runningSplits: number
    completedSplits: number
    cpuTimeMillis: number
    wallTimeMillis: number
    queuedTimeMillis: number
    elapsedTimeMillis: number
    processedRows: number
    processedBytes: number
    physicalInputBytes: number
    physicalWrittenBytes: number
    peakMemoryBytes: number
    spilledBytes: number
    planningTimeMillis?: number
    analysisTimeMillis?: number
    // time the connectors spent reading from their sources
    physicalInputTimeMillis?: number
    internalNetworkInputBytes?: number
}

export interface StatementError {
    message: string
    errorCode?: number
    errorName?: string
    errorType?: string
    errorLocation?: { lineNumber: number; columnNumber: number }
    failureInfo?: { type?: string; message?: string; stack?: string[] }
}

export interface StatementWarning {
    warningCode?: { code: number; name: string }
    message: string
}

export interface QueryResults {
    id: string
    infoUri?: string
    nextUri?: string
    columns?: Column[]
    data?: unknown[][]
    stats?: StatementStats
    error?: StatementError
    warnings?: StatementWarning[]
    updateType?: string
    updateCount?: number
}

export interface Page extends QueryResults {
    // size of the response body, used to bound the memory held by results
    bytes: number
}

/** Client session state, updated from the session changes the server reports. */
export interface Session {
    catalog?: string
    schema?: string
    path?: string
    properties?: Record<string, string>
    roles?: Record<string, string>
    preparedStatements?: Record<string, string>
    transactionId?: string
}

export interface RunOptions {
    signal?: AbortSignal
    onSession?: (session: Session) => void
    fetchFn?: typeof fetch
    retryDelayMillis?: number
}

export const STATEMENT_PATH = 'api/statement'
const SOURCE = 'trino-web-ui-workbench'
const MAX_ATTEMPTS = 5
const RETRYABLE = [502, 503, 504]

const encodeMap = (map?: Record<string, string>) =>
    Object.entries(map ?? {})
        .map(([key, value]) => `${key}=${encodeURIComponent(value)}`)
        .join(',')

export function sessionHeaders(session: Session): Record<string, string> {
    const headers: Record<string, string> = {
        // required by the server as protection against cross-site request forgery
        'X-Trino-Workbench': 'true',
        'X-Trino-Source': SOURCE,
    }
    const set = (name: string, value?: string) => {
        if (value) headers[name] = value
    }
    set('X-Trino-Catalog', session.catalog)
    set('X-Trino-Schema', session.schema)
    set('X-Trino-Path', session.path)
    set('X-Trino-Session', encodeMap(session.properties))
    set('X-Trino-Role', encodeMap(session.roles))
    set('X-Trino-Prepared-Statement', encodeMap(session.preparedStatements))
    set('X-Trino-Transaction-Id', session.transactionId)
    return headers
}

const decodePairs = (header: string | null): [string, string][] =>
    (header ?? '')
        .split(',')
        .map((item) => item.trim())
        .filter(Boolean)
        .map((item) => {
            const index = item.indexOf('=')
            return [item.slice(0, index), decodeURIComponent(item.slice(index + 1))]
        })

const names = (header: string | null) =>
    (header ?? '')
        .split(',')
        .map((item) => item.trim())
        .filter(Boolean)

/** Applies the session changes carried by response headers; returns the same object when nothing changed. */
export function applySessionHeaders(session: Session, headers: Headers): Session {
    const next: Session = { ...session }
    let changed = false
    const get = (name: string) => headers.get(name)
    const merge = (field: 'properties' | 'roles' | 'preparedStatements', added: string, removed?: string) => {
        const pairs = decodePairs(get(added))
        const dropped = removed ? names(get(removed)) : []
        if (!pairs.length && !dropped.length) return
        const map = { ...next[field] }
        pairs.forEach(([key, value]) => (map[key] = value))
        dropped.forEach((key) => delete map[key])
        next[field] = map
        changed = true
    }
    const assign = (field: 'catalog' | 'schema' | 'path' | 'transactionId', name: string) => {
        const value = get(name)
        if (value) {
            next[field] = value
            changed = true
        }
    }
    assign('catalog', 'X-Trino-Set-Catalog')
    assign('schema', 'X-Trino-Set-Schema')
    assign('path', 'X-Trino-Set-Path')
    assign('transactionId', 'X-Trino-Started-Transaction-Id')
    merge('properties', 'X-Trino-Set-Session', 'X-Trino-Clear-Session')
    merge('roles', 'X-Trino-Set-Role')
    merge('preparedStatements', 'X-Trino-Added-Prepare', 'X-Trino-Deallocated-Prepare')
    if (get('X-Trino-Clear-Transaction-Id')) {
        delete next.transactionId
        changed = true
    }
    return changed ? next : session
}

interface ReviverContext {
    source?: string
}

/**
 * Parses a protocol response keeping integers beyond the double precision range
 * (for example large bigint values) as strings instead of silently rounding them.
 */
export function parseResults(text: string): QueryResults {
    const reviver = (_key: string, value: unknown, context?: ReviverContext) =>
        typeof value === 'number' && !Number.isSafeInteger(value) && context?.source && /^-?\d+$/.test(context.source)
            ? context.source
            : value
    // The reviver is called for every value, which makes parsing about 15 times slower. An integer
    // beyond the double precision range has at least 16 digits, so most pages do not need it.
    return /\d{16}/.test(text)
        ? JSON.parse(text, reviver as (key: string, value: unknown) => unknown)
        : JSON.parse(text)
}

/** The server returns absolute URIs; keep only the path so requests stay same-origin behind proxies. */
export function toRequestPath(uri: string): string {
    const url = new URL(uri, 'http://localhost')
    return url.pathname + url.search
}

interface StatementRequest {
    method: 'GET' | 'POST'
    headers?: Record<string, string>
    body?: string
}

const sleep = (millis: number) => new Promise((resolve) => setTimeout(resolve, millis))

export class StatementHttpError extends Error {
    constructor(
        readonly status: number,
        message: string
    ) {
        super(message)
    }
}

/**
 * Runs a statement with the Trino client protocol and yields each response as it
 * arrives, so callers can process results incrementally. Ending the iteration
 * early (break, return or abort) cancels the query on the server.
 */
export async function* runStatement(sql: string, session: Session, options: RunOptions = {}): AsyncGenerator<Page> {
    const { signal, onSession, fetchFn = fetch, retryDelayMillis = 100 } = options
    let current = session
    let nextUri: string | undefined

    const request = async (url: string, init: StatementRequest): Promise<Page> => {
        for (let attempt = 1; ; attempt++) {
            // only polling is safe to repeat; a repeated submission could run the statement twice
            const repeatable = init.method === 'GET' && attempt < MAX_ATTEMPTS
            let response: Response
            try {
                response = await fetchFn(url, { ...init, signal, credentials: 'same-origin' })
            } catch (error) {
                // no response at all, for example a connection reset: the query is still running on the server
                if (!repeatable || signal?.aborted) throw error
                await sleep(retryDelayMillis * 2 ** (attempt - 1))
                continue
            }
            if (RETRYABLE.includes(response.status) && repeatable) {
                await sleep(retryDelayMillis * 2 ** (attempt - 1))
                continue
            }
            const text = await response.text()
            if (!response.ok) {
                throw new StatementHttpError(response.status, text.trim() || `HTTP ${response.status}`)
            }
            const updated = applySessionHeaders(current, response.headers)
            if (updated !== current) {
                current = updated
                onSession?.(current)
            }
            return { ...parseResults(text), bytes: text.length }
        }
    }

    try {
        let page = await request(STATEMENT_PATH, { method: 'POST', headers: sessionHeaders(current), body: sql })
        nextUri = page.nextUri
        yield page
        while (nextUri) {
            page = await request(toRequestPath(nextUri), { method: 'GET' })
            nextUri = page.nextUri
            yield page
        }
    } finally {
        if (nextUri) {
            // the query is still running on the server: cancel it and release its resources
            fetchFn(toRequestPath(nextUri), { method: 'DELETE', credentials: 'same-origin', keepalive: true }).catch(
                () => {}
            )
        }
    }
}

/** The server ran the statement and reported that it failed. */
export class QueryFailedError extends Error {
    constructor(readonly error: StatementError) {
        super(error.message)
    }
}

/** Runs a statement and collects all rows. Only for small, bounded results such as metadata. */
export async function queryAll(sql: string, session: Session = {}, options: RunOptions = {}): Promise<unknown[][]> {
    const rows: unknown[][] = []
    for await (const page of runStatement(sql, session, options)) {
        if (page.error) {
            throw new QueryFailedError(page.error)
        }
        if (page.data) {
            for (const row of page.data) rows.push(row)
        }
    }
    return rows
}
