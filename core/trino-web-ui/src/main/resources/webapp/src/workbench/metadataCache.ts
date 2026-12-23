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
import { queryAll, QueryFailedError } from './statementClient'
import { qualifiedName } from './sql'

export interface ColumnInfo {
    name: string
    type: string
}

export interface TableInfo {
    name: string
    // BASE TABLE or VIEW as reported by information_schema, or empty when unknown
    type: string
}

interface Entry {
    promise: Promise<unknown>
    expires: number
}

const PROBE_CONCURRENCY = 4
const PROBE_TIMEOUT_MILLIS = 30_000
// failures that say the statement itself cannot work, as opposed to the cluster being busy or broken
const DEFINITIVE_ERROR_TYPES = ['USER_ERROR', 'EXTERNAL']

/**
 * Bounded cache of metadata lookups with expiration. Promises are cached, so
 * concurrent lookups of the same key share a single request.
 */
export class MetadataCache {
    private readonly entries = new Map<string, Entry>()

    constructor(
        private readonly query: (sql: string, signal?: AbortSignal) => Promise<unknown[][]> = (sql, signal) =>
            queryAll(sql, {}, { signal }),
        private readonly maxEntries = 2000,
        private readonly now: () => number = Date.now
    ) {}

    ttlMillis = 5 * 60_000

    private load<T>(key: string, loader: () => Promise<T>): Promise<T> {
        const cached = this.entries.get(key)
        if (cached && cached.expires > this.now()) {
            return cached.promise as Promise<T>
        }
        const promise = loader()
        this.entries.delete(key)
        this.entries.set(key, { promise, expires: this.now() + this.ttlMillis })
        // a Map iterates in insertion order, so the first key is the oldest entry
        while (this.entries.size > this.maxEntries) {
            this.entries.delete(this.entries.keys().next().value as string)
        }
        promise.catch(() => {
            if (this.entries.get(key)?.promise === promise) this.entries.delete(key)
        })
        return promise
    }

    private names(key: string, sql: string): Promise<string[]> {
        return this.load(key, async () => (await this.query(sql)).map((row) => String(row[0])))
    }

    catalogs(): Promise<string[]> {
        return this.names('/', 'SHOW CATALOGS')
    }

    schemas(catalog: string): Promise<string[]> {
        return this.names(`/${catalog}/`, `SHOW SCHEMAS FROM ${qualifiedName(catalog)}`)
    }

    tables(catalog: string, schema: string): Promise<TableInfo[]> {
        return this.load(`/${catalog}/${schema}/`, async () => {
            try {
                const rows = await this.query(
                    `SELECT table_name, table_type FROM ${qualifiedName(catalog)}.information_schema.tables ` +
                        `WHERE table_schema = '${schema.replace(/'/g, "''")}' ORDER BY 1`
                )
                return rows.map((row) => ({ name: String(row[0]), type: String(row[1] ?? '') }))
            } catch (error) {
                if (!(error instanceof QueryFailedError)) throw error
                // a catalog that cannot answer through information_schema can still list its tables
                const rows = await this.query(`SHOW TABLES FROM ${qualifiedName(catalog, schema)}`)
                return rows.map((row) => ({ name: String(row[0]), type: '' }))
            }
        })
    }

    async tableNames(catalog: string, schema: string): Promise<string[]> {
        return (await this.tables(catalog, schema)).map((table) => table.name)
    }

    /** The statement that creates the table or view. Not cached, as it is rarely asked for twice. */
    async ddl(catalog: string, schema: string, table: string, type = ''): Promise<string> {
        const name = qualifiedName(catalog, schema, table)
        const show = async (kind: string) => String((await this.query(`SHOW CREATE ${kind} ${name}`))[0]?.[0] ?? '')
        if (type === 'VIEW') return show('VIEW')
        try {
            return await show('TABLE')
        } catch (error) {
            // information_schema reports materialized views as tables
            return show('MATERIALIZED VIEW')
                .catch(() => show('VIEW'))
                .catch(() => Promise.reject(error))
        }
    }

    columns(catalog: string, schema: string, table: string): Promise<ColumnInfo[]> {
        return this.load(`/${catalog}/${schema}/${table}/`, async () =>
            (await this.query(`DESCRIBE ${qualifiedName(catalog, schema, table)}`)).map((row) => ({
                name: String(row[0]),
                type: String(row[1]),
            }))
        )
    }

    private probes = new AbortController()
    private activeProbes = 0
    private readonly waitingProbes: (() => void)[] = []

    /**
     * Whether the table can actually be read, found out by reading one row. Listing a table
     * does not mean it is readable: the data source may refuse it only when it is queried.
     * Resolves to false when the statement is refused, and rejects (uncached) when the answer
     * is unknown, for example on a timeout or when the cluster is overloaded.
     */
    isQueryable(catalog: string, schema: string, table: string): Promise<boolean> {
        const signal = this.probes.signal
        return this.load(`/${catalog}/${schema}/${table}/access`, async () => {
            // probes share a few slots, so expanding a large schema does not flood the cluster
            if (this.activeProbes >= PROBE_CONCURRENCY) {
                await new Promise<void>((resolve) => this.waitingProbes.push(resolve))
            } else {
                this.activeProbes++
            }
            try {
                signal.throwIfAborted()
                const timeout = AbortSignal.any([signal, AbortSignal.timeout(PROBE_TIMEOUT_MILLIS)])
                await this.query(`SELECT 1 FROM ${qualifiedName(catalog, schema, table)} LIMIT 1`, timeout)
                return true
            } catch (error) {
                if (
                    error instanceof QueryFailedError &&
                    DEFINITIVE_ERROR_TYPES.includes(error.error.errorType ?? '') &&
                    error.error.errorName !== 'USER_CANCELED'
                ) {
                    return false
                }
                throw error
            } finally {
                // hand the slot to the next waiting probe, or free it
                const next = this.waitingProbes.shift()
                if (next) next()
                else this.activeProbes--
            }
        })
    }

    /** Drops everything at or below the path, or the whole cache when no path is given. */
    invalidate(...path: string[]): void {
        if (path.length === 0) {
            // probes still queued for the dropped entries are abandoned instead of run
            this.probes.abort()
            this.probes = new AbortController()
        }
        const prefix = '/' + path.map((part) => part + '/').join('')
        for (const key of [...this.entries.keys()]) {
            if (key.startsWith(prefix)) this.entries.delete(key)
        }
    }

    get size(): number {
        return this.entries.size
    }
}

export const metadataCache = new MetadataCache()
