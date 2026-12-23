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
import { queryAll } from './statementClient'
import { qualifiedName } from './sql'

export interface ColumnInfo {
    name: string
    type: string
}

interface Entry {
    promise: Promise<unknown>
    expires: number
}

/**
 * Bounded cache of metadata lookups with expiration. Promises are cached, so
 * concurrent lookups of the same key share a single request.
 */
export class MetadataCache {
    private readonly entries = new Map<string, Entry>()

    constructor(
        private readonly query: (sql: string) => Promise<unknown[][]> = (sql) => queryAll(sql),
        private readonly maxEntries = 500,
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

    tables(catalog: string, schema: string): Promise<string[]> {
        return this.names(`/${catalog}/${schema}/`, `SHOW TABLES FROM ${qualifiedName(catalog, schema)}`)
    }

    columns(catalog: string, schema: string, table: string): Promise<ColumnInfo[]> {
        return this.load(`/${catalog}/${schema}/${table}/`, async () =>
            (await this.query(`DESCRIBE ${qualifiedName(catalog, schema, table)}`)).map((row) => ({
                name: String(row[0]),
                type: String(row[1]),
            }))
        )
    }

    /** Drops everything at or below the path, or the whole cache when no path is given. */
    invalidate(...path: string[]): void {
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
