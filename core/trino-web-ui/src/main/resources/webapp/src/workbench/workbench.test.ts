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
import { describe, expect, test } from 'bun:test'
import { compareCells, isDestructive, qualifiedName, splitStatements, statementAt, toCsv } from './sql'
import { MetadataCache } from './metadataCache'
import { flattenTree, keyOf } from './explorerTree'
import { estimateOf, parsePlan } from './plan'
import { executeStatement, isDirty, useRunStore, useWorkbenchStore } from './store'
import { crc32, toXlsx } from './xlsx'
import {
    applySessionHeaders,
    parseResults,
    QueryFailedError,
    runStatement,
    sessionHeaders,
    Session,
} from './statementClient'

describe('sql', () => {
    test('splits statements ignoring semicolons in literals and comments', () => {
        const sql = 'SELECT \';\' AS a; -- not; here\nSELECT "x;y" /* ; */ FROM t;\n'
        expect(splitStatements(sql).map((s) => s.text)).toEqual([
            "SELECT ';' AS a",
            '-- not; here\nSELECT "x;y" /* ; */ FROM t',
        ])
        expect(splitStatements("SELECT 'it''s; fine'")).toHaveLength(1)
    })

    test('finds the statement at an offset', () => {
        const sql = 'SELECT 1;\nSELECT 2;\n'
        expect(statementAt(sql, 3)?.text).toBe('SELECT 1')
        const second = statementAt(sql, 14)
        expect(second?.text).toBe('SELECT 2')
        expect(sql.slice(second!.start, second!.end)).toBe('SELECT 2')
        expect(statementAt(sql, sql.length)?.text).toBe('SELECT 2')
    })

    test('detects destructive statements', () => {
        expect(isDestructive('  -- cleanup\n/* x */ DROP TABLE t')).toBe(true)
        expect(isDestructive('delete from t')).toBe(true)
        expect(isDestructive('CREATE OR REPLACE TABLE t AS SELECT 1')).toBe(true)
        expect(isDestructive('SELECT * FROM dropped')).toBe(false)
        expect(isDestructive('SHOW CATALOGS')).toBe(false)
        expect(isDestructive('CREATE TABLE t (a int)')).toBe(false)
        // EXPLAIN ANALYZE runs the statement, plain EXPLAIN does not
        expect(isDestructive('EXPLAIN ANALYZE VERBOSE DELETE FROM t')).toBe(true)
        expect(isDestructive('explain analyze insert into t values 1')).toBe(true)
        expect(isDestructive('EXPLAIN ANALYZE SELECT 1')).toBe(false)
        expect(isDestructive('EXPLAIN DELETE FROM t')).toBe(false)
    })

    test('orders result values', () => {
        const sorted = (values: unknown[]) => values.slice().sort(compareCells)
        // decimals and large integers arrive as text
        expect(sorted(['1.5', '1.25', '-5', '-10', '100'])).toEqual(['-10', '-5', '1.25', '1.5', '100'])
        expect(sorted(['12345678901234567891', '12345678901234567890'])).toEqual([
            '12345678901234567890',
            '12345678901234567891',
        ])
        expect(sorted([3, null, 1, undefined, 2]).slice(0, 3)).toEqual([1, 2, 3])
        expect(sorted(['b', 'a10', 'a9'])).toEqual(['a9', 'a10', 'b'])
    })

    test('quotes identifiers and escapes CSV', () => {
        expect(qualifiedName('tpch', 'tiny', 'Line Item')).toBe('tpch.tiny."Line Item"')
        expect(qualifiedName('a"b')).toBe('"a""b"')
        // a reserved keyword is an identifier only when quoted
        expect(qualifiedName('sales', 'order', 'group_id')).toBe('sales."order".group_id')
        expect(
            toCsv(
                ['a', 'b'],
                [
                    [1, 'x,"y"'],
                    [null, { k: 1 }],
                ]
            )
        ).toBe('a,b\r\n1,"x,""y"""\r\n,"{""k"":1}"')
    })
})

describe('metadata cache', () => {
    test('deduplicates, expires, bounds and invalidates', async () => {
        const calls: string[] = []
        let now = 0
        const cache = new MetadataCache(
            async (sql) => {
                calls.push(sql)
                return [['a', 'bigint']]
            },
            2,
            () => now
        )
        cache.ttlMillis = 100
        const [first, second] = await Promise.all([cache.schemas('c'), cache.schemas('c')])
        expect(first).toEqual(['a'])
        expect(second).toBe(first)
        expect(calls).toEqual(['SHOW SCHEMAS FROM c'])

        now = 101
        await cache.schemas('c')
        expect(calls).toHaveLength(2)

        expect(await cache.columns('c', 's', 't')).toEqual([{ name: 'a', type: 'bigint' }])
        await cache.tables('c', 's')
        expect(cache.size).toBe(2)

        cache.invalidate('c', 's')
        expect(cache.size).toBe(0)
    })

    test('saves answers and restores them without asking again', async () => {
        const saved = new Map<string, string>()
        const storage = {
            getItem: (key: string) => saved.get(key) ?? null,
            setItem: (key: string, value: string) => void saved.set(key, value),
        }
        let calls = 0
        const query = async () => {
            calls++
            return [['a']]
        }
        const cache = new MetadataCache(query, 10, () => 0, storage)
        expect(await cache.schemas('c')).toEqual(['a'])
        await cache.tables('c', 'a')
        // the answers of a burst are written together
        expect(saved.size).toBe(0)
        cache.flush()
        expect(Object.keys(JSON.parse(saved.get('trino-workbench-metadata')!))).toEqual(['/c/', '/c/a/'])

        const reloaded = new MetadataCache(query, 10, () => 1e12, storage)
        expect(await reloaded.schemas('c')).toEqual(['a'])
        expect(calls).toBe(2)

        reloaded.invalidate('c')
        reloaded.flush()
        await new MetadataCache(query, 10, () => 0, storage).schemas('c')
        expect(calls).toBe(3)
    })

    test('applies the lifetime when an entry is read, and drops the least recently used entry', async () => {
        let now = 0
        let calls = 0
        const cache = new MetadataCache(
            async () => {
                calls++
                return [['a']]
            },
            2,
            () => now
        )
        await cache.schemas('first')
        now = 1_000_000
        await cache.schemas('first')
        expect(calls).toBe(1)
        // a lifetime set afterwards applies to what is already loaded
        cache.ttlMillis = 100
        await cache.schemas('first')
        expect(calls).toBe(2)

        await cache.schemas('second')
        await cache.schemas('first')
        await cache.schemas('third')
        // "second" was used least recently, so it was dropped, and "first" was kept
        await cache.schemas('first')
        expect(calls).toBe(4)
        await cache.schemas('second')
        expect(calls).toBe(5)
    })

    test('does not keep a refusal for long, and does not save it', async () => {
        const saved = new Map<string, string>()
        const storage = {
            getItem: (key: string) => saved.get(key) ?? null,
            setItem: (key: string, value: string) => void saved.set(key, value),
        }
        let now = 0
        let refuse = true
        const cache = new MetadataCache(
            async () => {
                if (refuse) throw new QueryFailedError({ message: 'warehouse is stopped', errorType: 'EXTERNAL' })
                return [[1]]
            },
            10,
            () => now,
            storage
        )
        expect(await cache.isQueryable('c', 's', 't')).toBe(false)
        cache.flush()
        expect(saved.get('trino-workbench-metadata')).toBe('{}')

        // the cause has passed: the table is checked again after five minutes, although nothing else expires
        refuse = false
        expect(await cache.isQueryable('c', 's', 't')).toBe(false)
        now = 5 * 60_000
        expect(await cache.isQueryable('c', 's', 't')).toBe(true)
        cache.flush()
        expect(saved.get('trino-workbench-metadata')).toContain('/c/s/t/access')
    })

    test('checks whether tables can be queried', async () => {
        let running = 0
        let peak = 0
        const calls: string[] = []
        const cache = new MetadataCache(async (sql) => {
            calls.push(sql)
            peak = Math.max(peak, ++running)
            await new Promise((resolve) => setTimeout(resolve, 1))
            running--
            if (sql.includes('refused')) {
                throw new QueryFailedError({ message: 'not enabled', errorType: 'EXTERNAL', errorName: 'JDBC_ERROR' })
            }
            if (sql.includes('busy')) {
                throw new QueryFailedError({ message: 'queue full', errorType: 'INSUFFICIENT_RESOURCES' })
            }
            return [[1]]
        })
        const names = ['a', 'b', 'c', 'd', 'e', 'f', 'refused']
        const results = await Promise.all(names.map((name) => cache.isQueryable('c', 's', name)))
        expect(results).toEqual([true, true, true, true, true, true, false])
        expect(peak).toBeLessThanOrEqual(4)
        expect(calls[0]).toBe('SELECT 1 FROM c.s.a LIMIT 1')

        // a refusal is remembered, an unknown outcome is asked again
        await cache.isQueryable('c', 's', 'refused')
        expect(calls).toHaveLength(7)
        await expect(cache.isQueryable('c', 's', 'busy')).rejects.toThrow('queue full')
        await expect(cache.isQueryable('c', 's', 'busy')).rejects.toThrow('queue full')
        expect(calls).toHaveLength(9)
    })

    test('does not cache failures', async () => {
        let fail = true
        const cache = new MetadataCache(async () => {
            if (fail) throw new Error('denied')
            return [['x']]
        })
        await expect(cache.catalogs()).rejects.toThrow('denied')
        fail = false
        expect(await cache.catalogs()).toEqual(['x'])
    })
})

describe('statement client', () => {
    const json = (body: object, init: { status?: number; headers?: Record<string, string> } = {}) =>
        new Response(JSON.stringify(body), init)

    test('follows nextUri, propagates session changes and retries polling', async () => {
        const requests: { url: string; method?: string; headers?: Record<string, string> }[] = []
        const responses = [
            json({ id: 'q1', nextUri: 'http://coordinator:8080/v1/statement/queued/q1/s/1' }),
            new Response('', { status: 503 }),
            json(
                { id: 'q1', nextUri: 'http://coordinator:8080/v1/statement/executing/q1/s/2', data: [[1]] },
                { headers: { 'X-Trino-Set-Catalog': 'tpch', 'X-Trino-Set-Session': 'a=b%20c' } }
            ),
            json({ id: 'q1', data: [[2]] }),
        ]
        const fetchFn = (async (url: string, init: { method?: string; headers?: unknown }) => {
            requests.push({ url, method: init.method, headers: init.headers as Record<string, string> })
            return responses.shift()!
        }) as unknown as typeof fetch

        let session: Session = { schema: 'tiny' }
        const rows: unknown[] = []
        for await (const page of runStatement('SELECT 1', session, {
            fetchFn,
            retryDelayMillis: 0,
            onSession: (updated) => (session = updated),
        })) {
            rows.push(...(page.data ?? []))
        }

        expect(rows).toEqual([[1], [2]])
        expect(session).toEqual({ schema: 'tiny', catalog: 'tpch', properties: { a: 'b c' } })
        expect(requests.map((r) => `${r.method} ${r.url}`)).toEqual([
            'POST api/statement',
            'GET /v1/statement/queued/q1/s/1',
            'GET /v1/statement/queued/q1/s/1',
            'GET /v1/statement/executing/q1/s/2',
        ])
        expect(requests[0].headers).toMatchObject({ 'X-Trino-Workbench': 'true', 'X-Trino-Schema': 'tiny' })
    })

    test('repeats a result request that got no response, but not the submission', async () => {
        let failures = 2
        const requests: string[] = []
        const fetchFn = (async (url: string, init: { method?: string }) => {
            requests.push(`${init.method} ${url}`)
            if (init.method === 'POST') return json({ id: 'q1', nextUri: 'http://h/v1/statement/executing/q1/s/1' })
            if (failures-- > 0) throw new TypeError('connection reset')
            return json({ id: 'q1', data: [[1]] })
        }) as unknown as typeof fetch
        const rows: unknown[][] = []
        for await (const page of runStatement('SELECT 1', {}, { fetchFn, retryDelayMillis: 0 })) {
            rows.push(...(page.data ?? []))
        }
        expect(rows).toEqual([[1]])
        expect(requests).toHaveLength(4)

        const refused = (async () => {
            throw new TypeError('connection refused')
        }) as unknown as typeof fetch
        let attempts = 0
        const counting = ((...args: Parameters<typeof fetch>) => (attempts++, refused(...args))) as typeof fetch
        const run = async () => {
            for await (const page of runStatement('SELECT 1', {}, { fetchFn: counting, retryDelayMillis: 0 })) void page
        }
        expect(run()).rejects.toThrow('connection refused')
        expect(attempts).toBe(1)
    })

    test('cancels the query when iteration stops early', async () => {
        const requests: string[] = []
        const fetchFn = (async (url: string, init: { method?: string; headers?: unknown }) => {
            requests.push(`${init.method} ${url}`)
            return json({ id: 'q1', nextUri: 'http://h/v1/statement/executing/q1/s/1', data: [[1]] })
        }) as unknown as typeof fetch
        for await (const page of runStatement('SELECT 1', {}, { fetchFn })) {
            expect(page.id).toBe('q1')
            break
        }
        expect(requests).toEqual(['POST api/statement', 'DELETE /v1/statement/executing/q1/s/1'])
    })

    test('reports HTTP failures', async () => {
        const fetchFn = (async () => new Response('Unauthorized', { status: 401 })) as unknown as typeof fetch
        const run = async () => {
            for await (const page of runStatement('SELECT 1', {}, { fetchFn })) void page
        }
        await expect(run()).rejects.toMatchObject({ status: 401, message: 'Unauthorized' })
    })

    test('encodes session headers and clears session state', () => {
        expect(sessionHeaders({ properties: { a: 'x y' }, transactionId: 't1' })).toMatchObject({
            'X-Trino-Session': 'a=x%20y',
            'X-Trino-Transaction-Id': 't1',
        })
        const session: Session = { properties: { a: '1', b: '2' }, transactionId: 't1' }
        const headers = new Headers({ 'X-Trino-Clear-Session': 'a', 'X-Trino-Clear-Transaction-Id': 'true' })
        expect(applySessionHeaders(session, headers)).toEqual({ properties: { b: '2' } })
        expect(applySessionHeaders(session, new Headers())).toBe(session)
    })

    test('keeps large integers exact', () => {
        const results = parseResults('{"id":"q","data":[[9007199254740993, 42, 1.5]]}')
        expect(results.data).toEqual([['9007199254740993', 42, 1.5]])
    })

    test('parses pages without large integers the same way', () => {
        // 15 digits fit a double exactly, and such a page takes the path without the reviver
        const results = parseResults('{"id":"q","data":[[900719925474099, -42, 1.5, "9007199254740993", null]]}')
        expect(results.data).toEqual([[900719925474099, -42, 1.5, '9007199254740993', null]])
    })
})

describe('metadata', () => {
    test('lists tables with their type, falling back to SHOW TABLES', async () => {
        const calls: string[] = []
        const cache = new MetadataCache(async (sql) => {
            calls.push(sql)
            if (sql.includes('information_schema') && sql.includes('legacy.')) {
                throw new QueryFailedError({ message: 'not supported', errorType: 'USER_ERROR' })
            }
            return sql.startsWith('SHOW TABLES')
                ? [['t1']]
                : [
                      ['orders', 'BASE TABLE'],
                      ['recent', 'VIEW'],
                  ]
        })
        expect(await cache.tables('tpch', "it's")).toEqual([
            { name: 'orders', type: 'BASE TABLE' },
            { name: 'recent', type: 'VIEW' },
        ])
        expect(calls[0]).toContain("FROM tpch.information_schema.tables WHERE table_schema = 'it''s'")
        expect(await cache.tableNames('tpch', "it's")).toEqual(['orders', 'recent'])
        expect(calls).toHaveLength(1)
        expect(await cache.tables('legacy', 's')).toEqual([{ name: 't1', type: '' }])
    })

    test('finds the DDL of tables, views and materialized views', async () => {
        const calls: string[] = []
        const cache = new MetadataCache(async (sql) => {
            calls.push(sql)
            if (sql.startsWith('SHOW CREATE TABLE c.s.mv'))
                throw new QueryFailedError({ message: 'is a materialized view' })
            if (sql.startsWith('SHOW CREATE TABLE c.s.gone')) throw new QueryFailedError({ message: 'does not exist' })
            if (sql.includes('c.s.gone')) throw new QueryFailedError({ message: 'other' })
            return [[`-- ${sql}`]]
        })
        expect(await cache.ddl('c', 's', 't', 'BASE TABLE')).toBe('-- SHOW CREATE TABLE c.s.t')
        expect(await cache.ddl('c', 's', 'v', 'VIEW')).toBe('-- SHOW CREATE VIEW c.s.v')
        expect(await cache.ddl('c', 's', 'mv')).toBe('-- SHOW CREATE MATERIALIZED VIEW c.s.mv')
        await expect(cache.ddl('c', 's', 'gone')).rejects.toThrow('does not exist')
    })
})

describe('explorer tree', () => {
    const nodes = {
        [keyOf([])]: { children: [{ name: 'tpch' }, { name: 'system' }] },
        [keyOf(['tpch'])]: { children: [{ name: 'tiny' }, { name: 'sf1' }] },
        [keyOf(['tpch', 'tiny'])]: {
            children: [
                { name: 'orders', type: 'BASE TABLE' },
                { name: 'secret', type: 'BASE TABLE' },
                { name: 'recent_orders', type: 'VIEW' },
            ],
        },
        [keyOf(['tpch', 'sf1'])]: { loading: true },
        [keyOf(['system'])]: { error: 'Access Denied' },
    }
    const names = (rows: ReturnType<typeof flattenTree>) => rows.map((row) => row.message ?? `${row.depth}:${row.name}`)

    test('lists only expanded levels, with loading and error lines', () => {
        const expanded = { [keyOf(['tpch'])]: true, [keyOf(['tpch', 'sf1'])]: true, [keyOf(['system'])]: true }
        expect(names(flattenTree({ nodes, expanded }))).toEqual([
            '0:tpch',
            '1:tiny',
            '1:sf1',
            'Loading…',
            '0:system',
            'Access Denied',
        ])
        expect(names(flattenTree({ nodes: {}, expanded: {} }))).toEqual(['Loading…'])
    })

    test('filters to matches with their ancestors expanded, and hides refused tables', () => {
        const rows = flattenTree({
            nodes,
            expanded: {},
            filter: 'ORDERS',
            hidden: (path) => path[2] === 'secret',
            note: (path) => (path.length === 2 ? '1 hidden' : undefined),
        })
        expect(names(rows)).toEqual(['0:tpch', '1:tiny', '1 hidden', '2:orders', '2:recent_orders'])
        expect(rows[4].type).toBe('VIEW')
        expect(names(flattenTree({ nodes, expanded: {}, filter: 'nothing' }))).toEqual([
            'No matches in the loaded objects',
        ])
    })
})

describe('plan', () => {
    test('parses stages, their sources and estimates', () => {
        const node = (name: string, children: unknown[] = [], extra = {}) => ({
            id: name,
            name,
            descriptor: {},
            outputs: [],
            details: [],
            estimates: [{ outputRowCount: 'NaN', outputSizeInBytes: 12 }],
            children,
            ...extra,
        })
        const stages = parsePlan(
            JSON.stringify({
                '1': node('TableScan'),
                '0': node('Output', [node('RemoteSource', [], { descriptor: { sourceFragmentIds: '[1, 2]' } })]),
            })
        )
        expect(stages.map((stage) => [stage.id, stage.operators, stage.sources])).toEqual([
            ['0', 2, ['1', '2']],
            ['1', 1, []],
        ])
        expect(estimateOf(stages[0].root, 'outputRowCount')).toBeUndefined()
        expect(estimateOf(stages[0].root, 'outputSizeInBytes')).toBe(12)
    })
})

describe('xlsx', () => {
    test('writes a readable workbook', () => {
        expect(crc32(new TextEncoder().encode('123456789'))).toBe(0xcbf43926)
        const bytes = toXlsx(
            ['id', 'na<me'],
            [
                [1, 'a & b'],
                [null, 12345678901234567890n],
                [true, { k: 'v' }],
            ]
        )
        // entries are stored, so the archive can be read as text
        const text = new TextDecoder().decode(bytes)
        expect(Array.from(bytes.slice(0, 4))).toEqual([0x50, 0x4b, 0x03, 0x04])
        expect(text.split('PK\u0003\u0004')).toHaveLength(6)
        expect(text.split('PK\u0001\u0002')).toHaveLength(6)
        expect(new DataView(bytes.buffer).getUint16(bytes.length - 12, true)).toBe(5)
        expect(text).toContain('<row><c t="inlineStr"><is><t xml:space="preserve">id</t></is></c>')
        expect(text).toContain('na&lt;me')
        expect(text).toContain(
            '<row><c><v>1</v></c><c t="inlineStr"><is><t xml:space="preserve">a &amp; b</t></is></c></row>'
        )
        expect(text).toContain(
            '<row><c/><c t="inlineStr"><is><t xml:space="preserve">12345678901234567890</t></is></c></row>'
        )
        expect(text).toContain('<c t="b"><v>1</v></c>')
    })
})

describe('store', () => {
    test('duplicates tabs, tracks unsaved text, favorites and recent tables', () => {
        const store = () => useWorkbenchStore.getState()
        const tab = store().openTab({ name: 'Q', sql: 'SELECT 1', session: { catalog: 'tpch' } })
        expect(isDirty(tab, store().saved)).toBe(true)
        store().saveQuery(tab.id, 'Saved')
        const savedTab = store().tabs.find((item) => item.id === tab.id)!
        expect(isDirty(savedTab, store().saved)).toBe(false)
        expect(isDirty({ ...savedTab, sql: 'SELECT 2' }, store().saved)).toBe(true)

        store().duplicateTab(tab.id)
        const copy = store().tabs[store().tabs.length - 1]
        expect([copy.name, copy.sql, copy.session.catalog, copy.savedId]).toEqual([
            'Saved copy',
            'SELECT 1',
            'tpch',
            undefined,
        ])
        store().closeOtherTabs(copy.id)
        expect(store().tabs.map((item) => item.id)).toEqual([copy.id])

        store().toggleFavorite(['c', 's', 't'])
        store().toggleFavorite(['c', 's', 'u'])
        store().toggleFavorite(['c', 's', 't'])
        expect(store().favorites).toEqual([['c', 's', 'u']])
        for (let i = 0; i < 12; i++) store().addRecent(['c', 's', `t${i}`])
        store().addRecent(['c', 's', 't5'])
        expect(store().recents).toHaveLength(10)
        expect(store().recents[0]).toEqual(['c', 's', 't5'])

        store().addHistory({ sql: 'SELECT 1', startedAt: 0, elapsedMillis: 1, status: 'finished', rows: 1 })
        store().removeHistory(store().history[0].id)
        expect(store().history).toHaveLength(0)
    })

    test('keeps no result for a tab that is closed while its query runs', async () => {
        const store = () => useWorkbenchStore.getState()
        const original = globalThis.fetch
        // a request that only ends when it is aborted
        globalThis.fetch = ((_url: string, init: { signal: AbortSignal }) =>
            new Promise((_resolve, reject) =>
                init.signal.addEventListener('abort', () => reject(new DOMException('aborted', 'AbortError')))
            )) as unknown as typeof fetch
        try {
            const tab = store().openTab()
            const finished = executeStatement(tab.id, 'SELECT 1', { lineNumber: 1, column: 1 })
            expect(useRunStore.getState().runs[tab.id].status).toBe('running')
            store().closeTab(tab.id)
            await finished
            expect(useRunStore.getState().runs[tab.id]).toBeUndefined()
        } finally {
            globalThis.fetch = original
        }
    })

    test('gives another user a clean state', () => {
        const store = () => useWorkbenchStore.getState()
        store().claim('alice')
        const tab = store().openTab({ sql: 'SELECT secret' })
        store().saveQuery(tab.id, 'Mine')
        store().addHistory({ sql: 'SELECT secret', startedAt: 0, elapsedMillis: 1, status: 'finished', rows: 1 })
        store().addRecent(['c', 's', 't'])
        useRunStore.getState().setRun(tab.id, {
            status: 'finished',
            sql: 'SELECT secret',
            origin: { lineNumber: 1, column: 1 },
            rows: [['secret']],
            rowCount: 1,
            bytes: 1,
            warnings: [],
            startedAt: 0,
        })

        // the same user keeps everything
        const saved = store().saved.length
        store().claim('alice')
        expect(store().saved).toHaveLength(saved)

        store().claim('bob')
        expect(store().owner).toBe('bob')
        expect(store().tabs.map((item) => item.sql)).toEqual([''])
        expect([store().saved, store().history, store().recents, store().favorites]).toEqual([[], [], [], []])
        expect(useRunStore.getState().runs).toEqual({})
    })
})
