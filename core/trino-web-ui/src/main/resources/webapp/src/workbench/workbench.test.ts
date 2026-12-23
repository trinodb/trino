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
import { isDestructive, qualifiedName, splitStatements, statementAt, toCsv } from './sql'
import { MetadataCache } from './metadataCache'
import { applySessionHeaders, parseResults, runStatement, sessionHeaders, Session } from './statementClient'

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
    })

    test('quotes identifiers and escapes CSV', () => {
        expect(qualifiedName('tpch', 'tiny', 'Line Item')).toBe('tpch.tiny."Line Item"')
        expect(qualifiedName('a"b')).toBe('"a""b"')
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
})
