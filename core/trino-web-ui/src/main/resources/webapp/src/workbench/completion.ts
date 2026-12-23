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
import type * as Monaco from 'monaco-editor'
import { metadataCache } from './metadataCache'
import { Session } from './statementClient'

const KEYWORDS = (
    'SELECT FROM WHERE GROUP BY HAVING ORDER LIMIT OFFSET FETCH FIRST ROWS ONLY WITH AS JOIN INNER LEFT RIGHT FULL ' +
    'OUTER CROSS ON USING UNION INTERSECT EXCEPT ALL DISTINCT AND OR NOT IN IS NULL LIKE BETWEEN EXISTS CASE WHEN ' +
    'THEN ELSE END CAST TRY_CAST ASC DESC NULLS LAST INSERT INTO VALUES UPDATE SET DELETE MERGE CREATE TABLE VIEW ' +
    'MATERIALIZED SCHEMA DROP ALTER SHOW CATALOGS SCHEMAS TABLES COLUMNS FUNCTIONS SESSION DESCRIBE EXPLAIN ANALYZE ' +
    'USE PREPARE EXECUTE DEALLOCATE START TRANSACTION COMMIT ROLLBACK OVER PARTITION ROWS RANGE UNNEST LATERAL ' +
    'TABLESAMPLE COUNT SUM AVG MIN MAX COALESCE NULLIF DATE TIME TIMESTAMP INTERVAL TRUE FALSE'
).split(' ')

const NOT_AN_ALIAS = new Set(
    'where join inner left right full cross on using group order limit having union intersect except natural'.split(' ')
)

const IDENTIFIER = '(?:[\\w$]+|"[^"]+")'
const QUALIFIER = new RegExp(`(${IDENTIFIER}(?:\\.${IDENTIFIER})*)\\.$`)
const TABLE_REFERENCE = new RegExp(
    `\\b(?:from|join)\\s+(${IDENTIFIER}(?:\\.${IDENTIFIER}){0,2})(?:\\s+(?:as\\s+)?([\\w$]+))?`,
    'gi'
)
const MAX_REFERENCED_TABLES = 5
const DELAY_MILLIS = 150

// ponytail: a dot inside a quoted identifier is treated as a separator; parse properly if that matters
const splitName = (name: string) => name.split('.').map((part) => part.replace(/^"|"$/g, '').toLowerCase())

interface TableReference {
    path: [string, string, string]
    alias?: string
}

function referencedTables(text: string, session: Session): TableReference[] {
    const references: TableReference[] = []
    for (const match of text.matchAll(TABLE_REFERENCE)) {
        const parts = splitName(match[1])
        const full = [session.catalog, session.schema, ...parts].slice(-3)
        if (full.length === 3 && full.every(Boolean)) {
            const alias = match[2]?.toLowerCase()
            references.push({
                path: full as [string, string, string],
                alias: alias && !NOT_AN_ALIAS.has(alias) ? alias : undefined,
            })
        }
        if (references.length === MAX_REFERENCED_TABLES) break
    }
    return references
}

/**
 * Registers SQL completion backed by the metadata cache. Lookups go through the cache,
 * so typing never issues more than one request per catalog, schema or table.
 */
export function registerCompletion(monaco: typeof Monaco, getSession: () => Session): Monaco.IDisposable {
    const { CompletionItemKind } = monaco.languages
    return monaco.languages.registerCompletionItemProvider('sql', {
        triggerCharacters: ['.'],
        async provideCompletionItems(model, position, _context, token) {
            await new Promise((resolve) => setTimeout(resolve, DELAY_MILLIS))
            if (token.isCancellationRequested) {
                return { suggestions: [] }
            }

            const word = model.getWordUntilPosition(position)
            const range = {
                startLineNumber: position.lineNumber,
                endLineNumber: position.lineNumber,
                startColumn: word.startColumn,
                endColumn: word.endColumn,
            }
            const prefix = model.getValueInRange({ ...range, startColumn: 1, endColumn: word.startColumn })
            const qualifier = QUALIFIER.exec(prefix)?.[1]
            const session = getSession()
            const suggestions: Monaco.languages.CompletionItem[] = []
            const add = (labels: string[], kind: Monaco.languages.CompletionItemKind, detail: string, rank: string) =>
                labels.forEach((label) =>
                    suggestions.push({ label, kind, detail, range, insertText: label, sortText: rank + label })
                )
            // each lookup fails on its own: a table that is still being typed, or metadata the
            // user cannot read, must not suppress the other suggestions
            const optional = <T>(lookup: Promise<T[]>): Promise<T[]> => lookup.catch(() => [])
            const addColumns = async (path: [string, string, string]) => {
                // a name that is still being typed is checked against the cached table list,
                // so it never reaches the cluster as a failing DESCRIBE statement
                if (!(await optional(metadataCache.tableNames(path[0], path[1]))).includes(path[2])) {
                    return
                }
                const columns = await optional(metadataCache.columns(...path))
                columns.forEach((column) =>
                    suggestions.push({
                        label: column.name,
                        kind: CompletionItemKind.Field,
                        detail: `${column.type} · ${path[2]}`,
                        range,
                        insertText: column.name,
                        sortText: '0' + column.name,
                    })
                )
            }

            const references = referencedTables(model.getValue(), session)
            if (qualifier) {
                const parts = splitName(qualifier)
                if (parts.length === 3) {
                    await addColumns(parts as [string, string, string])
                } else if (parts.length === 2) {
                    add(
                        await optional(metadataCache.tableNames(parts[0], parts[1])),
                        CompletionItemKind.Struct,
                        'table',
                        '1'
                    )
                } else {
                    const [name] = parts
                    const reference = references.find((item) => item.alias === name || item.path[2] === name)
                    if (reference) {
                        await addColumns(reference.path)
                    } else if ((await optional(metadataCache.catalogs())).includes(name)) {
                        add(await optional(metadataCache.schemas(name)), CompletionItemKind.Module, 'schema', '1')
                    } else if (session.catalog) {
                        add(
                            await optional(metadataCache.tableNames(session.catalog, name)),
                            CompletionItemKind.Struct,
                            'table',
                            '1'
                        )
                    }
                }
            } else {
                add(KEYWORDS, CompletionItemKind.Keyword, 'keyword', '4')
                await Promise.all(references.map((reference) => addColumns(reference.path)))
                if (session.catalog && session.schema) {
                    const tables = await optional(metadataCache.tableNames(session.catalog, session.schema))
                    add(tables, CompletionItemKind.Struct, 'table', '1')
                }
                if (session.catalog) {
                    add(
                        await optional(metadataCache.schemas(session.catalog)),
                        CompletionItemKind.Module,
                        'schema',
                        '2'
                    )
                }
                add(await optional(metadataCache.catalogs()), CompletionItemKind.Module, 'catalog', '3')
            }
            return { suggestions }
        },
    })
}
