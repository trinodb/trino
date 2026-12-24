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
export interface SqlStatement {
    text: string
    // zero-based offset of the statement in the source text
    start: number
    end: number
}

/**
 * Splits SQL text into statements on semicolons, ignoring semicolons inside
 * string literals, quoted identifiers and comments.
 */
export function splitStatements(sql: string): SqlStatement[] {
    const statements: SqlStatement[] = []
    let start = 0
    let i = 0
    const push = (end: number) => {
        const raw = sql.slice(start, end)
        const leading = raw.length - raw.trimStart().length
        const text = raw.trim()
        if (text) {
            statements.push({ text, start: start + leading, end: start + leading + text.length })
        }
        start = end + 1
    }
    while (i < sql.length) {
        const c = sql[i]
        const next = sql[i + 1]
        if (c === "'" || c === '"') {
            // a doubled quote is an escaped quote, which re-enters the literal right away
            i++
            while (i < sql.length && sql[i] !== c) i++
        } else if (c === '-' && next === '-') {
            while (i < sql.length && sql[i] !== '\n') i++
        } else if (c === '/' && next === '*') {
            const close = sql.indexOf('*/', i + 2)
            i = close === -1 ? sql.length : close + 1
        } else if (c === ';') {
            push(i)
        }
        i++
    }
    push(sql.length)
    return statements
}

/** Returns the statement containing the offset, or the nearest preceding one. */
export function statementAt(sql: string, offset: number): SqlStatement | undefined {
    const statements = splitStatements(sql)
    return statements.find((s) => offset <= s.end) ?? statements[statements.length - 1]
}

export function stripLeadingComments(sql: string): string {
    let text = sql.trimStart()
    for (;;) {
        if (text.startsWith('--')) {
            const newline = text.indexOf('\n')
            text = newline === -1 ? '' : text.slice(newline + 1).trimStart()
        } else if (text.startsWith('/*')) {
            const close = text.indexOf('*/')
            text = close === -1 ? '' : text.slice(close + 2).trimStart()
        } else {
            return text
        }
    }
}

const DESTRUCTIVE = /^(drop|delete|truncate|alter|update|merge|insert|create\s+or\s+replace|grant|revoke|deny|call)\b/i

/**
 * Whether the statement changes data, metadata or privileges. This only drives a
 * confirmation prompt; authorization is always enforced by the server.
 */
export function isDestructive(sql: string): boolean {
    // EXPLAIN ANALYZE runs the statement it explains
    return DESTRUCTIVE.test(stripLeadingComments(sql).replace(/^explain\s+analyze(\s+verbose)?\s+/i, ''))
}

// The reserved keywords of docs/src/main/sphinx/language/reserved.md. They are identifiers only when quoted.
const RESERVED = new Set(
    (
        'alter and as auto between by case cast constraint create cross cube current_catalog current_date current_path ' +
        'current_role current_schema current_time current_timestamp current_user deallocate delete describe distinct ' +
        'drop else end escape except exists extract false for from full group grouping having in inner insert ' +
        'intersect into is join json_array json_exists json_object json_query json_serialize json_table json_value ' +
        'left like listagg localtime localtimestamp natural normalize not null on or order outer overlaps prepare ' +
        'recursive right rollup select skip table then trim true uescape union unnest using values when where with'
    ).split(' ')
)

export function quoteIdentifier(name: string): string {
    return /^[a-z_][a-z0-9_]*$/.test(name) && !RESERVED.has(name) ? name : `"${name.replace(/"/g, '""')}"`
}

export function qualifiedName(...parts: string[]): string {
    return parts.map(quoteIdentifier).join('.')
}

function csvCell(value: unknown): string {
    if (value === null || value === undefined) return ''
    const text = typeof value === 'object' ? JSON.stringify(value) : String(value)
    return /[",\r\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text
}

export function toCsv(columns: string[], rows: unknown[][]): string {
    return [columns, ...rows].map((row) => row.map(csvCell).join(',')).join('\r\n')
}

export const rowsText = (count: number) => `${count.toLocaleString()} ${count === 1 ? 'row' : 'rows'}`

const COLLATOR = new Intl.Collator(undefined, { numeric: true })
// Trino sends decimals, and integers too large for a JavaScript number, as text
const NUMERIC_TEXT = /^-?\d+(\.\d+)?$/

/** Orders two result values for sorting. Nulls sort last. */
export function compareCells(left: unknown, right: unknown): number {
    if (left === right) return 0
    if (left === null || left === undefined) return 1
    if (right === null || right === undefined) return -1
    if (typeof left === 'number' && typeof right === 'number') return left - right
    if (typeof left === 'string' && typeof right === 'string' && NUMERIC_TEXT.test(left) && NUMERIC_TEXT.test(right)) {
        const difference = Number(left) - Number(right)
        // values that differ only beyond the precision of a number are ordered as text
        if (difference !== 0) return difference
    }
    return COLLATOR.compare(cellText(left), cellText(right))
}

export function cellText(value: unknown): string {
    if (value === null || value === undefined) return 'NULL'
    return typeof value === 'object' ? JSON.stringify(value) : String(value)
}
