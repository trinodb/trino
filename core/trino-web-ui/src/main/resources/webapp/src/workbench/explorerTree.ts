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
export interface TreeChild {
    name: string
    // the table type of a table, or the data type of a column
    type?: string
}

export interface NodeState {
    children?: TreeChild[]
    loading?: boolean
    error?: string
}

export interface TreeRow {
    key: string
    // catalog, schema, table, column
    path: string[]
    depth: number
    name: string
    type?: string
    expanded: boolean
    // set on rows that are not objects: loading, error, empty and note lines
    message?: string
    error?: boolean
}

export const LEVELS = ['catalog', 'schema', 'table', 'column'] as const

export const keyOf = (path: string[]) => JSON.stringify(path)

interface FlattenOptions {
    nodes: Record<string, NodeState>
    expanded: Record<string, boolean>
    filter?: string
    // objects left out of the tree, for example tables that cannot be queried
    hidden?: (path: string[]) => boolean
    // an extra line shown first under an expanded node
    note?: (path: string[]) => string | undefined
}

/**
 * Turns the loaded part of the catalog tree into the list of rows to display. With a filter,
 * only objects whose name matches, their ancestors and their descendants are listed, and
 * ancestors of a match are shown expanded.
 */
export function flattenTree({ nodes, expanded, filter = '', hidden, note }: FlattenOptions): TreeRow[] {
    const text = filter.trim().toLowerCase()
    const rows: TreeRow[] = []

    const visible = (path: string[]) => (nodes[keyOf(path)]?.children ?? []).filter((c) => !hidden?.([...path, c.name]))
    const selfMatches = (path: string[]) => path[path.length - 1].toLowerCase().includes(text)
    const descendantMatches = (path: string[]): boolean =>
        visible(path).some((child) => selfMatches([...path, child.name]) || descendantMatches([...path, child.name]))

    const visit = (path: string[], depth: number, all: boolean) => {
        const key = keyOf(path)
        const node = nodes[key]
        const message = (suffix: string, value: string, error = false) =>
            rows.push({ key: key + suffix, path, depth, name: '', expanded: false, message: value, error })
        const noteText = path.length > 0 && note?.(path)
        if (noteText) message('#note', noteText)
        if (!node || node.loading) return message('#loading', 'Loading…')
        if (node.error) return message('#error', node.error, true)
        const children = visible(path).filter(
            (child) => all || !text || selfMatches([...path, child.name]) || descendantMatches([...path, child.name])
        )
        if (children.length === 0 && !noteText) {
            return message('#empty', text && !all ? 'No matches in the loaded objects' : `No ${LEVELS[path.length]}s`)
        }
        for (const child of children) {
            const childPath = [...path, child.name]
            const leaf = childPath.length === LEVELS.length
            const matched = !text || all || selfMatches(childPath)
            const open = !leaf && (text && !matched ? true : Boolean(expanded[keyOf(childPath)]))
            rows.push({
                key: keyOf(childPath),
                path: childPath,
                depth,
                name: child.name,
                type: child.type,
                expanded: open,
            })
            if (open) visit(childPath, depth + 1, Boolean(text) && matched)
        }
    }
    visit([], 0, false)
    return rows
}
