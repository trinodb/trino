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
import { create } from 'zustand'
import { persist } from 'zustand/middleware'
import { metadataCache } from './metadataCache'
import { PlanStage } from './plan'
import { metricsOfStatement, RunMetrics } from './profile'
import { stripLeadingComments } from './sql'
import {
    Column,
    runStatement,
    Session,
    StatementError,
    StatementHttpError,
    StatementStats,
    StatementWarning,
} from './statementClient'

export interface QueryTab {
    id: string
    name: string
    sql: string
    savedId?: string
    session: Session
}

export interface SavedQuery {
    id: string
    name: string
    sql: string
    updatedAt: number
}

export interface HistoryEntry {
    id: string
    sql: string
    startedAt: number
    elapsedMillis: number
    status: RunStatus
    queryId?: string
    rows: number
    error?: string
    // what the run cost, kept so that runs can be compared later
    metrics?: RunMetrics
}

export const DEFAULT_PREFERENCES = {
    rowLimit: 10_000,
    maxResultMegabytes: 64,
    timeoutSeconds: 0,
    metadataTtlMinutes: 0,
    pageSize: 500,
    fontSize: 13,
    wordWrap: false,
    // hide tables the user cannot read, found out by reading one row of each table of an expanded schema
    checkTableAccess: true,
    resultsHeight: 320,
    sidebarWidth: 300,
    sidebarOpen: true,
    // 'collapsed' shows only the results header, 'maximized' hides the editor
    resultsMode: 'split' as 'split' | 'collapsed' | 'maximized',
}

export type Preferences = typeof DEFAULT_PREFERENCES

const MAX_HISTORY = 200
const MAX_RECENTS = 10

const samePath = (left: string[], right: string[]) => left.join('\u0000') === right.join('\u0000')

/** Whether the tab holds text that is not in a saved query. */
export function isDirty(tab: QueryTab, saved: SavedQuery[]): boolean {
    const query = tab.savedId ? saved.find((item) => item.id === tab.savedId) : undefined
    return query ? query.sql !== tab.sql : tab.sql.trim() !== ''
}

const newId = () => Math.random().toString(36).slice(2, 10) + Date.now().toString(36)

const newTab = (count: number, values: Partial<QueryTab> = {}): QueryTab => ({
    id: newId(),
    name: `Query ${count}`,
    sql: '',
    session: {},
    ...values,
})

interface WorkbenchState {
    tabs: QueryTab[]
    activeTabId: string
    tabCounter: number
    saved: SavedQuery[]
    history: HistoryEntry[]
    preferences: Preferences
    // catalog, schema, table paths
    favorites: string[][]
    recents: string[][]
    // the Web UI user this state belongs to, or null before anyone opened the workbench
    owner: string | null
    claim: (owner: string) => void
    duplicateTab: (id: string) => void
    closeOtherTabs: (id: string) => void
    removeHistory: (id: string) => void
    toggleFavorite: (path: string[]) => void
    addRecent: (path: string[]) => void
    openTab: (values?: Partial<QueryTab>) => QueryTab
    closeTab: (id: string) => void
    updateTab: (id: string, values: Partial<QueryTab>) => void
    setActiveTab: (id: string) => void
    saveQuery: (tabId: string, name: string) => void
    renameSaved: (id: string, name: string) => void
    deleteSaved: (id: string) => void
    openSaved: (id: string) => void
    addHistory: (entry: Omit<HistoryEntry, 'id'>) => void
    clearHistory: () => void
    setPreferences: (values: Partial<Preferences>) => void
}

const initialTab = newTab(1)

// Only query text, names, session defaults and preferences are persisted. The Web UI
// session lives in an HttpOnly cookie, so no credential is ever available to this store.
export const useWorkbenchStore = create<WorkbenchState>()(
    persist(
        (set, get) => ({
            tabs: [initialTab],
            activeTabId: initialTab.id,
            tabCounter: 1,
            saved: [],
            history: [],
            preferences: DEFAULT_PREFERENCES,
            favorites: [],
            recents: [],
            owner: null,

            // Everything here is kept in the browser, which several users can share. Queries, results and
            // metadata of one user must not be shown to the next one.
            claim(owner) {
                const previous = get().owner
                if (previous === owner) return
                if (previous === null) {
                    set({ owner })
                    return
                }
                cancelAllRuns()
                useRunStore.setState({ runs: {} })
                metadataCache.invalidate()
                const tab = newTab(1)
                set({
                    tabs: [tab],
                    activeTabId: tab.id,
                    tabCounter: 1,
                    saved: [],
                    history: [],
                    favorites: [],
                    recents: [],
                    owner,
                })
            },

            duplicateTab(id) {
                const tab = get().tabs.find((item) => item.id === id)
                if (tab) get().openTab({ name: `${tab.name} copy`, sql: tab.sql, session: tab.session })
            },

            closeOtherTabs(id) {
                get()
                    .tabs.filter((tab) => tab.id !== id)
                    .forEach((tab) => get().closeTab(tab.id))
            },

            removeHistory(id) {
                set((state) => ({ history: state.history.filter((entry) => entry.id !== id) }))
            },

            toggleFavorite(path) {
                set((state) => ({
                    favorites: state.favorites.some((item) => samePath(item, path))
                        ? state.favorites.filter((item) => !samePath(item, path))
                        : [...state.favorites, path],
                }))
            },

            addRecent(path) {
                set((state) => ({
                    recents: [path, ...state.recents.filter((item) => !samePath(item, path))].slice(0, MAX_RECENTS),
                }))
            },

            openTab(values) {
                const tabCounter = get().tabCounter + 1
                const tab = newTab(tabCounter, values)
                set((state) => ({ tabs: [...state.tabs, tab], activeTabId: tab.id, tabCounter }))
                return tab
            },

            closeTab(id) {
                cancelRun(id)
                // the canceled run would otherwise write its rows back once its request ends
                controllers.delete(id)
                useRunStore.getState().clearRun(id)
                const { tabs, activeTabId, tabCounter } = get()
                const index = tabs.findIndex((tab) => tab.id === id)
                const remaining = tabs.filter((tab) => tab.id !== id)
                if (remaining.length === 0) {
                    const tab = newTab(tabCounter + 1)
                    set({ tabs: [tab], activeTabId: tab.id, tabCounter: tabCounter + 1 })
                    return
                }
                set({
                    tabs: remaining,
                    activeTabId: activeTabId === id ? remaining[Math.min(index, remaining.length - 1)].id : activeTabId,
                })
            },

            updateTab(id, values) {
                set((state) => ({ tabs: state.tabs.map((tab) => (tab.id === id ? { ...tab, ...values } : tab)) }))
            },

            setActiveTab(id) {
                set({ activeTabId: id })
            },

            saveQuery(tabId, name) {
                const tab = get().tabs.find((item) => item.id === tabId)
                if (!tab) return
                const id = tab.savedId && get().saved.some((item) => item.id === tab.savedId) ? tab.savedId : newId()
                const query: SavedQuery = { id, name, sql: tab.sql, updatedAt: Date.now() }
                set((state) => ({
                    saved: [query, ...state.saved.filter((item) => item.id !== id)],
                    tabs: state.tabs.map((item) => (item.id === tabId ? { ...item, name, savedId: id } : item)),
                }))
            },

            renameSaved(id, name) {
                set((state) => ({
                    saved: state.saved.map((item) => (item.id === id ? { ...item, name } : item)),
                    tabs: state.tabs.map((item) => (item.savedId === id ? { ...item, name } : item)),
                }))
            },

            deleteSaved(id) {
                set((state) => ({
                    saved: state.saved.filter((item) => item.id !== id),
                    tabs: state.tabs.map((item) => (item.savedId === id ? { ...item, savedId: undefined } : item)),
                }))
            },

            openSaved(id) {
                const existing = get().tabs.find((tab) => tab.savedId === id)
                if (existing) {
                    set({ activeTabId: existing.id })
                    return
                }
                const query = get().saved.find((item) => item.id === id)
                if (query) {
                    get().openTab({ name: query.name, sql: query.sql, savedId: query.id })
                }
            },

            addHistory(entry) {
                set((state) => ({ history: [{ ...entry, id: newId() }, ...state.history].slice(0, MAX_HISTORY) }))
            },

            clearHistory() {
                set({ history: [] })
            },

            setPreferences(values) {
                set((state) => ({ preferences: { ...state.preferences, ...values } }))
            },
        }),
        {
            name: 'trino-workbench',
            version: 2,
            // 5 minutes was the default before metadata was kept until refreshed
            migrate: (persisted, version) => {
                const state = persisted as Partial<WorkbenchState>
                if (version < 2 && state.preferences?.metadataTtlMinutes === 5) {
                    state.preferences = { ...state.preferences, metadataTtlMinutes: 0 }
                }
                return state as never
            },
            partialize: (state) => ({
                tabs: state.tabs.map((tab) => ({
                    ...tab,
                    // a transaction does not outlive the page that started it
                    session: { ...tab.session, transactionId: undefined },
                })),
                activeTabId: state.activeTabId,
                tabCounter: state.tabCounter,
                saved: state.saved,
                history: state.history,
                preferences: state.preferences,
                favorites: state.favorites,
                recents: state.recents,
                owner: state.owner,
            }),
            merge: (persisted, current) => {
                const state = { ...current, ...(persisted as Partial<WorkbenchState>) }
                state.preferences = { ...DEFAULT_PREFERENCES, ...state.preferences }
                return state
            },
        }
    )
)

export type RunStatus = 'running' | 'finished' | 'failed' | 'canceled'

export interface Position {
    lineNumber: number
    column: number
}

export interface Run {
    status: RunStatus
    sql: string
    // position of the statement in the editor, used to place error markers
    origin: Position
    queryId?: string
    columns?: Column[]
    // appended to in place as pages arrive; rowCount changes whenever it grows
    rows: unknown[][]
    rowCount: number
    bytes: number
    stats?: StatementStats
    error?: StatementError
    warnings: StatementWarning[]
    updateType?: string
    updateCount?: number
    truncated?: string
    // the coordinator could not be reached, as opposed to the query failing
    connectionLost?: boolean
    startedAt: number
    elapsedMillis?: number
}

export interface PlanState {
    loading: boolean
    stages?: PlanStage[]
    error?: string
}

interface RunState {
    runs: Record<string, Run>
    setRun: (tabId: string, run: Run) => void
    patchRun: (tabId: string, values: Partial<Run>) => void
    clearRun: (tabId: string) => void
}

export const useRunStore = create<RunState>()((set) => ({
    runs: {},
    setRun: (tabId, run) => set((state) => ({ runs: { ...state.runs, [tabId]: run } })),
    patchRun: (tabId, values) =>
        set((state) =>
            state.runs[tabId] ? { runs: { ...state.runs, [tabId]: { ...state.runs[tabId], ...values } } } : state
        ),
    clearRun: (tabId) =>
        set((state) => {
            const runs = { ...state.runs }
            delete runs[tabId]
            return { runs }
        }),
}))

const controllers = new Map<string, AbortController>()

export function cancelRun(tabId: string): void {
    controllers.get(tabId)?.abort()
}

export function cancelAllRuns(): void {
    controllers.forEach((controller) => controller.abort())
}

// statements after which the lists and access checks of the data explorer can be out of date
const METADATA_CHANGE = /^(create|drop|alter|comment|grant|revoke|deny)\b/i

/**
 * Runs a statement for a tab, appending rows as pages arrive. Fetching stops, and the
 * query is canceled on the server, once the row, memory or time limit is reached.
 */
// Set while the query area is mounted, so that the data explorer can add a statement to the open tab
// Returns false when the tab cannot take it, which is while it runs a query.
export const openEditor: { append?: (sql: string) => boolean } = {}

export async function executeStatement(tabId: string, sql: string, origin: Position): Promise<void> {
    cancelRun(tabId)
    const controller = new AbortController()
    controllers.set(tabId, controller)

    const workbench = useWorkbenchStore.getState()
    const { rowLimit, maxResultMegabytes, timeoutSeconds } = workbench.preferences
    const session = workbench.tabs.find((tab) => tab.id === tabId)?.session ?? {}
    const maxBytes = maxResultMegabytes * 1024 * 1024
    const startedAt = Date.now()
    const rows: unknown[][] = []
    let run: Run = { status: 'running', sql, origin, rows, rowCount: 0, bytes: 0, warnings: [], startedAt }
    const { setRun } = useRunStore.getState()
    const update = (values: Partial<Run>) => {
        run = { ...run, ...values }
        // a newer run for the same tab owns the state from the moment it starts
        if (controllers.get(tabId) === controller) setRun(tabId, run)
    }
    update({})

    let timedOut = false
    const timer =
        timeoutSeconds > 0 ? setTimeout(() => ((timedOut = true), controller.abort()), timeoutSeconds * 1000) : null

    try {
        const pages = runStatement(sql, session, {
            signal: controller.signal,
            onSession: (updated) => useWorkbenchStore.getState().updateTab(tabId, { session: updated }),
        })
        for await (const page of pages) {
            let truncated: string | undefined
            const dataBytes = page.data ? page.bytes : 0
            if (page.data) {
                for (const row of page.data) {
                    if (rows.length >= rowLimit) {
                        truncated = `Result limited to ${rowLimit.toLocaleString()} rows`
                        break
                    }
                    rows.push(row)
                }
            }
            if (!truncated && run.bytes + dataBytes > maxBytes) {
                truncated = `Result limited to ${maxResultMegabytes} MB`
            }
            update({
                queryId: page.id,
                // every page repeats the columns as a new array: keeping the first one keeps the grid memoized
                columns: run.columns ?? page.columns,
                rowCount: rows.length,
                bytes: run.bytes + dataBytes,
                stats: page.stats ?? run.stats,
                error: page.error,
                warnings: page.warnings ?? run.warnings,
                updateType: page.updateType ?? run.updateType,
                updateCount: page.updateCount ?? run.updateCount,
                truncated,
            })
            if (truncated) break
        }
        update({ status: run.error ? 'failed' : 'finished' })
    } catch (error) {
        if (controller.signal.aborted) {
            update({
                status: 'canceled',
                truncated: timedOut ? `Canceled after the ${timeoutSeconds} s execution limit` : undefined,
            })
        } else {
            const expired = error instanceof StatementHttpError && error.status === 401
            // fetch rejects with a TypeError when no response arrives at all
            const connectionLost = error instanceof TypeError
            const message = expired
                ? 'Your session has expired. Reload the page to log in again.'
                : connectionLost
                  ? 'The Trino coordinator cannot be reached. Check that it is running, then run the query again.'
                  : String((error as Error).message)
            update({ status: 'failed', error: { message }, connectionLost })
        }
    } finally {
        if (timer) clearTimeout(timer)
        update({ elapsedMillis: Date.now() - startedAt })
        if (controllers.get(tabId) === controller) controllers.delete(tabId)
        useWorkbenchStore.getState().addHistory({
            sql,
            startedAt,
            elapsedMillis: Date.now() - startedAt,
            status: run.status,
            queryId: run.queryId,
            rows: rows.length,
            error: run.error?.message,
            metrics: run.stats && metricsOfStatement(run.stats),
        })
        if (run.status === 'finished' && METADATA_CHANGE.test(stripLeadingComments(sql))) {
            metadataCache.invalidate()
        }
    }
}
