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
import { useEffect, useMemo, useRef, useState } from 'react'
import {
    Box,
    Button,
    Chip,
    Dialog,
    DialogActions,
    DialogContent,
    DialogTitle,
    IconButton,
    Menu,
    MenuItem,
    Stack,
    Tab,
    Tabs,
    TextField,
    Tooltip,
    Typography,
    useMediaQuery,
} from '@mui/material'
import AccountTreeOutlinedIcon from '@mui/icons-material/AccountTreeOutlined'
import AddIcon from '@mui/icons-material/Add'
import CloseIcon from '@mui/icons-material/Close'
import FormatAlignLeftIcon from '@mui/icons-material/FormatAlignLeft'
import PlayArrowIcon from '@mui/icons-material/PlayArrow'
import SaveOutlinedIcon from '@mui/icons-material/SaveOutlined'
import StopIcon from '@mui/icons-material/Stop'
import Editor, { type OnMount } from '@monaco-editor/react'
import type * as Monaco from 'monaco-editor'
import { debounce } from 'lodash'
import { useSnackbar } from '../components/SnackbarContext'
import { Theme as ThemeStore, useConfigStore } from '../store'
import './monacoFeatures'
import { registerCompletion } from './completion'
import { NameDialog } from './NameDialog'
import { explainStatement, parsePlan } from './plan'
import { ResultsPanel, ResultsTab } from './ResultsPanel'
import { Splitter } from './Splitter'
import { isDestructive, splitStatements, statementAt } from './sql'
import { queryAll, Session } from './statementClient'
import {
    cancelRun,
    executeStatement,
    isDirty,
    openEditor,
    PlanState,
    Position,
    useRunStore,
    useWorkbenchStore,
} from './store'

const ROW_LIMITS = [100, 1_000, 10_000, 100_000, 1_000_000]
const MARKER_OWNER = 'trino'
const MIN_RESULTS_HEIGHT = 120
const RESULTS_HEADER_HEIGHT = 33

// the completion provider is global to Monaco, so it reads the session of whichever tab is active
let activeSession: Session = {}
let completionRegistered = false

interface PendingStatement {
    sql: string
    origin: Position
}

export const QueryArea = () => {
    const { showSnackbar } = useSnackbar()
    const config = useConfigStore()
    const prefersDarkMode = useMediaQuery('(prefers-color-scheme: dark)')
    const {
        tabs,
        activeTabId,
        saved,
        preferences,
        openTab,
        closeTab,
        closeOtherTabs,
        duplicateTab,
        updateTab,
        setActiveTab,
        saveQuery,
        setPreferences,
    } = useWorkbenchStore()
    const tab = tabs.find((item) => item.id === activeTabId) ?? tabs[0]
    const run = useRunStore((state) => state.runs[tab.id])

    const editorRef = useRef<Monaco.editor.IStandaloneCodeEditor | null>(null)
    const monacoRef = useRef<typeof Monaco | null>(null)
    const container = useRef<HTMLDivElement>(null)
    const [confirm, setConfirm] = useState<PendingStatement | null>(null)
    const [naming, setNaming] = useState<'save' | 'rename' | null>(null)
    const [tabMenu, setTabMenu] = useState<{ id: string; anchor: { left: number; top: number } } | null>(null)
    const [resultsTab, setResultsTab] = useState<ResultsTab>('results')
    const [hasSelection, setHasSelection] = useState(false)
    // the drag handlers are captured when a drag starts, so they share state through a ref
    const drag = useRef({ origin: preferences.resultsHeight, height: preferences.resultsHeight })
    const mode = preferences.resultsMode
    const [plans, setPlans] = useState<Record<string, PlanState>>({})
    const [resultsHeight, setResultsHeight] = useState(preferences.resultsHeight)

    activeSession = tab.session

    // persisting on every keystroke would rewrite local storage needlessly
    // a new object on every render would make the editor apply its options again on every result page
    const editorOptions = useMemo(
        () =>
            ({
                minimap: { enabled: false },
                fontSize: preferences.fontSize,
                wordWrap: preferences.wordWrap ? 'on' : 'off',
                lineNumbers: 'on',
                scrollBeyondLastLine: false,
                automaticLayout: true,
                fixedOverflowWidgets: true,
            }) as const,
        [preferences.fontSize, preferences.wordWrap]
    )
    const saveSql = useMemo(() => debounce((id: string, sql: string) => updateTab(id, { sql }), 300), [updateTab])
    useEffect(() => () => saveSql.flush(), [saveSql])

    const currentStatement = (): PendingStatement | undefined => {
        const editor = editorRef.current
        const model = editor?.getModel()
        if (!editor || !model) return undefined
        const selection = editor.getSelection()
        if (selection && !selection.isEmpty()) {
            // Trino runs one statement per request, so a selection runs its first statement
            const statement = splitStatements(model.getValueInRange(selection))[0]
            if (!statement) return undefined
            const offset = model.getOffsetAt(selection.getStartPosition()) + statement.start
            return { sql: statement.text, origin: model.getPositionAt(offset) }
        }
        const position = editor.getPosition()
        const statement = statementAt(model.getValue(), position ? model.getOffsetAt(position) : 0)
        return statement && { sql: statement.text, origin: model.getPositionAt(statement.start) }
    }

    const execute = ({ sql, origin }: PendingStatement) => {
        saveSql.flush()
        setResultsTab('results')
        if (mode === 'collapsed') setPreferences({ resultsMode: 'split' })
        executeStatement(tab.id, sql, { lineNumber: origin.lineNumber, column: origin.column })
    }

    const runCurrent = () => {
        const statement = currentStatement()
        if (!statement) {
            showSnackbar('There is no statement to run', 'info')
        } else if (isDestructive(statement.sql)) {
            setConfirm(statement)
        } else {
            execute(statement)
        }
    }
    // the editor keeps the command registered at mount, so it calls through a ref to the latest closure

    const explain = async () => {
        const statement = currentStatement()
        if (!statement) return
        const id = tab.id
        setResultsTab('plan')
        if (mode === 'collapsed') setPreferences({ resultsMode: 'split' })
        setPlans((state) => ({ ...state, [id]: { loading: true } }))
        try {
            const rows = await queryAll(explainStatement(statement.sql), tab.session)
            setPlans((state) => ({ ...state, [id]: { loading: false, stages: parsePlan(String(rows[0][0])) } }))
        } catch (error) {
            setPlans((state) => ({ ...state, [id]: { loading: false, error: (error as Error).message } }))
        }
    }

    const format = async () => {
        const editor = editorRef.current
        const model = editor?.getModel()
        if (!editor || !model) return
        try {
            const { format: formatSql } = await import('sql-formatter')
            const text = formatSql(model.getValue(), { language: 'trino', tabWidth: 4 })
            // an edit operation, unlike replacing the value, keeps the undo history
            editor.executeEdits('format', [{ range: model.getFullModelRange(), text }])
        } catch (error) {
            showSnackbar(`Unable to format: ${(error as Error).message.split('\n')[0]}`, 'error')
        }
    }

    // adds the statement after the text of the tab, on a line of its own, and runs it
    openEditor.append = (sql: string) => {
        const editor = editorRef.current
        const model = editor?.getModel()
        // running it here would cancel the query the tab is running
        if (!editor || !model || run?.status === 'running') return false
        const text = model.getValue().trimEnd()
        // The statement before it is ended, so that each one can be run again on its own.
        // After a line comment the semicolon needs its own line, or it would be part of the comment.
        const separator = text.slice(text.lastIndexOf('\n') + 1).includes('--') ? '\n;\n' : ';\n'
        const lead = text === '' ? '' : text.endsWith(';') ? '\n' : separator
        const end = model.getPositionAt(text.length)
        const last = model.getFullModelRange()
        editor.pushUndoStop()
        editor.executeEdits('explorer', [
            {
                range: {
                    startLineNumber: end.lineNumber,
                    startColumn: end.column,
                    endLineNumber: last.endLineNumber,
                    endColumn: last.endColumn,
                },
                text: `${lead}${sql};`,
            },
        ])
        editor.pushUndoStop()
        // counted in lines, as the length of a line end depends on the model
        const origin = lead === '' ? end : { lineNumber: end.lineNumber + lead.split('\n').length - 1, column: 1 }
        editor.setPosition(origin)
        editor.revealLine(origin.lineNumber)
        execute({ sql, origin })
        return true
    }

    // the editor keeps the commands registered at mount, so they call through a ref to the latest closures
    const actions = useRef({ runCurrent, explain, format, save: () => setNaming('save') })
    actions.current = { runCurrent, explain, format, save: () => setNaming('save') }

    const handleMount: OnMount = (editor, monaco) => {
        editorRef.current = editor
        monacoRef.current = monaco
        const { CtrlCmd, Shift, Alt } = monaco.KeyMod
        editor.addCommand(CtrlCmd | monaco.KeyCode.Enter, () => actions.current.runCurrent())
        editor.addCommand(CtrlCmd | Shift | monaco.KeyCode.KeyE, () => actions.current.explain())
        editor.addCommand(Shift | Alt | monaco.KeyCode.KeyF, () => actions.current.format())
        editor.addCommand(CtrlCmd | monaco.KeyCode.KeyS, () => actions.current.save())
        editor.onDidChangeCursorSelection((event) => setHasSelection(!event.selection.isEmpty()))
        if (!completionRegistered) {
            completionRegistered = true
            registerCompletion(monaco, () => activeSession)
        }
        editor.focus()
    }

    // highlight the error location reported by the server
    const errorLocation = run?.error?.errorLocation
    const origin = run?.origin
    useEffect(() => {
        const monaco = monacoRef.current
        const model = monaco?.editor.getModel(monaco.Uri.parse(tab.id))
        if (!monaco || !model) return
        if (!errorLocation || !origin || !run?.error) {
            monaco.editor.setModelMarkers(model, MARKER_OWNER, [])
            return
        }
        const lineNumber = origin.lineNumber + errorLocation.lineNumber - 1
        const column = errorLocation.columnNumber + (errorLocation.lineNumber === 1 ? origin.column - 1 : 0)
        const word = model.getWordAtPosition({ lineNumber, column })
        monaco.editor.setModelMarkers(model, MARKER_OWNER, [
            {
                severity: monaco.MarkerSeverity.Error,
                message: run.error.message,
                startLineNumber: lineNumber,
                endLineNumber: lineNumber,
                startColumn: column,
                endColumn: word?.endColumn ?? column + 1,
            },
        ])
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [tab.id, run?.startedAt, run?.error])

    const disposeModel = (id: string) => {
        const monaco = monacoRef.current
        monaco?.editor.getModel(monaco.Uri.parse(id))?.dispose()
    }

    const close = (id: string) => {
        closeTab(id)
        disposeModel(id)
        setPlans((state) => {
            const next = { ...state }
            delete next[id]
            return next
        })
    }

    const dark = config.theme === ThemeStore.Dark || (config.theme === ThemeStore.Auto && prefersDarkMode)
    const running = run?.status === 'running'
    const schemaLabel = [tab.session.catalog, tab.session.schema].filter(Boolean).join('.')

    const tabAction = (label: string, action: (id: string) => void) => (
        <MenuItem
            key={label}
            dense
            onClick={() => {
                const id = tabMenu!.id
                setTabMenu(null)
                saveSql.flush()
                action(id)
            }}
        >
            {label}
        </MenuItem>
    )
    const mod = /Mac|iPhone|iPad/.test(navigator.platform) ? '⌘' : 'Ctrl+'
    const toolButton = (label: string, shortcut: string, icon: React.ReactNode, onClick: () => void) => (
        <Tooltip title={`${label} (${shortcut})`}>
            <Button size="small" startIcon={icon} onClick={onClick} sx={{ textTransform: 'none', minWidth: 0 }}>
                {label}
            </Button>
        </Tooltip>
    )

    return (
        <Box ref={container} sx={{ display: 'flex', flexDirection: 'column', flex: 1, minWidth: 0, minHeight: 0 }}>
            <Stack
                direction="row"
                sx={{ alignItems: 'center', borderBottom: 1, borderColor: 'divider', flexShrink: 0 }}
            >
                <Tabs
                    value={tab.id}
                    onChange={(_, id) => {
                        saveSql.flush()
                        setActiveTab(id)
                    }}
                    variant="scrollable"
                    scrollButtons="auto"
                    sx={{ minHeight: 32 }}
                >
                    {tabs.map((item) => (
                        <Tab
                            key={item.id}
                            value={item.id}
                            onDoubleClick={() => setNaming('rename')}
                            onContextMenu={(event) => {
                                event.preventDefault()
                                setTabMenu({ id: item.id, anchor: { left: event.clientX, top: event.clientY } })
                            }}
                            sx={{ minHeight: 32, py: 0, px: 1, textTransform: 'none' }}
                            label={
                                <Stack direction="row" spacing={0.5} sx={{ alignItems: 'center' }}>
                                    <Box component="span" title="Double-click to rename, right-click for more">
                                        {item.name}
                                    </Box>
                                    {isDirty(item, saved) && (
                                        <Box
                                            component="span"
                                            role="img"
                                            aria-label="Unsaved changes"
                                            title="Not saved as a query. The text is still kept in this browser."
                                            sx={{ width: 6, height: 6, borderRadius: '50%', bgcolor: 'warning.main' }}
                                        />
                                    )}
                                    <Box
                                        component="span"
                                        role="button"
                                        aria-label={`Close ${item.name}`}
                                        onClick={(event) => {
                                            event.stopPropagation()
                                            close(item.id)
                                        }}
                                        sx={{
                                            display: 'flex',
                                            borderRadius: 1,
                                            '&:hover': { bgcolor: 'action.hover' },
                                        }}
                                    >
                                        <CloseIcon sx={{ fontSize: 14 }} />
                                    </Box>
                                </Stack>
                            }
                        />
                    ))}
                </Tabs>
                <Tooltip title="New query tab">
                    <IconButton size="small" aria-label="New query tab" onClick={() => openTab()}>
                        <AddIcon fontSize="small" />
                    </IconButton>
                </Tooltip>
            </Stack>
            <Menu
                open={Boolean(tabMenu)}
                onClose={() => setTabMenu(null)}
                anchorReference="anchorPosition"
                anchorPosition={tabMenu?.anchor}
            >
                {tabAction('Rename', (id) => {
                    setActiveTab(id)
                    setNaming('rename')
                })}
                {tabAction('Duplicate', duplicateTab)}
                {tabAction('Close', close)}
                {tabAction('Close other tabs', (id) => {
                    tabs.filter((item) => item.id !== id).forEach((item) => disposeModel(item.id))
                    closeOtherTabs(id)
                })}
            </Menu>

            <Stack
                direction="row"
                spacing={0.5}
                sx={{
                    px: 0.75,
                    py: 0.25,
                    alignItems: 'center',
                    flexShrink: 0,
                    display: mode === 'maximized' ? 'none' : 'flex',
                }}
            >
                {running ? (
                    <Button
                        size="small"
                        variant="contained"
                        color="error"
                        startIcon={<StopIcon />}
                        onClick={() => cancelRun(tab.id)}
                        sx={{ textTransform: 'none' }}
                    >
                        Cancel
                    </Button>
                ) : (
                    <Tooltip
                        title={`${hasSelection ? 'Run the selected SQL' : 'Run the statement at the cursor'} (${mod}Enter)`}
                    >
                        <Button
                            size="small"
                            variant="contained"
                            color="secondary"
                            startIcon={<PlayArrowIcon />}
                            onClick={runCurrent}
                            sx={{ textTransform: 'none' }}
                        >
                            {hasSelection ? 'Run selection' : 'Run'}
                        </Button>
                    </Tooltip>
                )}
                {toolButton('Explain', `${mod}Shift+E`, <AccountTreeOutlinedIcon />, explain)}
                {toolButton('Format', 'Shift+Alt+F', <FormatAlignLeftIcon />, format)}
                {toolButton('Save', `${mod}S`, <SaveOutlinedIcon />, () => setNaming('save'))}
                <Box sx={{ flexGrow: 1 }} />
                <Tooltip title="Default catalog and schema of this tab. Change it with USE catalog.schema, or from a schema in the data explorer.">
                    <Chip
                        size="small"
                        variant="outlined"
                        color={schemaLabel ? 'secondary' : 'default'}
                        label={schemaLabel || 'No default schema'}
                        onDelete={
                            schemaLabel
                                ? () =>
                                      updateTab(tab.id, {
                                          session: { ...tab.session, catalog: undefined, schema: undefined },
                                      })
                                : undefined
                        }
                    />
                </Tooltip>
                <Tooltip title="Fetching stops, and the query is canceled, at this many rows" placement="left">
                    <TextField
                        select
                        size="small"
                        variant="standard"
                        value={preferences.rowLimit}
                        onChange={(event) => setPreferences({ rowLimit: Number(event.target.value) })}
                        slotProps={{
                            htmlInput: { 'aria-label': 'Result row limit' },
                            input: {
                                startAdornment: (
                                    <Box sx={{ mr: 0.5, color: 'text.secondary', fontSize: 12, whiteSpace: 'nowrap' }}>
                                        Limit
                                    </Box>
                                ),
                            },
                        }}
                        sx={{ width: 140, '& .MuiSelect-select': { fontSize: 13, py: 0.25 } }}
                    >
                        {[...new Set([...ROW_LIMITS, preferences.rowLimit])]
                            .sort((a, b) => a - b)
                            .map((limit) => (
                                <MenuItem key={limit} value={limit} dense>
                                    {limit.toLocaleString()} rows
                                </MenuItem>
                            ))}
                    </TextField>
                </Tooltip>
            </Stack>

            {/* hidden rather than unmounted when the results are maximized, so the editor keeps its state */}
            <Box
                sx={{
                    flex: 1,
                    minHeight: 80,
                    borderTop: 1,
                    borderColor: 'divider',
                    display: mode === 'maximized' ? 'none' : 'block',
                }}
            >
                <Editor
                    path={tab.id}
                    defaultValue={tab.sql}
                    language="sql"
                    theme={dark ? 'vs-dark' : 'light'}
                    onMount={handleMount}
                    onChange={(value) => saveSql(tab.id, value ?? '')}
                    options={editorOptions}
                />
            </Box>

            {mode === 'split' && (
                <Splitter
                    orientation="horizontal"
                    label="Resize results"
                    onStart={() => (drag.current.origin = resultsHeight)}
                    onDrag={(delta) => {
                        const max = (container.current?.clientHeight ?? 800) - 160
                        const height = Math.max(MIN_RESULTS_HEIGHT, Math.min(max, drag.current.origin - delta))
                        drag.current.height = height
                        setResultsHeight(height)
                    }}
                    onEnd={() => setPreferences({ resultsHeight: drag.current.height })}
                />
            )}
            <Box
                sx={{
                    flexShrink: 0,
                    minHeight: 0,
                    borderTop: mode === 'split' ? 0 : 1,
                    borderColor: 'divider',
                    ...(mode === 'maximized'
                        ? { flex: 1 }
                        : { height: mode === 'collapsed' ? RESULTS_HEADER_HEIGHT : resultsHeight }),
                }}
            >
                <ResultsPanel
                    run={run}
                    plan={plans[tab.id]}
                    pageSize={preferences.pageSize}
                    tab={resultsTab}
                    onTabChange={setResultsTab}
                    mode={mode}
                    onModeChange={(resultsMode) => setPreferences({ resultsMode })}
                    onExplain={explain}
                />
            </Box>

            <Dialog open={Boolean(confirm)} onClose={() => setConfirm(null)} maxWidth="md">
                <DialogTitle>Run this statement?</DialogTitle>
                <DialogContent>
                    <Typography variant="body2" sx={{ mb: 1 }}>
                        This statement changes data, metadata or privileges and may not be reversible.
                    </Typography>
                    <Box
                        component="pre"
                        sx={{ m: 0, p: 1, fontSize: 12, maxHeight: 240, overflow: 'auto', bgcolor: 'action.hover' }}
                    >
                        {confirm?.sql}
                    </Box>
                </DialogContent>
                <DialogActions>
                    <Button autoFocus onClick={() => setConfirm(null)}>
                        Cancel
                    </Button>
                    <Button
                        color="error"
                        variant="contained"
                        onClick={() => {
                            if (confirm) execute(confirm)
                            setConfirm(null)
                        }}
                    >
                        Run statement
                    </Button>
                </DialogActions>
            </Dialog>

            {naming && (
                <NameDialog
                    title={naming === 'save' ? 'Save query' : 'Rename tab'}
                    initial={tab.name}
                    onClose={() => setNaming(null)}
                    onSubmit={(name) => {
                        saveSql.flush()
                        if (naming === 'save') {
                            saveQuery(tab.id, name)
                            showSnackbar('Query saved in this browser', 'success')
                        } else {
                            updateTab(tab.id, { name })
                        }
                    }}
                />
            )}
        </Box>
    )
}
