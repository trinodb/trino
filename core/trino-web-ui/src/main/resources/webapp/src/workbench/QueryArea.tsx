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
    MenuItem,
    Stack,
    Tab,
    Tabs,
    TextField,
    Tooltip,
    Typography,
    useMediaQuery,
} from '@mui/material'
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
import { ResultsPanel } from './ResultsPanel'
import { isDestructive, splitStatements, statementAt } from './sql'
import { queryAll, Session } from './statementClient'
import { cancelRun, executeStatement, PlanState, Position, useRunStore, useWorkbenchStore } from './store'

const ROW_LIMITS = [100, 1_000, 10_000, 100_000, 1_000_000]
const MARKER_OWNER = 'trino'
const MIN_RESULTS_HEIGHT = 120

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
    const { tabs, activeTabId, preferences, openTab, closeTab, updateTab, setActiveTab, saveQuery, setPreferences } =
        useWorkbenchStore()
    const tab = tabs.find((item) => item.id === activeTabId) ?? tabs[0]
    const run = useRunStore((state) => state.runs[tab.id])

    const editorRef = useRef<Monaco.editor.IStandaloneCodeEditor | null>(null)
    const monacoRef = useRef<typeof Monaco | null>(null)
    const container = useRef<HTMLDivElement>(null)
    const [confirm, setConfirm] = useState<PendingStatement | null>(null)
    const [naming, setNaming] = useState<'save' | 'rename' | null>(null)
    const [plans, setPlans] = useState<Record<string, PlanState>>({})
    const [resultsHeight, setResultsHeight] = useState(preferences.resultsHeight)

    activeSession = tab.session

    // persisting on every keystroke would rewrite local storage needlessly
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
    const runRef = useRef(runCurrent)
    runRef.current = runCurrent

    const explain = async () => {
        const statement = currentStatement()
        if (!statement) return
        const id = tab.id
        setPlans((state) => ({ ...state, [id]: { loading: true } }))
        try {
            const rows = await queryAll(`EXPLAIN ${statement.sql}`, tab.session)
            setPlans((state) => ({ ...state, [id]: { loading: false, text: rows.map((row) => row[0]).join('\n') } }))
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

    const handleMount: OnMount = (editor, monaco) => {
        editorRef.current = editor
        monacoRef.current = monaco
        editor.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter, () => runRef.current())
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

    const close = (id: string) => {
        const monaco = monacoRef.current
        closeTab(id)
        monaco?.editor.getModel(monaco.Uri.parse(id))?.dispose()
        setPlans((state) => {
            const next = { ...state }
            delete next[id]
            return next
        })
    }

    const startResize = (event: React.PointerEvent<HTMLDivElement>) => {
        event.preventDefault()
        const startY = event.clientY
        const startHeight = resultsHeight
        const max = (container.current?.clientHeight ?? 800) - 160
        let height = startHeight
        const move = (moveEvent: PointerEvent) => {
            height = Math.max(MIN_RESULTS_HEIGHT, Math.min(max, startHeight + startY - moveEvent.clientY))
            setResultsHeight(height)
        }
        const stop = () => {
            window.removeEventListener('pointermove', move)
            window.removeEventListener('pointerup', stop)
            setPreferences({ resultsHeight: height })
        }
        window.addEventListener('pointermove', move)
        window.addEventListener('pointerup', stop)
    }

    const dark = config.theme === ThemeStore.Dark || (config.theme === ThemeStore.Auto && prefersDarkMode)
    const running = run?.status === 'running'
    const schemaLabel = [tab.session.catalog, tab.session.schema].filter(Boolean).join('.')

    return (
        <Box ref={container} sx={{ display: 'flex', flexDirection: 'column', flex: 1, minWidth: 0, minHeight: 0 }}>
            <Stack direction="row" sx={{ alignItems: 'center', borderBottom: 1, borderColor: 'divider' }}>
                <Tabs
                    value={tab.id}
                    onChange={(_, id) => {
                        saveSql.flush()
                        setActiveTab(id)
                    }}
                    variant="scrollable"
                    scrollButtons="auto"
                    sx={{ minHeight: 36 }}
                >
                    {tabs.map((item) => (
                        <Tab
                            key={item.id}
                            value={item.id}
                            onDoubleClick={() => setNaming('rename')}
                            sx={{ minHeight: 36, py: 0, textTransform: 'none' }}
                            label={
                                <Stack direction="row" spacing={0.5} sx={{ alignItems: 'center' }}>
                                    <Box component="span" title="Double-click to rename">
                                        {item.name}
                                    </Box>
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

            <Stack direction="row" spacing={1} sx={{ p: 0.75, alignItems: 'center' }}>
                {running ? (
                    <Button
                        size="small"
                        variant="contained"
                        color="error"
                        startIcon={<StopIcon />}
                        onClick={() => cancelRun(tab.id)}
                    >
                        Cancel
                    </Button>
                ) : (
                    <Tooltip title="Run the selection, or the statement at the cursor (Ctrl/Cmd+Enter)">
                        <Button
                            size="small"
                            variant="contained"
                            color="secondary"
                            startIcon={<PlayArrowIcon />}
                            onClick={runCurrent}
                        >
                            Run
                        </Button>
                    </Tooltip>
                )}
                <Button size="small" startIcon={<FormatAlignLeftIcon />} onClick={format}>
                    Format
                </Button>
                <Button size="small" startIcon={<SaveOutlinedIcon />} onClick={() => setNaming('save')}>
                    Save
                </Button>
                <Box sx={{ flexGrow: 1 }} />
                <Tooltip title="Default catalog and schema of this tab. Change it with USE catalog.schema">
                    <Chip size="small" variant="outlined" label={schemaLabel || 'No default schema'} />
                </Tooltip>
                <TextField
                    select
                    size="small"
                    label="Row limit"
                    value={preferences.rowLimit}
                    onChange={(event) => setPreferences({ rowLimit: Number(event.target.value) })}
                    sx={{ width: 130 }}
                >
                    {[...new Set([...ROW_LIMITS, preferences.rowLimit])]
                        .sort((a, b) => a - b)
                        .map((limit) => (
                            <MenuItem key={limit} value={limit}>
                                {limit.toLocaleString()}
                            </MenuItem>
                        ))}
                </TextField>
            </Stack>

            <Box sx={{ flex: 1, minHeight: 80, borderTop: 1, borderColor: 'divider' }}>
                <Editor
                    path={tab.id}
                    defaultValue={tab.sql}
                    language="sql"
                    theme={dark ? 'vs-dark' : 'light'}
                    onMount={handleMount}
                    onChange={(value) => saveSql(tab.id, value ?? '')}
                    options={{
                        minimap: { enabled: false },
                        fontSize: preferences.fontSize,
                        wordWrap: preferences.wordWrap ? 'on' : 'off',
                        lineNumbers: 'on',
                        scrollBeyondLastLine: false,
                        automaticLayout: true,
                        fixedOverflowWidgets: true,
                    }}
                />
            </Box>

            <Box
                role="separator"
                aria-orientation="horizontal"
                aria-label="Resize results"
                onPointerDown={startResize}
                sx={{
                    height: 6,
                    flexShrink: 0,
                    cursor: 'row-resize',
                    bgcolor: 'divider',
                    touchAction: 'none',
                    '&:hover': { bgcolor: 'secondary.main' },
                }}
            />
            <Box sx={{ height: resultsHeight, flexShrink: 0, minHeight: 0 }}>
                <ResultsPanel run={run} plan={plans[tab.id]} pageSize={preferences.pageSize} onExplain={explain} />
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
