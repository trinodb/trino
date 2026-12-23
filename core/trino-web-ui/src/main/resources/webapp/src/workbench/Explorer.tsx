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
import { ReactNode, useCallback, useEffect, useRef, useState } from 'react'
import { Box, CircularProgress, IconButton, Stack, Tooltip, Typography } from '@mui/material'
import ChevronRightIcon from '@mui/icons-material/ChevronRight'
import CodeIcon from '@mui/icons-material/Code'
import ContentCopyIcon from '@mui/icons-material/ContentCopy'
import ExpandMoreIcon from '@mui/icons-material/ExpandMore'
import FolderOutlinedIcon from '@mui/icons-material/FolderOutlined'
import RefreshIcon from '@mui/icons-material/Refresh'
import StorageOutlinedIcon from '@mui/icons-material/StorageOutlined'
import TableChartOutlinedIcon from '@mui/icons-material/TableChartOutlined'
import VisibilityOutlinedIcon from '@mui/icons-material/VisibilityOutlined'
import { DebouncedTextField } from '../components/DebouncedTextField'
import { useSnackbar } from '../components/SnackbarContext'
import { ColumnInfo, metadataCache } from './metadataCache'
import { qualifiedName } from './sql'

interface NodeState {
    loading?: boolean
    error?: string
    children?: ColumnInfo[]
}

interface ExplorerProps {
    onOpenQuery: (name: string, sql: string, run: boolean) => void
}

const keyOf = (path: string[]) => JSON.stringify(path)

async function loadChildren(path: string[]): Promise<ColumnInfo[]> {
    const named = (names: string[]) => names.map((name) => ({ name, type: '' }))
    switch (path.length) {
        case 0:
            return named(await metadataCache.catalogs())
        case 1:
            return named(await metadataCache.schemas(path[0]))
        case 2:
            return named(await metadataCache.tables(path[0], path[1]))
        default:
            return metadataCache.columns(path[0], path[1], path[2])
    }
}

const ICONS = [StorageOutlinedIcon, FolderOutlinedIcon, TableChartOutlinedIcon]

/**
 * Catalog → schema → table → column tree. Each level is fetched only when its
 * parent is expanded, with the statements any Trino client would use.
 */
export const Explorer = ({ onOpenQuery }: ExplorerProps) => {
    const { showSnackbar } = useSnackbar()
    const [nodes, setNodes] = useState<Record<string, NodeState>>({})
    const [expanded, setExpanded] = useState<Record<string, boolean>>({})
    const [search, setSearch] = useState('')
    // results of lookups started before a refresh are discarded
    const generation = useRef(0)

    const load = useCallback((path: string[]) => {
        const key = keyOf(path)
        const current = generation.current
        setNodes((state) => ({ ...state, [key]: { loading: true } }))
        loadChildren(path).then(
            (children) => current === generation.current && setNodes((state) => ({ ...state, [key]: { children } })),
            (error: Error) =>
                current === generation.current && setNodes((state) => ({ ...state, [key]: { error: error.message } }))
        )
    }, [])

    useEffect(() => {
        load([])
        return () => {
            // a counter, not a DOM node: bumping the latest value is what discards pending lookups
            // eslint-disable-next-line react-hooks/exhaustive-deps
            generation.current++
        }
    }, [load])

    const refresh = () => {
        generation.current++
        metadataCache.invalidate()
        setExpanded({})
        setNodes({})
        load([])
    }

    const toggle = (path: string[]) => {
        const key = keyOf(path)
        const open = !expanded[key]
        setExpanded({ ...expanded, [key]: open })
        if (open && !nodes[key]?.children && !nodes[key]?.loading) {
            load(path)
        }
    }

    const filter = search.trim().toLowerCase()

    // a node is shown when it, or anything already loaded beneath it, matches the search
    const matches = (path: string[]): boolean =>
        path[path.length - 1].toLowerCase().includes(filter) ||
        (nodes[keyOf(path)]?.children ?? []).some((child) => matches([...path, child.name]))

    const generateSelect = async (path: string[]) => {
        try {
            const columns = await metadataCache.columns(path[0], path[1], path[2])
            const list = columns.map((column) => `    ${qualifiedName(column.name)}`).join(',\n')
            onOpenQuery(path[2], `SELECT\n${list}\nFROM ${qualifiedName(...path)}\nLIMIT 100`, false)
        } catch (error) {
            showSnackbar((error as Error).message, 'error')
        }
    }

    const copyName = (path: string[]) =>
        navigator.clipboard.writeText(qualifiedName(...path)).then(
            () => showSnackbar('Table name copied', 'success'),
            () => showSnackbar('Clipboard is not available', 'error')
        )

    const action = (title: string, icon: ReactNode, onClick: () => void) => (
        <Tooltip title={title}>
            <IconButton
                size="small"
                aria-label={title}
                sx={{ p: 0.25 }}
                onClick={(event) => {
                    event.stopPropagation()
                    onClick()
                }}
            >
                {icon}
            </IconButton>
        </Tooltip>
    )

    const renderChildren = (path: string[]): ReactNode => {
        const node = nodes[keyOf(path)]
        const indent = { pl: 1 + path.length * 1.75 }
        if (!node || node.loading) {
            return (
                <Box sx={{ ...indent, py: 0.5 }}>
                    <CircularProgress size={14} />
                </Box>
            )
        }
        if (node.error) {
            return (
                <Typography variant="caption" color="error" sx={{ ...indent, display: 'block', py: 0.5, pr: 1 }}>
                    {node.error}
                </Typography>
            )
        }
        const children = (node.children ?? []).filter((child) => !filter || matches([...path, child.name]))
        if (children.length === 0) {
            return (
                <Typography variant="caption" color="text.secondary" sx={{ ...indent, display: 'block', py: 0.5 }}>
                    {filter ? 'No matches' : 'Empty'}
                </Typography>
            )
        }
        return children.map((child) => {
            const childPath = [...path, child.name]
            const key = keyOf(childPath)
            const isColumn = childPath.length === 4
            const Icon = ICONS[childPath.length - 1]
            const hasLoadedMatch = Boolean(filter) && Boolean(nodes[key]?.children) && matches(childPath)
            const open = expanded[key] || hasLoadedMatch
            return (
                <Box key={key}>
                    <Box
                        role={isColumn ? undefined : 'button'}
                        tabIndex={isColumn ? undefined : 0}
                        onClick={isColumn ? undefined : () => toggle(childPath)}
                        onKeyDown={isColumn ? undefined : (event) => event.key === 'Enter' && toggle(childPath)}
                        sx={{
                            ...indent,
                            pr: 0.5,
                            minHeight: 26,
                            display: 'flex',
                            alignItems: 'center',
                            gap: 0.5,
                            cursor: isColumn ? 'default' : 'pointer',
                            '&:hover': { bgcolor: 'action.hover' },
                            '& .actions': { display: 'none' },
                            '&:hover .actions, &:focus-within .actions': { display: 'flex' },
                        }}
                    >
                        {isColumn ? (
                            <Box sx={{ width: 18 }} />
                        ) : open ? (
                            <ExpandMoreIcon sx={{ fontSize: 18 }} />
                        ) : (
                            <ChevronRightIcon sx={{ fontSize: 18 }} />
                        )}
                        {Icon && <Icon sx={{ fontSize: 16, color: 'text.secondary' }} />}
                        <Typography variant="body2" noWrap sx={{ flexGrow: 1, fontSize: 13 }} title={child.name}>
                            {child.name}
                        </Typography>
                        {isColumn && (
                            <Typography
                                variant="caption"
                                noWrap
                                color="text.secondary"
                                title={child.type}
                                sx={{ fontFamily: 'monospace', maxWidth: '50%' }}
                            >
                                {child.type}
                            </Typography>
                        )}
                        {childPath.length === 3 && (
                            <Box className="actions">
                                {action('Preview data', <VisibilityOutlinedIcon sx={{ fontSize: 16 }} />, () =>
                                    onOpenQuery(
                                        child.name,
                                        `SELECT * FROM ${qualifiedName(...childPath)} LIMIT 100`,
                                        true
                                    )
                                )}
                                {action('Copy qualified name', <ContentCopyIcon sx={{ fontSize: 16 }} />, () =>
                                    copyName(childPath)
                                )}
                                {action('Generate SELECT', <CodeIcon sx={{ fontSize: 16 }} />, () =>
                                    generateSelect(childPath)
                                )}
                            </Box>
                        )}
                    </Box>
                    {!isColumn && open && renderChildren(childPath)}
                </Box>
            )
        })
    }

    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', height: '100%', minHeight: 0 }}>
            <Stack direction="row" spacing={0.5} sx={{ p: 1, alignItems: 'center' }}>
                <DebouncedTextField
                    size="small"
                    fullWidth
                    placeholder="Search loaded datasets"
                    debounceTime={250}
                    value={search}
                    onChange={(event) => setSearch(event.target.value)}
                />
                <Tooltip title="Refresh metadata">
                    <IconButton size="small" aria-label="Refresh metadata" onClick={refresh}>
                        <RefreshIcon fontSize="small" />
                    </IconButton>
                </Tooltip>
            </Stack>
            <Box sx={{ flex: 1, minHeight: 0, overflow: 'auto', pb: 1 }}>{renderChildren([])}</Box>
        </Box>
    )
}
