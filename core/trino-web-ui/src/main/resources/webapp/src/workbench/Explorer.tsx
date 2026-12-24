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
import { ReactNode, useCallback, useDeferredValue, useEffect, useMemo, useRef, useState } from 'react'
import {
    Box,
    Divider,
    IconButton,
    InputAdornment,
    Menu,
    MenuItem,
    Stack,
    TextField,
    Tooltip,
    Typography,
} from '@mui/material'
import ChevronRightIcon from '@mui/icons-material/ChevronRight'
import ExpandMoreIcon from '@mui/icons-material/ExpandMore'
import FolderOutlinedIcon from '@mui/icons-material/FolderOutlined'
import HistoryIcon from '@mui/icons-material/History'
import MoreVertIcon from '@mui/icons-material/MoreVert'
import RefreshIcon from '@mui/icons-material/Refresh'
import SearchIcon from '@mui/icons-material/Search'
import StarIcon from '@mui/icons-material/Star'
import StorageIcon from '@mui/icons-material/Storage'
import TableChartOutlinedIcon from '@mui/icons-material/TableChartOutlined'
import TableViewOutlinedIcon from '@mui/icons-material/TableViewOutlined'
import ViewColumnOutlinedIcon from '@mui/icons-material/ViewColumnOutlined'
import { useSnackbar } from '../components/SnackbarContext'
import { flattenTree, keyOf, LEVELS, NodeState, TreeChild, TreeRow } from './explorerTree'
import { metadataCache } from './metadataCache'
import { qualifiedName } from './sql'
import { useWorkbenchStore } from './store'
import { useViewport } from './virtual'

interface ExplorerProps {
    onOpenQuery: (name: string, sql: string, run: boolean) => void
    // adds the statement on a new line of the open tab and runs it
    onAppendQuery: (name: string, sql: string) => void
    // shows the recently used tables in place of the catalog tree
    recentOnly: boolean
    onShowTree: () => void
}

type Access = 'queryable' | 'refused' | 'unknown'

const ROW_HEIGHT = 24
// ponytail: each table costs one statement, so very large schemas are listed unchecked;
// a server-side bulk check would be needed to cover them
const MAX_CHECKED_TABLES = 500

async function loadChildren(path: string[]): Promise<TreeChild[]> {
    switch (path.length) {
        case 0:
            return (await metadataCache.catalogs()).map((name) => ({ name }))
        case 1:
            return (await metadataCache.schemas(path[0])).map((name) => ({ name }))
        case 2:
            return metadataCache.tables(path[0], path[1])
        default:
            return metadataCache.columns(path[0], path[1], path[2])
    }
}

const isView = (type?: string) => Boolean(type?.includes('VIEW'))

const iconOf = (row: TreeRow) => {
    const sx = { fontSize: 16, color: 'text.secondary', flexShrink: 0 }
    switch (row.path.length) {
        case 1:
            return <StorageIcon sx={sx} />
        case 2:
            return <FolderOutlinedIcon sx={sx} />
        case 3:
            return isView(row.type) ? <TableViewOutlinedIcon sx={sx} /> : <TableChartOutlinedIcon sx={sx} />
        default:
            return <ViewColumnOutlinedIcon sx={sx} />
    }
}

interface MenuState {
    path: string[]
    type?: string
    anchor: { left: number; top: number }
}

/**
 * Catalog → schema → table → column tree. Each level is fetched only when its parent is
 * expanded, with the statements any Trino client would use, so it works with every connector.
 */
export const Explorer = ({ onOpenQuery, onAppendQuery, recentOnly, onShowTree }: ExplorerProps) => {
    const { showSnackbar } = useSnackbar()
    const checkTableAccess = useWorkbenchStore((state) => state.preferences.checkTableAccess)
    const favorites = useWorkbenchStore((state) => state.favorites)
    const recents = useWorkbenchStore((state) => state.recents)
    const { toggleFavorite, addRecent } = useWorkbenchStore.getState()
    const [nodes, setNodes] = useState<Record<string, NodeState>>({})
    const [expanded, setExpanded] = useState<Record<string, boolean>>({})
    const [access, setAccess] = useState<Record<string, Access>>({})
    const [search, setSearch] = useState('')
    const [menu, setMenu] = useState<MenuState | null>(null)
    const [reveal, setReveal] = useState<string | null>(null)
    const filter = useDeferredValue(search)
    const viewport = useViewport<HTMLDivElement>()
    // bumped by a full refresh, so that responses to requests made before it are dropped
    const generation = useRef(0)
    // read through a ref so that changing the setting does not reload the tree
    const checkAccess = useRef(checkTableAccess)
    checkAccess.current = checkTableAccess

    const load = useCallback((path: string[]) => {
        const key = keyOf(path)
        const current = generation.current
        setNodes((state) => ({ ...state, [key]: { ...state[key], loading: true, error: undefined } }))
        loadChildren(path).then(
            (children) => {
                if (current !== generation.current) return
                setNodes((state) => ({ ...state, [key]: { children } }))
                if (path.length !== 2 || !checkAccess.current || children.length > MAX_CHECKED_TABLES) return
                // Listing a table does not mean it can be read: a data source may refuse it only
                // when it is queried. So each table is read once, and shown only if that works.
                children.forEach((table) => {
                    const record = (result: Access) =>
                        current === generation.current &&
                        setAccess((state) => ({ ...state, [keyOf([...path, table.name])]: result }))
                    metadataCache.isQueryable(path[0], path[1], table.name).then(
                        (queryable) => record(queryable ? 'queryable' : 'refused'),
                        // no clear answer (timeout, busy cluster): show the table rather than hide it wrongly
                        () => record('unknown')
                    )
                })
            },
            (error: Error) =>
                current === generation.current && setNodes((state) => ({ ...state, [key]: { error: error.message } }))
        )
    }, [])

    useEffect(() => load([]), [load])

    const refresh = (path: string[]) => {
        metadataCache.invalidate(...path)
        if (path.length === 0) {
            generation.current++
            setExpanded({})
            setNodes({})
            setAccess({})
        } else {
            // forget everything loaded below the node
            const prefix = keyOf(path).slice(0, -1) + ','
            const below = (key: string) => key.startsWith(prefix)
            setNodes((state) => Object.fromEntries(Object.entries(state).filter(([key]) => !below(key))))
            setExpanded((state) => Object.fromEntries(Object.entries(state).filter(([key]) => !below(key))))
            setAccess((state) => Object.fromEntries(Object.entries(state).filter(([key]) => !below(key))))
        }
        load(path)
    }

    const expand = (path: string[]) => {
        const key = keyOf(path)
        setExpanded((state) => ({ ...state, [key]: true }))
        if (!nodes[key]?.children && !nodes[key]?.loading) load(path)
    }

    const toggle = (row: TreeRow) =>
        row.expanded ? setExpanded((state) => ({ ...state, [row.key]: false })) : expand(row.path)

    // expands the ancestors of a table and scrolls to it once it is listed
    const revealTable = (path: string[]) => {
        onShowTree()
        setSearch('')
        expand(path.slice(0, 1))
        expand(path.slice(0, 2))
        setReveal(keyOf(path))
    }

    const checked = (schemaPath: string[]) => {
        const count = nodes[keyOf(schemaPath)]?.children?.length ?? 0
        return checkTableAccess && count > 0 && count <= MAX_CHECKED_TABLES
    }

    const rows = useMemo(
        () =>
            flattenTree({
                nodes,
                expanded,
                filter,
                hidden: (path) => {
                    if (path.length !== 3 || !checked(path.slice(0, 2))) return false
                    const result = access[keyOf(path)]
                    return result !== 'queryable' && result !== 'unknown'
                },
                note: (path) => {
                    if (path.length !== 2 || !checked(path)) return undefined
                    const tables = nodes[keyOf(path)]?.children ?? []
                    const results = tables.map((table) => access[keyOf([...path, table.name])])
                    const pending = results.filter((result) => !result).length
                    const refused = results.filter((result) => result === 'refused').length
                    return (
                        [
                            pending > 0 && `Checking access: ${tables.length - pending} of ${tables.length}`,
                            refused > 0 && `${refused} hidden, not queryable`,
                        ]
                            .filter(Boolean)
                            .join(' · ') || undefined
                    )
                },
            }),
        // eslint-disable-next-line react-hooks/exhaustive-deps
        [nodes, expanded, filter, access, checkTableAccess]
    )

    useEffect(() => {
        if (!reveal) return
        const index = rows.findIndex((row) => row.key === reveal)
        if (index >= 0) {
            viewport.ref.current?.scrollTo({ top: Math.max(0, (index - 2) * ROW_HEIGHT) })
            setReveal(null)
        }
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [rows, reveal])

    const copy = (text: string) =>
        navigator.clipboard.writeText(text).then(
            () => showSnackbar('Copied', 'success'),
            () => showSnackbar('Clipboard is not available', 'error')
        )

    const tableActions = (path: string[], type?: string): [string, () => void][] => {
        const name = qualifiedName(...path)
        const table = path[2]
        const used = (action: () => void) => () => {
            addRecent(path)
            action()
        }
        return [
            ['Preview data', used(() => onAppendQuery(table, `SELECT * FROM ${name} LIMIT 100`))],
            ['Describe table', used(() => onOpenQuery(`${table} columns`, `DESCRIBE ${name}`, true))],
            [
                'Show DDL',
                used(() =>
                    metadataCache.ddl(path[0], path[1], table, type).then(
                        (ddl) => onOpenQuery(`${table} DDL`, ddl, false),
                        (error: Error) => showSnackbar(`Unable to show DDL: ${error.message}`, 'error')
                    )
                ),
            ],
            [
                'Generate SELECT query',
                used(() =>
                    metadataCache.columns(path[0], path[1], table).then(
                        (columns) => {
                            const list = columns.map((column) => `    ${qualifiedName(column.name)}`).join(',\n')
                            onOpenQuery(table, `SELECT\n${list}\nFROM ${name}\nLIMIT 100`, false)
                        },
                        (error: Error) => showSnackbar(`Unable to list columns: ${error.message}`, 'error')
                    )
                ),
            ],
        ]
    }

    const isFavorite = (path: string[]) => favorites.some((item) => keyOf(item) === keyOf(path))

    const menuItems = (): ReactNode[] => {
        if (!menu) return []
        const { path, type } = menu
        const item = (label: string, action: () => void) => (
            <MenuItem
                key={label}
                dense
                onClick={() => {
                    setMenu(null)
                    action()
                }}
            >
                {label}
            </MenuItem>
        )
        const items: ReactNode[] = []
        if (path.length === 3) {
            items.push(...tableActions(path, type).map(([label, action]) => item(label, action)))
            items.push(<Divider key="divider" />)
            items.push(
                item(isFavorite(path) ? 'Remove from favorites' : 'Add to favorites', () => toggleFavorite(path))
            )
        }
        if (path.length === 2) {
            items.push(
                item('Use as default schema', () => {
                    const { tabs, activeTabId, updateTab } = useWorkbenchStore.getState()
                    const tab = tabs.find((candidate) => candidate.id === activeTabId)
                    if (tab) updateTab(tab.id, { session: { ...tab.session, catalog: path[0], schema: path[1] } })
                })
            )
        }
        // a column is copied by its own name, everything else by its qualified name
        items.push(
            item(path.length === 4 ? 'Copy column name' : 'Copy qualified name', () =>
                copy(qualifiedName(...(path.length === 4 ? path.slice(3) : path)))
            )
        )
        if (path.length < 4) items.push(item(`Refresh ${LEVELS[path.length - 1]}`, () => refresh(path)))
        return items
    }

    const openMenu = (event: React.MouseEvent, row: TreeRow) => {
        event.preventDefault()
        event.stopPropagation()
        setMenu({ path: row.path, type: row.type, anchor: { left: event.clientX, top: event.clientY } })
    }

    // with a title the list is a section above the tree, without one it fills the panel
    const shortcuts = (icon: ReactNode, paths: string[][], title?: string) =>
        paths.length > 0 && (
            <Box
                sx={
                    title
                        ? {
                              borderBottom: 1,
                              borderColor: 'divider',
                              py: 0.5,
                              flexShrink: 0,
                              maxHeight: 132,
                              overflow: 'auto',
                          }
                        : { flex: 1, minHeight: 0, overflow: 'auto' }
                }
            >
                {title && (
                    <Typography
                        variant="caption"
                        color="text.secondary"
                        sx={{ px: 1, fontWeight: 600, letterSpacing: 0.4 }}
                    >
                        {title.toUpperCase()}
                    </Typography>
                )}
                {paths.map((path) => (
                    <Stack
                        key={keyOf(path)}
                        direction="row"
                        spacing={0.5}
                        role="button"
                        tabIndex={0}
                        title={`Show ${path.join('.')} in the tree. Right-click for actions.`}
                        onClick={() => revealTable(path)}
                        onKeyDown={(event) => event.key === 'Enter' && revealTable(path)}
                        onContextMenu={(event) => {
                            event.preventDefault()
                            setMenu({ path, anchor: { left: event.clientX, top: event.clientY } })
                        }}
                        sx={{
                            px: 1,
                            height: ROW_HEIGHT,
                            alignItems: 'center',
                            cursor: 'pointer',
                            '&:hover': { bgcolor: 'action.hover' },
                        }}
                    >
                        {icon}
                        <Typography noWrap sx={{ fontSize: 13 }}>
                            {path[2]}
                        </Typography>
                        <Typography noWrap variant="caption" color="text.secondary" sx={{ flexShrink: 2 }}>
                            {path[0]}.{path[1]}
                        </Typography>
                    </Stack>
                ))}
            </Box>
        )

    const { first, last } = viewport.range(ROW_HEIGHT, rows.length)

    return (
        <Box sx={{ display: 'flex', flexDirection: 'column', height: '100%', minHeight: 0 }}>
            {recentOnly &&
                (shortcuts(<HistoryIcon sx={{ fontSize: 14, color: 'text.secondary' }} />, recents) || (
                    <Typography variant="body2" color="text.secondary" sx={{ p: 1.5 }}>
                        Tables you preview or describe are listed here.
                    </Typography>
                ))}
            {/* the tree stays mounted so that it keeps its expanded nodes and scroll position */}
            <Box sx={{ display: recentOnly ? 'none' : 'flex', flexDirection: 'column', flex: 1, minHeight: 0 }}>
                <Stack direction="row" spacing={0.5} sx={{ px: 1, py: 0.5, alignItems: 'center', flexShrink: 0 }}>
                    <TextField
                        size="small"
                        fullWidth
                        variant="standard"
                        placeholder="Search loaded objects"
                        value={search}
                        onChange={(event) => setSearch(event.target.value)}
                        slotProps={{
                            htmlInput: { 'aria-label': 'Search data explorer' },
                            input: {
                                startAdornment: (
                                    <InputAdornment position="start">
                                        <SearchIcon sx={{ fontSize: 16 }} />
                                    </InputAdornment>
                                ),
                            },
                        }}
                    />
                    <Tooltip title="Refresh all metadata">
                        <IconButton size="small" aria-label="Refresh all metadata" onClick={() => refresh([])}>
                            <RefreshIcon sx={{ fontSize: 18 }} />
                        </IconButton>
                    </Tooltip>
                </Stack>
                {shortcuts(<StarIcon sx={{ fontSize: 14, color: 'warning.main' }} />, favorites, 'Favorites')}
                <Box
                    ref={viewport.ref}
                    role="tree"
                    aria-label="Catalogs"
                    onScroll={viewport.onScroll}
                    sx={{ flex: 1, minHeight: 0, overflow: 'auto' }}
                >
                    <Box sx={{ position: 'relative', height: rows.length * ROW_HEIGHT }}>
                        {rows.slice(first, last).map((row, offset) => {
                            const position = {
                                position: 'absolute',
                                top: (first + offset) * ROW_HEIGHT,
                                height: ROW_HEIGHT,
                                left: 0,
                                right: 0,
                            }
                            const indent = 6 + row.depth * 14
                            if (row.message !== undefined) {
                                return (
                                    <Typography
                                        key={row.key}
                                        noWrap
                                        variant="caption"
                                        title={row.message}
                                        color={row.error ? 'error' : 'text.secondary'}
                                        sx={{
                                            ...position,
                                            pl: `${indent + 20}px`,
                                            pr: 1,
                                            lineHeight: `${ROW_HEIGHT}px`,
                                        }}
                                    >
                                        {row.message}
                                    </Typography>
                                )
                            }
                            const leaf = row.path.length === LEVELS.length
                            return (
                                <Stack
                                    key={row.key}
                                    direction="row"
                                    spacing={0.5}
                                    role="treeitem"
                                    aria-expanded={leaf ? undefined : row.expanded}
                                    aria-level={row.depth + 1}
                                    tabIndex={0}
                                    title={row.type ? `${row.name} · ${row.type.toLowerCase()}` : row.name}
                                    onClick={() => !leaf && toggle(row)}
                                    onDoubleClick={() =>
                                        row.path.length === 3 && tableActions(row.path, row.type)[0][1]()
                                    }
                                    onContextMenu={(event) => openMenu(event, row)}
                                    onKeyDown={(event) => {
                                        if (event.key === 'Enter' && !leaf) toggle(row)
                                        if (event.key === 'ContextMenu' || (event.shiftKey && event.key === 'F10')) {
                                            const box = event.currentTarget.getBoundingClientRect()
                                            event.preventDefault()
                                            setMenu({
                                                path: row.path,
                                                type: row.type,
                                                anchor: { left: box.left + 40, top: box.bottom },
                                            })
                                        }
                                    }}
                                    sx={{
                                        ...position,
                                        pl: `${indent}px`,
                                        pr: 0.5,
                                        alignItems: 'center',
                                        cursor: leaf ? 'default' : 'pointer',
                                        '&:hover, &:focus-visible': { bgcolor: 'action.hover', outline: 'none' },
                                        '& .row-menu': { visibility: 'hidden' },
                                        '&:hover .row-menu, &:focus-within .row-menu': { visibility: 'visible' },
                                    }}
                                >
                                    {leaf ? (
                                        <Box sx={{ width: 16, flexShrink: 0 }} />
                                    ) : row.expanded ? (
                                        <ExpandMoreIcon sx={{ fontSize: 16, flexShrink: 0 }} />
                                    ) : (
                                        <ChevronRightIcon sx={{ fontSize: 16, flexShrink: 0 }} />
                                    )}
                                    {iconOf(row)}
                                    <Typography noWrap sx={{ fontSize: 13, flexGrow: 1, minWidth: 40 }}>
                                        {row.name}
                                    </Typography>
                                    {row.path.length === 3 && isFavorite(row.path) && (
                                        <StarIcon
                                            aria-label="Favorite"
                                            sx={{ fontSize: 13, color: 'warning.main', flexShrink: 0 }}
                                        />
                                    )}
                                    {(leaf || isView(row.type)) && (
                                        <Typography
                                            noWrap
                                            variant="caption"
                                            color="text.secondary"
                                            sx={{
                                                fontFamily: 'monospace',
                                                fontSize: 11,
                                                maxWidth: '50%',
                                                flexShrink: 1,
                                            }}
                                        >
                                            {row.type?.toLowerCase()}
                                        </Typography>
                                    )}
                                    <IconButton
                                        className="row-menu"
                                        size="small"
                                        aria-label={`Actions for ${row.name}`}
                                        onClick={(event) => openMenu(event, row)}
                                        sx={{ p: 0, flexShrink: 0 }}
                                    >
                                        <MoreVertIcon sx={{ fontSize: 16 }} />
                                    </IconButton>
                                </Stack>
                            )
                        })}
                    </Box>
                </Box>
            </Box>
            <Menu
                open={Boolean(menu)}
                onClose={() => setMenu(null)}
                anchorReference="anchorPosition"
                anchorPosition={menu?.anchor}
            >
                {menuItems()}
            </Menu>
        </Box>
    )
}
