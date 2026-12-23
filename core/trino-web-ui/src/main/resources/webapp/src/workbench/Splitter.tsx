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
import { Box } from '@mui/material'

interface SplitterProps {
    // 'vertical' is a vertical bar between side-by-side panels
    orientation: 'vertical' | 'horizontal'
    label: string
    // called while dragging with the pointer movement, in pixels, since the drag started
    onDrag: (delta: number) => void
    onEnd?: () => void
    onStart?: () => void
}

export const Splitter = ({ orientation, label, onDrag, onStart, onEnd }: SplitterProps) => {
    const vertical = orientation === 'vertical'
    const start = (event: React.PointerEvent) => {
        event.preventDefault()
        onStart?.()
        const origin = vertical ? event.clientX : event.clientY
        const move = (moveEvent: PointerEvent) => onDrag((vertical ? moveEvent.clientX : moveEvent.clientY) - origin)
        const stop = () => {
            window.removeEventListener('pointermove', move)
            window.removeEventListener('pointerup', stop)
            onEnd?.()
        }
        window.addEventListener('pointermove', move)
        window.addEventListener('pointerup', stop)
    }
    return (
        <Box
            role="separator"
            aria-orientation={orientation}
            aria-label={label}
            onPointerDown={start}
            sx={{
                flexShrink: 0,
                [vertical ? 'width' : 'height']: 4,
                cursor: vertical ? 'col-resize' : 'row-resize',
                bgcolor: 'divider',
                touchAction: 'none',
                transition: 'background-color 120ms',
                '&:hover, &:active': { bgcolor: 'secondary.main' },
            }}
        />
    )
}
