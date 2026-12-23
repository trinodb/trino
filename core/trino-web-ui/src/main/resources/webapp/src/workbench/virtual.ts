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
import { useEffect, useRef, useState } from 'react'

/** Tracks the scroll position and height of a scrolling element, to render only the rows in view. */
export function useViewport<T extends HTMLElement>() {
    const ref = useRef<T>(null)
    const [scrollTop, setScrollTop] = useState(0)
    const [height, setHeight] = useState(400)
    useEffect(() => {
        const element = ref.current
        if (!element) return
        const observer = new ResizeObserver(() => setHeight(element.clientHeight))
        observer.observe(element)
        return () => observer.disconnect()
    }, [])
    const range = (rowHeight: number, count: number, overscan = 12) => ({
        first: Math.max(0, Math.floor(scrollTop / rowHeight) - overscan),
        last: Math.min(count, Math.ceil((scrollTop + height) / rowHeight) + overscan),
    })
    return { ref, range, onScroll: (event: React.UIEvent<T>) => setScrollTop(event.currentTarget.scrollTop) }
}
