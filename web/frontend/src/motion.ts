import { useLayoutEffect, useRef } from 'react'

let preference: MediaQueryList | undefined
export function motionAllowed() {
  preference ??= matchMedia('(prefers-reduced-motion: no-preference)')
  return document.documentElement.dataset.motion !== 'off' && preference.matches
}

// Animate the highlight only. The controls stay put for focus and hit testing.
export function useSlidingMarker<T extends HTMLElement = HTMLDivElement>() {
  const group = useRef<T>(null)
  const previous = useRef<HTMLElement|null>(null)
  useLayoutEffect(()=>{
    const from = previous.current
    const to = group.current?.querySelector<HTMLElement>(':scope > :is(.active,[aria-pressed=true],[aria-current=page])') ?? null
    previous.current = to
    if (!from || !to || from===to || !from.isConnected || !motionAllowed() || !to.offsetWidth) return
    to.style.setProperty('--from-x', (from.offsetLeft-to.offsetLeft)+'px')
    to.style.setProperty('--from-y', (from.offsetTop-to.offsetTop)+'px')
    to.style.setProperty('--from-width', String(from.offsetWidth/to.offsetWidth))
  })
  return group
}
