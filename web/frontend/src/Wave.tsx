import { useEffect, useRef } from 'react'

// Each row follows the same surface at a slightly different phase and depth.
export function Wave({animated,palette}: {animated:boolean;palette:string}) {
  const host = useRef<HTMLCanvasElement>(null)
  useEffect(() => {
    const canvas = host.current!
    const ctx = canvas.getContext('2d')!
    const reduce = matchMedia('(prefers-reduced-motion: reduce)')
    const accent = getComputedStyle(canvas).getPropertyValue('--gold').trim()
    const glass = palette==='glassauto'
    const noir = palette.startsWith('noir')
    let frame = 0, last = -1000, visible = false
    const hero = canvas.parentElement!
    let targetX = 0, targetY = 0, focusX = 0, focusY = 0, strength = 0, hovering = false
    function follow(event: PointerEvent) {
      if (!visible || !animated || reduce.matches || event.pointerType !== 'mouse') return
      const bounds = canvas.getBoundingClientRect()
      targetX = event.clientX - bounds.left
      targetY = event.clientY - bounds.top
      hovering = targetX >= 0 && targetX <= bounds.width
      if (!strength) { focusX = targetX; focusY = targetY }
    }
    function leave() { hovering = false }
    function dot(x: number, y: number, size: number) {
      if (strength) {
        const dx = (x - focusX) / 158, dy = (y - focusY) / 118
        const lift = strength * Math.max(0, 1 - dx*dx - dy*dy) ** 2
        y -= lift * 10
        size += lift * .6
      }
      ctx.fillRect(x, y, size, size)
    }
    function draw(time: number) {
      if (!visible) return
      if (animated && !reduce.matches) frame = requestAnimationFrame(draw)
      if (time - last < 32) return
      last = time
      if (hovering || strength) {
        focusX += (targetX - focusX) * .32
        focusY += (targetY - focusY) * .32
        strength += ((hovering ? 1 : 0) - strength) * .2
        if (strength < .005) strength = 0
      }
      const width = canvas.clientWidth, height = canvas.clientHeight
      const scale = Math.min(2, devicePixelRatio)
      if (canvas.width !== Math.round(width * scale) || canvas.height !== Math.round(height * scale)) {
        canvas.width = Math.round(width * scale)
        canvas.height = Math.round(height * scale)
        ctx.setTransform(scale,0,0,scale,0,0)
      }
      ctx.clearRect(0,0,width,height)
      if (noir) {
        // Fold a field of stable, unevenly spaced dots into a slow monochrome wave.
        const t = time / 4500
        const drift = .7*Math.sin(t)
        ctx.fillStyle = '#fff'
        for (let row=0; row<36; row++) {
          const z = row/35 - .5
          ctx.globalAlpha = .12 + .52 * Math.exp(-z*z*36)
          for (let i=0; i<width; i+=6) {
            const seed = Math.sin(i*17 + row*91) * 43758.5
            const scatter = seed - Math.floor(seed) - .5
            const x = i / width
            const y = .5 + .18*Math.sin(8*x + drift + z*2)
              + .11*Math.cos(15*x - t*.55 - z) + z*(.45 + .32*Math.cos(x*11 + t))
            const size = 1.25 + scatter
            dot(i + scatter*5, y*height + scatter*(7 + 80*z*z), size)
          }
        }
        return
      }
      const phase = Math.sin(time / 7000) * .55
      for (let j=0; j<48; j++) {
        const z = j/47
        ctx.fillStyle = glass ? `rgb(${110+Math.round(88*z)},${235-Math.round(68*z)},255)` : accent
        ctx.globalAlpha = .23 + .53 * Math.pow(Math.cos(z*5), 4)
        const size = 1.1 + z * .48
        for (let i=0; i<width; i+=5) {
          const x = i / width
          const y = .49 + .23 * Math.sin(10*x - 1.4 + z*2.6 + phase)
            + .10 * Math.cos(17*x + z*1.5 - phase) + (z-.5)*(.50 + .18*Math.sin(x*9))
          dot(i+z*8, y*height, size)
        }
      }
    }
    const start = () => {
      cancelAnimationFrame(frame)
      if (!visible || reduce.matches) { hovering = false; strength = 0 }
      last = -1000
      draw(animated && !reduce.matches ? performance.now() : 0)
    }
    const observer = new ResizeObserver(start)
    const viewport = new IntersectionObserver(([entry])=>{visible=entry.isIntersecting;start()})
    observer.observe(canvas)
    viewport.observe(canvas)
    hero.addEventListener('pointermove', follow)
    hero.addEventListener('pointerleave', leave)
    reduce.addEventListener('change', start)
    return () => {
      cancelAnimationFrame(frame)
      observer.disconnect()
      viewport.disconnect()
      hero.removeEventListener('pointermove', follow)
      hero.removeEventListener('pointerleave', leave)
      reduce.removeEventListener('change', start)
    }
  }, [animated,palette])
  return <canvas ref={host} className="wave" aria-hidden="true"/>
}
