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
    let frame = 0, last = -1000
    function draw(time: number) {
      if (animated && !reduce.matches) frame = requestAnimationFrame(draw)
      if (time - last < 55) return
      last = time
      const width = canvas.clientWidth, height = canvas.clientHeight
      const scale = Math.min(2, devicePixelRatio)
      if (canvas.width !== Math.round(width * scale) || canvas.height !== Math.round(height * scale)) {
        canvas.width = Math.round(width * scale)
        canvas.height = Math.round(height * scale)
        ctx.setTransform(scale,0,0,scale,0,0)
      }
      ctx.clearRect(0,0,width,height)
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
          ctx.fillRect(i+z*8, y*height, size, size)
        }
      }
    }
    const start = () => { cancelAnimationFrame(frame); last = -1000; draw(0) }
    const observer = new ResizeObserver(start)
    observer.observe(canvas)
    reduce.addEventListener('change', start)
    return () => { cancelAnimationFrame(frame); observer.disconnect(); reduce.removeEventListener('change', start) }
  }, [animated,palette])
  return <canvas ref={host} className="wave" aria-hidden="true"/>
}
