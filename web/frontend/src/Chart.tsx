import { useEffect, useRef } from 'react'
import { motionAllowed } from './motion'
import { init, use } from 'echarts/core'
import { LineChart, BarChart, CandlestickChart } from 'echarts/charts'
import { DataZoomComponent, GridComponent, LegendComponent, MarkLineComponent,
  TooltipComponent, AxisPointerComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import type { EChartsOption, EChartsType } from 'echarts'

use([CanvasRenderer, GridComponent, TooltipComponent, AxisPointerComponent, LegendComponent,
  LineChart, BarChart, CandlestickChart, DataZoomComponent, MarkLineComponent])

const isNoir = () => globalThis.document?.documentElement.dataset.theme === 'noir'

// Canvas series and the corresponding HTML legends must share the same colors.
export function noirPalette() {
  if (!isNoir()) return
  const style = getComputedStyle(document.documentElement)
  const read = (name:string) => style.getPropertyValue('--'+name).trim()
  const up = read('up'), down = read('down'), text = read('text')
  return { up, down, text, surface:read('surface'), line:read('line'), muted:read('muted'),
    series:[up,text,'#7896b5','#d2b892','#8bbcb0','#c0a9ce',down,'#d79f9f'] }
}

export function Chart({option, height = 300, label, points, onPick}: {
  option: EChartsOption; height?:number; label:string; points?:string[]; onPick?:(name:string)=>void
}) {
  const host = useRef<HTMLDivElement>(null)
  const chart = useRef<EChartsType | null>(null)
  const entering = useRef(true)
  const cursor = useRef<number | null>(null)
  const readout = useRef<HTMLSpanElement>(null)
  const noir = isNoir()
  useEffect(() => {
    const el = host.current!
    const palette = noirPalette()
    const axis = { axisLine:{show:false}, axisLabel:{color:palette?.muted??'#aab8ce',fontSize:11},
      axisTick:{show:false}, splitLine:{lineStyle:{color:palette?.line??'#85869428',type:'dashed'}} }
    const instance = init(el, {
      color: palette?.series ?? ['#e5c38a','#56cda6','#7ba3dc','#dc8992','#b8a3f0'],
      textStyle:{fontFamily:'Inter Variable, sans-serif',color:palette?.muted??'#a7a7ac'},
      categoryAxis:axis, valueAxis:axis, timeAxis:axis,
      candlestick:{animation:false},
      legend:{textStyle:{color:palette?.muted??'#a7a7ac'}},
      tooltip:{backgroundColor:palette?.surface??'#1b1c20',borderColor:palette?.line??'#38393e',
        textStyle:{color:palette?.text??'#f6f5f4',fontSize:12}},
    })
    chart.current = instance
    entering.current = true
    const observer = new ResizeObserver(() => {
      if (el.clientWidth !== instance.getWidth() || el.clientHeight !== instance.getHeight()) instance.resize()
    })
    observer.observe(el)
    return () => { observer.disconnect(); instance.dispose() }
  }, [noir])
  useEffect(() => {
    cursor.current = null
    if (readout.current) readout.current.textContent = ''
    const animation = entering.current && motionAllowed()
    // Zoom can add new bars. Only animate marks during the initial draw.
    chart.current?.setOption({...option, animation, animationEasing:'cubicInOut',
      animationDuration:()=>entering.current ? 460 : 0, animationDurationUpdate:0}, {notMerge:true})
    entering.current = false
  }, [option,noir])
  useEffect(() => {
    if (!onPick || !chart.current) return
    const instance = chart.current
    function pick({name}:{name?:string}) { if (name) onPick?.(name) }
    instance.on('click',pick)
    return () => { instance.off('click',pick) }
  }, [onPick,noir])
  return <>
    <div role="img" aria-label={label} ref={host} style={{height,width:'100%',minWidth:0}}
      tabIndex={points ? 0 : undefined}
      onBlur={()=>{
        cursor.current = null
        chart.current?.dispatchAction({type:'hideTip'})
      }}
      onKeyDown={event=>{
        if (!points || !['ArrowLeft','ArrowRight'].includes(event.key)) return
        event.preventDefault()
        const delta = event.key==='ArrowLeft' ? -1 : 1
        const zoom = chart.current?.getOption().dataZoom
        const range = Array.isArray(zoom) ? zoom[0] : null
        const start = range?.startValue ?? 0, end = range?.endValue ?? points.length-1
        const i = cursor.current==null ? (delta<0 ? end : start) : cursor.current+delta
        cursor.current = Math.min(end,Math.max(start,i))
        readout.current!.textContent = points[cursor.current]
        chart.current?.dispatchAction({type:'showTip',seriesIndex:0,dataIndex:cursor.current})
      }}/>
    {points && <span ref={readout} className="sr-only" aria-live="polite"/>}
  </>
}
