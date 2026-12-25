import { useEffect, useRef } from 'react'
import { init, use } from 'echarts/core'
import { LineChart, BarChart, CandlestickChart } from 'echarts/charts'
import { DataZoomComponent, GridComponent, LegendComponent, MarkLineComponent,
  TooltipComponent, AxisPointerComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import type { EChartsOption, EChartsType } from 'echarts'

use([CanvasRenderer, GridComponent, TooltipComponent, AxisPointerComponent, LegendComponent,
  LineChart, BarChart, CandlestickChart, DataZoomComponent, MarkLineComponent])

export function Chart({option, height = 300, label, points, onPick}: {
  option: EChartsOption; height?:number; label:string; points?:string[]; onPick?:(name:string)=>void
}) {
  const host = useRef<HTMLDivElement>(null)
  const chart = useRef<EChartsType | null>(null)
  const cursor = useRef<number | null>(null)
  const readout = useRef<HTMLSpanElement>(null)
  useEffect(() => {
    const el = host.current!
    const axis = { axisLine:{show:false}, axisLabel:{color:'#aab8ce',fontSize:11},
      axisTick:{show:false}, splitLine:{lineStyle:{color:'#85869428',type:'dashed'}} }
    const instance = init(el, {
      color: ['#e5c38a','#56cda6','#7ba3dc','#dc8992','#b8a3f0'],
      textStyle:{fontFamily:'Inter Variable, sans-serif',color:'#a7a7ac'},
      categoryAxis:axis, valueAxis:axis, timeAxis:axis,
      legend:{textStyle:{color:'#a7a7ac'}},
      tooltip:{backgroundColor:'#1b1c20',borderColor:'#38393e',textStyle:{color:'#f6f5f4',fontSize:12}},
    })
    chart.current = instance
    const observer = new ResizeObserver(() => instance.resize())
    observer.observe(el)
    return () => { observer.disconnect(); instance.dispose() }
  }, [])
  useEffect(() => {
    cursor.current = null
    if (readout.current) readout.current.textContent = ''
    chart.current?.setOption({animation:false, ...option}, {notMerge:true})
  }, [option])
  useEffect(() => {
    if (!onPick || !chart.current) return
    const instance = chart.current
    function pick({name}:{name?:string}) { if (name) onPick?.(name) }
    instance.on('click',pick)
    return () => { instance.off('click',pick) }
  }, [onPick])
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
