import { useLayoutEffect, useState, type ReactNode } from 'react'
import { ChevronLeft, ChevronRight, type LucideIcon } from 'lucide-react'
import { t } from './i18n'
import { pricePeriods } from './market'
import type { Snapshot } from './types'
import { motionAllowed, useSlidingMarker } from './motion'

// Keep MAX aligned with the snapshot when the user refreshes without reloading the tab.
export function usePriceWindow(data:Snapshot,initial:number,base=[30,60,90],countCandles=false) {
  const [choice,setChoice]=useState(initial)
  const periods=pricePeriods(data,base,countCandles)
  const period=periods.includes(choice)?choice:periods.at(-1)!
  return [period,setChoice,periods] as const
}

export function SlidingTabs({children,label,periods=false}:{children:ReactNode;label?:string;periods?:boolean}) {
  const marker=useSlidingMarker()
  return <div ref={marker} className={periods?'tabs sliding periods':'tabs sliding'}
    role={label?'group':undefined} aria-label={label}>{children}</div>
}

type Tabs = {
  label:string
  items:[string,LucideIcon,string?][]
  selected:number
  onSelect?:(index:number)=>void
}

export function SectionTabs({label,items,selected,onSelect}:Tabs) {
  const marker=useSlidingMarker()
  const [overflow,setOverflow]=useState(false)
  const [start,setStart]=useState(true)
  const [end,setEnd]=useState(false)
  const measure=(row:HTMLDivElement)=>{
    setStart(row.scrollLeft<2)
    setEnd(row.scrollWidth-row.clientWidth-row.scrollLeft<2)
  }
  useLayoutEffect(()=>{
    const row=marker.current!
    const observer=new ResizeObserver(()=>{
      // Compare with the entire available width, including the space used by arrows.
      const last=row.lastElementChild as HTMLElement
      setOverflow(last.offsetLeft+last.offsetWidth>row.parentElement!.clientWidth+1)
      const current=row.children[selected] as HTMLElement
      const left=current.offsetLeft, right=left+current.offsetWidth
      if(left<row.scrollLeft || right>row.scrollLeft+row.clientWidth) {
        row.scrollLeft=(left+right-row.clientWidth)/2
      }
      measure(row)
    })
    observer.observe(row)
    for(const item of row.children) observer.observe(item)
    return ()=>observer.disconnect()
  },[marker,selected,items.length])
  function scroll(direction:number){
    const row=marker.current!
    row.scrollBy({left:direction*row.clientWidth*.8,behavior:motionAllowed()?'smooth':'instant'})
  }
  return <div className="section-nav" role={onSelect?'group':'navigation'} aria-label={t(label)}>
    {overflow&&<button className="section-arrow" disabled={start} aria-label={t('Cuộn sang trái')} onClick={()=>scroll(-1)}><ChevronLeft size={17}/></button>}
    <div className="system-tabs" ref={marker} onScroll={e=>measure(e.currentTarget)}>
      {items.map(([name,Icon,id],i)=>{
        const content=<><Icon size={16} aria-hidden/>{t(name)}</>
        return id ? <a key={id} href={'#'+id} aria-current={selected===i?'page':undefined}>{content}</a>
          : <button key={name} aria-pressed={selected===i} onClick={()=>onSelect?.(i)}>{content}</button>
      })}
    </div>
    {overflow&&<button className="section-arrow" disabled={end} aria-label={t('Cuộn sang phải')} onClick={()=>scroll(1)}><ChevronRight size={17}/></button>}
  </div>
}
