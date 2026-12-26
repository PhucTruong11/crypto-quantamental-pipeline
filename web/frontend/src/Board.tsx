import { useLayoutEffect, useRef, useState, type ReactNode, type PointerEvent } from 'react'
import { GripHorizontal, ArrowLeft, ArrowRight, RotateCcw } from 'lucide-react'
import { t } from './i18n'
import { motionAllowed } from './motion'

export function Board({id,children,className='',wideFrom=Infinity}:{
  id:string; children:ReactNode[]; className?:string; wideFrom?:number
}) {
  const key='quantvision.tab.layout.'+id
  const defaults=children.map((_,i)=>i)
  const [order,setOrder]=useState<number[]>(()=>{
    try {
      const saved=JSON.parse(sessionStorage.getItem(key)??'null')
      if(Array.isArray(saved) && saved.length===defaults.length && defaults.every(i=>saved.includes(i))) return saved
    } catch { /* Storage may be disabled. */ }
    return defaults
  })
  const [open,setOpen]=useState<number|null>(null)
  const [error,setError]=useState(false)
  const board=useRef<HTMLDivElement>(null)
  const drag=useRef<{x:number;y:number;active:boolean;target:HTMLElement|null}|null>(null)
  const positions=useRef(new Map<HTMLElement,DOMRect>())
  const slides=useRef<Animation[]>([])

  function stopSlides() {
    for(const slide of slides.current) slide.cancel()
    slides.current=[]
  }

  useLayoutEffect(()=>{
    for(const [tile,before] of positions.current) {
      const after=tile.getBoundingClientRect()
      const dx=before.left-after.left,dy=before.top-after.top
      if(!dx&&!dy) continue
      slides.current.push(tile.animate([
        {transform:'translate('+dx+'px,'+dy+'px)'},{transform:'none'},
      ],{id:'board-reorder',duration:250,easing:'cubic-bezier(.22,1,.36,1)'}))
    }
    positions.current.clear()
    return stopSlides
  },[order])

  function move(from:number,to:number) {
    const next=to===-1?defaults:[...order]
    if(to!==-1) next.splice(to,0,...next.splice(from,1))
    if(motionAllowed()) {
      // Capture the release position before clearing the pointer's transform.
      for(const tile of board.current!.querySelectorAll<HTMLElement>(':scope > .tile')) {
        positions.current.set(tile,tile.getBoundingClientRect())
      }
    }
    setOrder(next)
    setOpen(null)
    try { sessionStorage.setItem(key,JSON.stringify(next)) } catch { setError(true) }
    requestAnimationFrame(()=>board.current?.querySelector<HTMLButtonElement>('[data-slot="'+order[from]+'"] .grip')?.focus())
  }

  function track(e:PointerEvent<HTMLButtonElement>) {
    const d=drag.current
    if(!d) return
    const dx=e.clientX-d.x,dy=e.clientY-d.y
    if(!d.active && Math.hypot(dx,dy)<5) return
    d.active=true
    const tile=e.currentTarget.parentElement!
    tile.classList.add('moving')
    tile.style.transform='translate('+dx+'px,'+dy+'px)'
    const over=document.elementFromPoint(e.clientX,e.clientY)?.closest<HTMLElement>('.tile')
    d.target?.classList.remove('drop')
    d.target=over && over.parentElement===board.current ? over : null
    d.target?.classList.add('drop')
    const scroll=e.clientY<44?-22:e.clientY>innerHeight-44?22:0
    if(scroll) {
      const before=scrollY
      window.scrollBy(0,scroll)
      d.y-=scrollY-before
    }
  }
  function end(button:HTMLButtonElement,from:number,commit:boolean) {
    const d=drag.current
    if(!d) return
    drag.current=null
    const tile=button.parentElement!
    if(commit && d.target) move(from,order.indexOf(Number(d.target.dataset.slot)))
    else if(commit && !d.active) setOpen(open===order[from]?null:order[from])
    tile.style.transform=''
    tile.classList.remove('moving')
    d.target?.classList.remove('drop')
  }
  const hint=t('Kéo để di chuyển hoặc nhấn để sắp xếp')
  return <div className={'board '+className} data-board={id} ref={board}
    data-reverse={order.indexOf(1)<order.indexOf(0)}>
    {order.map((slot,i)=><div key={slot} data-slot={slot} className={slot>=wideFrom?'tile wide':'tile'}
      onBlur={e=>{if(!e.currentTarget.contains(e.relatedTarget)) setOpen(null)}}>
      <button className="grip" aria-expanded={open===slot} title={hint} aria-label={hint+' · '+(i+1)}
        onPointerDown={e=>{
          if(e.button!==0 || !e.isPrimary) return
          stopSlides()
          e.currentTarget.setPointerCapture(e.pointerId)
          drag.current={x:e.clientX,y:e.clientY,active:false,target:null}
        }}
        onPointerMove={track}
        onPointerUp={e=>end(e.currentTarget,i,true)}
        onLostPointerCapture={e=>end(e.currentTarget,i,false)}
        onClick={e=>{if(e.detail===0) setOpen(open===slot?null:slot)}}
        onKeyDown={e=>{
          if(e.key==='Escape') {end(e.currentTarget,i,false);setOpen(null)}
          if(drag.current||!['ArrowLeft','ArrowRight','ArrowUp','ArrowDown'].includes(e.key))return
          e.preventDefault()
          const to=i+(['ArrowLeft','ArrowUp'].includes(e.key)?-1:1)
          if(to>=0&&to<order.length)move(i,to)
        }}><GripHorizontal size={18}/></button>
      {open===slot && <div className="tile-actions">
        <button disabled={!i} aria-label={t('Đưa lên trước')} onClick={()=>move(i,i-1)}><ArrowLeft size={16}/></button>
        <button onClick={()=>move(i,-1)} aria-label={t('Đặt lại bố cục')}><RotateCcw size={16}/></button>
        <button disabled={i===order.length-1} aria-label={t('Đưa ra sau')} onClick={()=>move(i,i+1)}><ArrowRight size={16}/></button>
      </div>}
      {children[slot]}
    </div>)}
    {error&&<small className="wide" role="alert">{t('Không thể lưu thay đổi. Bạn có thể mất thay đổi khi tải lại trang.')}</small>}
  </div>
}

// Preserve native touch scrolling, selection with Shift and clicks on controls.
export function panTable(e:PointerEvent<HTMLElement>) {
  if(e.pointerType!=='mouse'||e.button!==0||e.shiftKey)return
  const target=e.target as Element
  const wrap=target.closest<HTMLElement>('.table-wrap')
  if(!wrap||wrap.scrollWidth<=wrap.clientWidth||target.closest('button,a,input,select'))return
  const start=e.clientX, left=wrap.scrollLeft
  e.preventDefault()
  wrap.setPointerCapture(e.pointerId)
  wrap.onpointermove=event=>{wrap.scrollLeft=left+start-event.clientX}
  wrap.onlostpointercapture=()=>{wrap.onpointermove=null;wrap.onlostpointercapture=null}
}
