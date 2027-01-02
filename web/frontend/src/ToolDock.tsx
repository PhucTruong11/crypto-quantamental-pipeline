import { useEffect, useRef, useState } from 'react'
import { Calculator, Download, Palette, Plus, Scan, Minimize, NotebookPen, PanelBottom, PanelRight, Sparkles, X } from 'lucide-react'
import { t } from './i18n'
import { Coin } from './Coin'
import { price } from './format'
import type { Snapshot } from './types'
import './tools.css'

export type DialogName='search'|'settings'|'watch'|'colors'|'notes'|'csv'|'convert'|'copilot'
const notesKey='quantvision.notes'

export function Notes() {
  const [error,setError]=useState(false)
  const [text,setText]=useState(()=>{
    try {return localStorage.getItem(notesKey)??''} catch {return ''}
  })
  return <>
    <textarea className="quick-notes" aria-label={t('Ghi chú nhanh')} value={text}
      placeholder={t('Ghi lại ý tưởng hoặc việc cần kiểm tra…')} rows={8}
      onChange={e=>{
        setText(e.target.value)
        try {localStorage.setItem(notesKey,e.target.value);setError(false)} catch {setError(true)}
      }}/>
    {error?<p role="alert" className="warning">{t('Không thể lưu ghi chú. Hãy sao chép trước khi đóng.')}</p>
      :<small>{t('Tự lưu trên trình duyệt này')}</small>}
  </>
}

export function Converter({data,symbol}:{data:Snapshot;symbol:string}) {
  const [asset,setAsset]=useState(symbol)
  const [amount,setAmount]=useState('1')
  const [inUSDT,setInUSDT]=useState(false)
  const close=data.bars.find(b=>b.symbol===asset && b.day===data.release)?.close
  const rate=close && Number.isFinite(close) && close>0 ? close : null
  const value=Number(amount.replace(',','.'))
  const result=rate && (inUSDT?value/rate:value*rate)
  const valid=/^(?:\d+[.,]?\d*|[.,]\d+)$/.test(amount) && Number.isFinite(result)
  const converted=valid && result!=null ? result.toLocaleString('en-US',{useGrouping:false,maximumSignificantDigits:12}) : ''
  function field(usdt:boolean) {
    const unit=usdt?'USDT':asset
    return <label>
      <span><Coin symbol={unit} size={22}/>{unit}</span>
      <input inputMode="decimal" value={usdt===inUSDT?amount:converted} placeholder="—"
        aria-invalid={usdt===inUSDT && !!amount && !!rate && !valid}
        onChange={e=>{setInUSDT(usdt);setAmount(e.target.value)}}/>
    </label>
  }
  return <div className="converter">
    <select aria-label={t('Chọn tài sản')} value={asset} onChange={e=>setAsset(e.target.value)}>
      {data.assets.map(a=><option key={a.symbol}>{a.symbol}</option>)}
    </select>
    <p>{t('Đóng cửa')} Binance · {data.release} UTC</p>
    {field(false)}{field(true)}
    <p role="status">{!rate?t('Thiếu nến'):amount && !valid?t('Nhập số không âm.'):'1 '+asset+' ≈ '+price(rate)+' USDT'}</p>
  </div>
}

type DockProps={
  open:(dialog:DialogName)=>void
  focused:boolean;toggleFocus:()=>void
  horizontal:boolean;rotate:()=>void
}

export function ToolDock({open,focused,toggleFocus,horizontal,rotate}:DockProps) {
  const [mobile]=useState(()=>matchMedia('(max-width:1060px)'))
  const [expanded,expand]=useState(!mobile.matches)
  const toggle=useRef<HTMLButtonElement>(null)
  const dock=useRef<HTMLDivElement>(null)
  useEffect(()=>{
    const resize=()=>expand(!mobile.matches)
    const outside=(e:PointerEvent)=>{
      if(mobile.matches&&!dock.current?.contains(e.target as Node))expand(false)
    }
    mobile.addEventListener('change',resize)
    document.addEventListener('pointerdown',outside)
    return ()=>{
      mobile.removeEventListener('change',resize)
      document.removeEventListener('pointerdown',outside)
    }
  },[mobile])
  function collapseMobile(){
    if(mobile.matches){toggle.current?.focus();expand(false)}
  }
  function show(dialog:DialogName){
    collapseMobile()
    open(dialog)
  }
  const direction=t(horizontal?'Xếp dọc':'Xếp ngang')
  return <div className="tool-dock" ref={dock} role="group" aria-label={t('Thanh công cụ')}
    onKeyDown={e=>{if(e.key==='Escape'){expand(false);toggle.current?.focus()}}}>
    <button className="dock-toggle" ref={toggle} aria-expanded={expanded} aria-controls="dock-actions"
      aria-label={t(expanded?'Thu gọn thanh công cụ':'Mở thanh công cụ')} onClick={()=>expand(!expanded)}>
      {expanded?<X size={18}/>:<Plus size={20}/>}
    </button>
    <div id="dock-actions" hidden={!expanded}>
      <button aria-label={t('Trợ lý AI')} onClick={()=>show('copilot')}><Sparkles size={18}/></button>
      <button aria-label={t('Quy đổi nhanh')} onClick={()=>show('convert')}><Calculator size={18}/></button>
      <button aria-label={t('Ghi chú nhanh')} onClick={()=>show('notes')}><NotebookPen size={18}/></button>
      <button aria-label={t('Xuất CSV')} onClick={()=>show('csv')}><Download size={18}/></button>
      <i aria-hidden/>
      <button aria-label={t('Chỉnh màu nến và đường giá')} onClick={()=>show('colors')}><Palette size={18}/></button>
      <button aria-label={t(focused?'Thoát chế độ tập trung':'Chế độ tập trung')} aria-pressed={focused}
        onClick={()=>{collapseMobile();toggleFocus()}}>{focused?<Minimize size={18}/>:<Scan size={18}/>}</button>
      <button className="dock-rotate" aria-label={direction} onClick={rotate}>
        {horizontal?<PanelRight size={17}/>:<PanelBottom size={17}/>}
      </button>
    </div>
  </div>
}
