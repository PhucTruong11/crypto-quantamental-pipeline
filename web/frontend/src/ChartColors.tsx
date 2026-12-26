import { createContext, useContext, useMemo, useState, type ReactNode } from 'react'
import { RotateCcw } from 'lucide-react'
import './chart-colors.css'

const presets = {
  Classic: {up:'#26a69a',down:'#ef5350',line:'#669aff',sma7:'#ffc66d',sma30:'#c392ff'},
  Arctic: {up:'#6bd8ff',down:'#ff9a62',line:'#a0ecff',sma7:'#ffe085',sma30:'#ff99bd'},
  Neon: {up:'#8dedac',down:'#f77abd',line:'#c19cff',sma7:'#56deff',sma30:'#ffce69'},
}
export type ChartPalette = typeof presets.Classic & {wickUp:string;wickDown:string}
type Overrides = Partial<ChartPalette>
const storageKey = 'quantvision.tab.chartColors'
const settings = createContext<{values:Overrides; save:(next:Overrides)=>void; error:boolean} | null>(null)

function loadColors():Overrides {
  try {
    const saved = JSON.parse(sessionStorage.getItem(storageKey) ?? '{}')
    const keys = [...Object.keys(presets.Classic),'wickUp','wickDown']
    return Object.fromEntries(keys.filter(k=>typeof saved?.[k]==='string' && /^#[\da-f]{6}$/i.test(saved[k]))
      .map(k=>[k,saved[k]]))
  } catch { return {} }
}

export function ChartColorProvider({children}:{children:ReactNode}) {
  const [values,setValues] = useState(loadColors)
  const [error,setError] = useState(false)
  function save(next:Overrides) {
    setValues(next)
    try {
      sessionStorage.setItem(storageKey,JSON.stringify(next))
      setError(false)
    } catch { setError(true) }
  }
  return <settings.Provider value={{values,save,error}}>{children}</settings.Provider>
}

export function useChartPalette():ChartPalette {
  const {values} = useContext(settings)!
  const theme = getComputedStyle(document.documentElement)
  const read = (name:string)=>theme.getPropertyValue('--'+name).trim()
  const line=read('gold'), sma7=read('sma7'), sma30=read('sma30'), up=read('up'), down=read('down')
  // Only explicit overrides stay fixed when the theme changes.
  return useMemo(()=>({up,down,line,sma7,sma30,wickUp:values.up??up,wickDown:values.down??down,...values}),
    [values,up,down,line,sma7,sma30])
}

function Preview({colors:c}:{colors:ChartPalette}) {
  const sample = [69,58,41,51,63,47,46,28,39,54,46,32,19,31,23]
  return <svg aria-hidden="true" className="chart-sample" viewBox="0 0 440 110">
    <path d="M0 22H440M0 48H440M0 74H440M220 0V110" stroke="var(--line)" strokeDasharray="3 4"/>
    {sample.slice(1).map((y,i)=>{
      const rise=y<sample[i], top=Math.min(y,sample[i]), height=Math.abs(y-sample[i])
      const edge=rise?c.wickUp:c.wickDown, body=rise?c.up:c.down
      return <g key={i} transform={'translate('+(19+14*i)+' 0)'}>
        <path stroke={edge} d={'M0 '+(top-7)+'v'+(height+14)}/>
        <rect x="-4" y={top} width="8" height={height} fill={body} stroke={edge}/>
        <rect x="-4" y={102-height} width="8" height={height} fill={body} opacity=".55"/>
      </g>
    })}
    <g transform="translate(220 12)" fill="none" strokeWidth="2" strokeLinejoin="round">
      <polyline stroke={c.line} points={sample.map((y,i)=>(12+i*14)+','+y).join(' ')}/>
      <path stroke={c.sma7} d="M12 72Q40 48 65 55T113 41T152 45T208 29"/>
      <path stroke={c.sma30} strokeDasharray="5 4" d="M12 79Q73 60 113 60T208 42"/>
    </g>
  </svg>
}

export function ChartColors() {
  const {values,save,error}=useContext(settings)!
  const colors=useChartPalette()
  const en=document.documentElement.lang==='en'
  function swatch(key:keyof ChartPalette,label:string) {
    return <label className="chart-swatch">
      <i style={{background:colors[key]}}/>{colors[key].toUpperCase()}
      <input type="color" aria-label={label} value={colors[key]}
        onChange={e=>save({...values,[key]:e.target.value})}/>
    </label>
  }
  return <div className="chart-colors">
    <Preview colors={colors}/>
    <div className="chart-presets">
      {Object.entries(presets).map(([name,p])=>
        <button key={name} aria-pressed={Object.entries(p).every(([k,v])=>colors[k as keyof ChartPalette]===v)
          && colors.wickUp===p.up && colors.wickDown===p.down} onClick={()=>save(p)}>
          <span>{[p.up,p.down,p.line].map(color=><i key={color} style={{background:color}}/>)}</span>{name}
        </button>)}
    </div>
    <div className="chart-pairs">
      <b>{en?'Candles':'Nến'}</b><small>{en?'Up':'Tăng'}</small><small>{en?'Down':'Giảm'}</small>
      <span>{en?'Body':'Thân nến'}</span>
      {swatch('up',en?'Up body':'Thân nến tăng')}{swatch('down',en?'Down body':'Thân nến giảm')}
      <span>{en?'Border & wick':'Viền và râu'}</span>
      {swatch('wickUp',en?'Up border and wick':'Viền và râu nến tăng')}
      {swatch('wickDown',en?'Down border and wick':'Viền và râu nến giảm')}
    </div>
    <div className="chart-lines">
      <div>{en?'Price line':'Đường giá'}{swatch('line',en?'Price line':'Đường giá')}</div>
      <div>SMA 7{swatch('sma7','SMA 7')}</div>
      <div>SMA 30{swatch('sma30','SMA 30')}</div>
    </div>
    <div className="chart-reset">
      <button className="text-link" onClick={()=>save({})}><RotateCcw size={15}/>{en?'Use theme colors':'Dùng màu giao diện'}</button>
      {error ? <small role="alert">{en?'Changes may be lost on reload.':'Thay đổi có thể mất khi tải lại trang.'}</small> :
        <small>{en?'Saved until you close this tab':'Lưu đến khi đóng tab này'}</small>}
    </div>
  </div>
}
