import { useEffect, useRef, useState } from 'react'
import { ArrowUpRight, Search, Star, X, type LucideIcon } from 'lucide-react'
import { Coin, names } from './Coin'
import { t } from './i18n'
import type { PageProps } from './types'
import './search.css'

type Destination = {id:string; label:string; icon:LucideIcon; aliases?:string[]}
type SearchProps = PageProps & {edit:boolean; destinations:Destination[]; onPage:(id:string)=>void}
const normalize = (value:string) => value.trim().toLowerCase().normalize('NFD')
  .replace(/\p{M}/gu,'').replaceAll('đ','d').replace(/\s+/g,' ')

export function SearchList({data,watchlist,toggleWatch,onSymbol,edit,destinations,onPage}:SearchProps) {
  const [term,setTerm] = useState('')
  const [scope,setScope] = useState('all')
  const [selected,setSelected] = useState('')
  const input = useRef<HTMLInputElement>(null)
  const results = useRef<HTMLDivElement>(null)
  const query = normalize(term)
  const watched = new Set(watchlist)
  const assets = data.assets.filter(({symbol})=>normalize(symbol+' '+(names[symbol]??'')).includes(query))
  const pages = destinations.filter(({label,id,aliases=[]})=>
    [label,t(label),id,...aliases].some(value=>normalize(value).includes(query)))
  const rank = (s:string) => (s.toLowerCase()===query ? 4 : query && s.toLowerCase().startsWith(query) ? 2 : 0)
    + Number(watched.has(s))
  assets.sort((a,b)=>rank(b.symbol)-rank(a.symbol))
  const rows = [...(scope==='pages'?[]:assets), ...(edit||scope==='assets'?[]:pages)]
  const key = (item:typeof rows[number]) => 'symbol' in item ? item.symbol : item.id
  const active = Math.max(0,rows.findIndex(item=>key(item)===selected))
  function run(item:typeof rows[number]) {
    if ('symbol' in item) {
      if (!edit) return onSymbol(item.symbol)
      setSelected(item.symbol)
      toggleWatch(item.symbol)
    } else onPage(item.id)
  }
  function filter(value:string, next=scope) {
    setTerm(value)
    setScope(next)
    setSelected('')
    input.current?.focus()
  }
  useEffect(()=>{
    results.current?.children[active]?.scrollIntoView({block:'nearest'})
  },[active,scope,query])
  const options = [
    ['all',t('Tất cả'),assets.length+pages.length],
    ['assets',t('Các mã'),assets.length],
    ['pages',t('Trang'),pages.length],
  ] as const
  return <div className="palette" onKeyDown={e=>{
    if(e.nativeEvent.isComposing || !rows.length || (e.key!=='ArrowDown' && e.key!=='ArrowUp'))return
    e.preventDefault()
    input.current?.focus()
    setSelected(key(rows[(active+(e.key==='ArrowDown'?1:-1)+rows.length)%rows.length]))
  }}>
    <div className="search-input"><Search size={17}/>
      <input ref={input} placeholder={t(edit?'Tìm BTC, Ethereum...':'Tìm mã, tên hoặc trang…')}
        aria-label={t('Tìm mã hoặc tên')} value={term} onChange={e=>filter(e.target.value)}
        role="combobox" aria-autocomplete="list" aria-haspopup="grid" aria-expanded="true" aria-controls="palette-results"
        aria-activedescendant={rows.length?'palette-row-'+active:undefined}
        onKeyDown={e=>{
          if(!e.nativeEvent.isComposing && e.key==='Enter' && rows.length)run(rows[active])
        }}/>
      {term && <button className="icon-btn" aria-label={t('Xóa tìm kiếm')} onClick={()=>filter('')}><X size={15}/></button>}
    </div>
    {edit ? <div className="watch-count" role="status"><Star size={15} fill="currentColor"/>
      {t('Đang theo dõi')} <b>{data.assets.filter(a=>watched.has(a.symbol)).length} / {data.assets.length}</b>
    </div> : <div className="tabs" role="group" aria-label={t('Phạm vi tìm kiếm')}>
      {options.map(([id,label,count])=><button key={id} aria-pressed={scope===id} onClick={()=>filter(term,id)}>
        {label}<span>{count}</span>
      </button>)}
    </div>}
    <div ref={results} className="results" id="palette-results" role="grid" aria-label={t('Kết quả')}>
      {rows.map((row,i)=>{
        const symbol = 'symbol' in row ? row.symbol : ''
        const saved = watched.has(symbol)
        return <div className="result" role="row" id={'palette-row-'+i} key={key(row)} aria-selected={i===active}
          onFocus={()=>setSelected(key(row))}>
          <div role="gridcell">
            <button tabIndex={i===active?0:-1} onClick={()=>run(row)}>
              {'symbol' in row ? <><Coin symbol={symbol} size={26}/><b>{symbol}</b>
                <span className="muted">{names[symbol]??row.sector}</span></> :
                <><span className="page-icon"><row.icon size={16}/></span><b>{t(row.label)}</b></>}
            </button>
          </div>
          <div role="gridcell">
            {symbol ? <button className="icon-btn star" tabIndex={i===active?0:-1} aria-label={t('Theo dõi')+' '+symbol} aria-pressed={saved}
              onClick={()=>{setSelected(symbol);toggleWatch(symbol)}}><Star size={17} fill={saved?'currentColor':'none'}/></button>
              : <ArrowUpRight className="muted" size={16}/>}
          </div>
        </div>
      })}
    </div>
    {!rows.length && <p className="muted" role="status">{t('Không có kết quả. Thử từ khóa khác.')}</p>}
    <div className="palette-help" aria-hidden="true"><kbd>↑</kbd><kbd>↓</kbd>{t('Di chuyển')}
      <kbd>Enter</kbd>{edit?t('Theo dõi'):t('Mở')}<kbd>Esc</kbd>{t('Đóng')}
    </div>
  </div>
}
