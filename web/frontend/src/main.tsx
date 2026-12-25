import { t } from './i18n'
import { createRoot } from 'react-dom/client'
import { useState, useEffect, useRef, type ReactNode } from 'react'
import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query'
import * as Menu from '@radix-ui/react-dropdown-menu'
import * as Dialog from '@radix-ui/react-dialog'
import { Activity, ArrowLeftRight, CandlestickChart, Check, ChevronDown, CircleAlert, Database, Layers, Menu as MenuIcon,
  PanelTop, PieChart, Radar as RadarIcon, RefreshCw, Search, Settings2, SlidersHorizontal, Star, Waves, X,
  ChartScatter, ShieldHalf, Grid3X3, ChartPie, ChartNoAxesCombined, Scale, Clock3, Workflow, Server } from 'lucide-react'
import '@fontsource-variable/inter'
import './style.css'
import { Overview, Terminal, AssetView } from './MarketView'
import { Screener, Sectors, Defi, Compare } from './Research'
import { Orderflow, Options, Radar, Health, Operations } from './Signals'
import { Pipeline } from './Pipeline'
import { Momentum, Risk, Correlation, Portfolio } from './QuantViews'
import { Breadth, Exposure, Sessions } from './QuantLab'
import './glass.css'
import './workspace.css'
import './system.css'
import { Shader } from './Shader'
import { panTable } from './Board'
import { Coin, names } from './Coin'
import { Wave } from './Wave'
import type { PageProps, Snapshot } from './types'

const pages = {
  overview: ['Tổng quan thị trường', 'Market overview', PanelTop, Overview],
  terminal: ['Biểu đồ giá', 'Market terminal', CandlestickChart, Terminal],
  asset: ['Hồ sơ tài sản', 'Asset explorer', Layers, AssetView],
  screener: ['Bộ lọc tài sản', 'Quant screener', SlidersHorizontal, Screener],
  sectors: ['Phân tích ngành', 'Sector intelligence', PieChart, Sectors],
  defi: ['Chỉ số DeFi', 'DeFi fundamentals', Database, Defi],
  compare: ['So sánh tài sản', 'Relative performance', ArrowLeftRight, Compare],
  flow: ['Dòng tiền', 'Spot orderflow', Waves, Orderflow],
  breadth: ['Độ rộng và sức mạnh ngành', 'Quant · Market breadth', ChartNoAxesCombined, Breadth],
  exposure: ['Độ nhạy thị trường', 'Quant · Factor exposure', Scale, Exposure],
  sessions: ['Nhịp dòng tiền', 'Quant · Session clock', Clock3, Sessions],
  momentum: ['Động lượng thị trường', 'Quant · Momentum', ChartScatter, Momentum],
  risk: ['Rủi ro tài sản', 'Quant · Risk analytics', ShieldHalf, Risk],
  correlation: ['Tương quan tài sản', 'Quant · Correlation', Grid3X3, Correlation],
  portfolio: ['Mô phỏng danh mục', 'Quant · Portfolio lab', ChartPie, Portfolio],
  options: ['Quyền chọn', 'Deribit options', Activity, Options],
  radar: ['Radar cảnh báo', 'Anomaly radar', RadarIcon, Radar],
  health: ['Chất lượng dữ liệu', 'Data health', CircleAlert, Health],
  operations: ['Hệ thống vận hành', 'Operations', Server, Operations],
  pipeline: ['Luồng dữ liệu', 'Data flow', Workflow, Pipeline],
} as const
type Page = keyof typeof pages
const systemPages: Page[] = ['health','operations','pipeline']
const groups: [string, Page[]][] = [
  ['Thị trường',['terminal','asset','screener']],
  ['Phân tích',['sectors','defi','compare','flow']],
  ['Quant',['breadth','sessions','momentum','exposure','risk','correlation','portfolio']],
]
const pageFromURL = () => {
  const page = location.hash.slice(1)
  return Object.hasOwn(pages,page) ? page as Page : 'overview'
}

function Navigation({page}: {page:Page}) {
  const [opened,show]=useState<string|null>(null)
  const closeTimer=useRef<number|undefined>(undefined)
  const hovered=useRef<string|null>(null)
  const cancelClose=()=>window.clearTimeout(closeTimer.current)
  useEffect(()=>cancelClose,[])
  function dropdown(label:string, items:Page[], mobile=false) {
    function leave() {
      if(hovered.current!==label)return
      cancelClose()
      closeTimer.current=window.setTimeout(()=>show(current=>current===label?null:current),200)
    }
    return <Menu.Root key={label} modal={mobile} open={opened===label} onOpenChange={open=>{
      cancelClose()
      if(open)hovered.current=null
      show(current=>open?label:current===label?null:current)
    }}>
      <Menu.Trigger aria-label={label} className={mobile ? 'hamburger icon-btn' : items.includes(page) ? 'active' : ''}
        onPointerEnter={event=>{
          if(mobile||event.pointerType!=='mouse'||event.buttons)return
          cancelClose()
          hovered.current=label
          show(label)
        }}
        onPointerDown={event=>{
          if(event.pointerType==='mouse'&&opened===label&&hovered.current===label)event.preventDefault()
        }}
        onPointerLeave={leave}>
        {mobile ? <MenuIcon/> : <>{label}<ChevronDown size={13}/></>}
      </Menu.Trigger>
      <Menu.Portal><Menu.Content className="popover nav-menu" sideOffset={9} align="start"
        onPointerEnter={cancelClose} onPointerLeave={leave}
        onEscapeKeyDown={()=>{hovered.current=null}}
        onCloseAutoFocus={event=>{if(hovered.current)event.preventDefault()}}>
        {mobile && <div className="menu-label">{t('Hệ thống')}</div>}
        {items.map(id => {
          const [name, , Icon] = pages[id]
          return <Menu.Item key={id} asChild><a className={mobile && id==='overview'?'menu-break':''} href={'#'+id} aria-current={page===id?'page':undefined}><Icon size={17}/>{t(name)}</a></Menu.Item>
        })}
      </Menu.Content></Menu.Portal>
    </Menu.Root>
  }
  return <>
    {dropdown(t('Mở điều hướng'), [...systemPages,...(Object.keys(pages) as Page[]).filter(id=>!systemPages.includes(id))], true)}
    <a className="brand" href="#overview" aria-label="QuantVision"><img src="/mark.svg" alt=""/>QuantVision</a>
    <nav aria-label={t('Điều hướng chính')}>
      <a className={page==='overview'?'active':''} href="#overview">{t('Tổng quan')}</a>
      {groups.map(([label,items])=>dropdown(t(label), items))}
      <a href="#options" className={page==='options'?'active':''}>{t('Quyền chọn')}</a>
      <a href="#radar" className={page==='radar'?'active':''}>Radar</a>
      {dropdown(t('Hệ thống'),systemPages)}
    </nav>
  </>
}

function Modal({title, close, children}: {title:string; close:()=>void; children:ReactNode}) {
  const opener = useRef(document.activeElement)
  return <Dialog.Root open onOpenChange={open=>{if(!open)close()}}>
    <Dialog.Portal>
      <Dialog.Overlay className="overlay"/>
      <Dialog.Content className="dialog panel" aria-describedby={undefined}
        onOpenAutoFocus={e=>{
          const input = document.querySelector<HTMLInputElement>('.dialog input')
          if (input) { e.preventDefault(); input.focus() }
        }}
        onCloseAutoFocus={e=>{
          e.preventDefault()
          if (opener.current instanceof HTMLElement) opener.current.focus({preventScroll:true})
        }}>
        <div className="panel-head">
          <Dialog.Title>{title}</Dialog.Title>
          <Dialog.Close className="icon-btn" aria-label={t('Đóng')}><X size={19}/></Dialog.Close>
        </div>
        {children}
      </Dialog.Content>
    </Dialog.Portal>
  </Dialog.Root>
}

function SearchList({data,watchlist,toggleWatch,onSymbol,edit}:PageProps & {edit:boolean}) {
  const [term,setTerm] = useState('')
  const matches = data.assets.filter(a =>
    (a.symbol+' '+(names[a.symbol]??'')).toLowerCase().includes(term.trim().toLowerCase()))
  function select(s:string) { if(edit)toggleWatch(s); else onSymbol(s) }
  return <>
    <label className="search-input"><Search size={17}/>
      <input placeholder={t('Tìm BTC, Ethereum...')} aria-label={t('Tìm mã hoặc tên')} value={term}
        onChange={e=>setTerm(e.target.value)} onKeyDown={e=>{if(e.key==='Enter' && matches.length) select(matches[0].symbol)}}/>
    </label>
    <div className="results">
      {matches.length===0 && <p className="muted">{t('Không tìm thấy tài sản.')}</p>}
      {matches.map(({symbol:s,sector})=><div className="result" key={s}>
        <button onClick={()=>select(s)}><Coin symbol={s}/><b>{s}</b><span className="muted">{names[s]??sector}</span></button>
        <button className="icon-btn star" aria-label={t('Theo dõi')+' '+s} aria-pressed={watchlist.includes(s)} onClick={()=>toggleWatch(s)}>
          <Star size={17} fill={watchlist.includes(s)?'currentColor':'none'}/>
        </button>
      </div>)}
    </div>
  </>
}

const defaults = ['BTC','ETH','SOL','BNB','XRP','DOGE']
function stored<T,>(key:string, initial:T, check:(v:T)=>boolean) {
  try {
    const value = JSON.parse(localStorage.getItem('quantvision.'+key)??'null')
    if (check(value)) return value as T
  } catch { /* Browser storage can be disabled. */ }
  return initial
}

const themes = { glass:'Glass', gold:'Obsidian Gold', amethyst:'Amethyst', jade:'Jade' }
const accents = { auto:'Theo giao diện', blue:'Xanh lam', mint:'Xanh ngọc', purple:'Tím', amber:'Vàng' }
const backgrounds = {wave:'Sóng động',still:'Sóng tĩnh',plain:'Tối giản'}
const densities = {standard:'Tiêu chuẩn',compact:'Thu gọn'}
const languages = {vi:'Tiếng Việt',en:'English'}
const materials = {auto:'Theo giao diện',clear:'Trong',glass:'Kính',frost:'Kính mờ',solid:'Đặc'}
const shaders = {off:'Tắt',mesh:'Mesh Drift',fluted:'Kính sọc'}
const switches = {on:'Bật',off:'Tắt'}
const scrollbars = {hidden:'Ẩn',visible:'Hiện'}

function preference(key:string, options:Record<string,string>) {
  return stored(key,Object.keys(options)[0],v=>typeof v==='string' && Object.hasOwn(options,v))
}
const initial = {
  theme:preference('theme',themes), accent:preference('accent',accents),
  density:preference('density',densities), background:preference('background',backgrounds),
  language:preference('language',languages),
  material:preference('material',materials),shader:preference('shader',shaders),
  mirror:preference('mirror',switches),scrollbars:preference('scrollbars',scrollbars),
}
type Preferences = typeof initial
function applyPreferences({language,background,...style}:Preferences) {
  const root = document.documentElement
  root.lang = language
  Object.assign(root.dataset,style)
}
applyPreferences(initial)

function Appearance({prefs,update}:{prefs:Preferences;update:(change:Partial<Preferences>)=>void}) {
  function choices(key:keyof Preferences, label:string, items:Record<string,string>) {
    return <div className="setting-line">
      <span>{t(label)}</span>
      <div role="group" aria-label={t(label)} className={key==='accent'?'accent-picker':'tabs'}>
        {Object.entries(items).map(([id,name])=>
          <button key={id} lang={key==='language'?id:undefined} aria-pressed={prefs[key]===id}
            aria-label={t(name)} title={t(name)} onClick={()=>update({[key]:id})}>
            {key==='accent' ? <span data-accent={id}>{prefs[key]===id && <Check size={14}/>}</span> : t(name)}
          </button>)}
      </div>
    </div>
  }
  return <div className="appearance">
    <div className="look">
    {choices('language','Ngôn ngữ',languages)}
    <div className="theme-heading"><span>{t('Giao diện')}</span>
      <button className="text-link" onClick={()=>update({theme:'glass',accent:'auto',density:'standard',background:'wave',
        material:'auto',shader:'off',mirror:'on',scrollbars:'hidden'})}>
        {t('Đặt lại giao diện')}
      </button>
    </div>
    <div role="group" aria-label={t('Giao diện')} className="theme-picker">
      {Object.entries(themes).map(([id,name])=>
        <button key={id} aria-pressed={id===prefs.theme} onClick={()=>update({theme:id})}>
          <span className={'swatch '+id} aria-hidden="true"><i/><i/></span>
          {name}
        </button>)}
    </div>
    {choices('accent','Màu nhấn',accents)}
    {choices('density','Mật độ',densities)}
    {choices('background','Nền tiêu đề',backgrounds)}
    {choices('scrollbars','Thanh cuộn',scrollbars)}
    </div>
    <div className="effects">
      <div className="theme-heading"><span>{t('Xem trước')}</span><small>{themes[prefs.theme as keyof typeof themes]}</small></div>
      <div className="effect-preview" aria-hidden="true">
        <div className="sample"><span>QuantVision</span>
          <svg viewBox="0 0 195 35"><path d="M1 27 L26 14 40 18 62 9 84 21 104 15 122 19 152 5 174 12 194 2"/></svg>
        </div>
      </div>
      {choices('shader','Shader',shaders)}
      {choices('material','Chất liệu',materials)}
      {choices('mirror','Phản chiếu',switches)}
      <small>{t('Kéo tay nắm trên thẻ để đổi vị trí. Nhấn tay nắm để xem cách sắp xếp.')}</small>
    </div>
  </div>
}

async function fetchSnapshot({signal}:{signal:AbortSignal}):Promise<Snapshot> {
  const response = await fetch('/api/dashboard',{signal})
  if (!response.ok) throw new Error((await response.json()).detail)
  return response.json()
}

function App() {
  const [page,setPage] = useState<Page>(pageFromURL)
  const [prefs,setPrefs] = useState(initial)
  const {background,theme,accent} = prefs
  function update(change:Partial<Preferences>) {
    const next = {...prefs,...change}
    applyPreferences(next)
    setPrefs(next)
  }
  const [chosen,setChosen] = useState('BTC')
  const [modal,open] = useState<'search'|'settings'|'watch'|null>(null)
  const [watchlist,watch] = useState(()=>stored('watch',defaults,v=>Array.isArray(v)&&v.every(s=>typeof s==='string')))
  const [storageError,setStorageError] = useState(false)
  const {data,dataUpdatedAt,isFetching,isError,refetch,error} = useQuery({queryKey:['snapshot'],queryFn:fetchSnapshot,
    retry:1,staleTime:60_000,refetchInterval:query=> query.state.data?.preview === false ? 60_000 : false})
  const [heading,kicker,,View] = pages[page]
  const title = t(heading)
  useEffect(()=>{
    document.title = title+' · QuantVision'
    const hash = () => {setPage(pageFromURL());open(null);window.scrollTo(0,0)}
    function shortcut(e:KeyboardEvent) {
      if ((e.ctrlKey||e.metaKey) && e.key.toLowerCase()==='k') { e.preventDefault(); open('search') }
    }
    window.addEventListener('hashchange',hash)
    window.addEventListener('keydown',shortcut)
    return () => {window.removeEventListener('hashchange',hash);window.removeEventListener('keydown',shortcut)}
  },[title])
  useEffect(()=>{
    try {
      localStorage.setItem('quantvision.watch',JSON.stringify(watchlist))
      for (const [key,value] of Object.entries(prefs)) {
        localStorage.setItem('quantvision.'+key,JSON.stringify(value))
      }
    } catch {setStorageError(true)}
  },[watchlist,prefs])
  if (!data) return <div className="loading" role="status"><img src="/mark.svg" width="50" alt="QuantVision"/>
    {isError ? <><h2>{t('Không thể tải dữ liệu')}</h2><span className="muted">{t(error.message)}</span>
      <button className="btn" onClick={()=>refetch()}>{t('Thử lại')}</button></> : t('Đang tải dữ liệu thị trường…')}</div>
  const symbol = data.assets.some(a=>a.symbol===chosen) ? chosen : data.assets[0].symbol
  const props:PageProps & {readAt:number} = {data,symbol,watchlist,readAt:dataUpdatedAt,
    onSymbol:s=>{setChosen(s); if(!['flow','terminal','asset','overview','risk','momentum','sessions','exposure'].includes(page)) location.hash='asset'},
    toggleWatch:s=>watch(list=>list.includes(s)?list.filter(v=>v!==s):[...list,s]),
  }

  return <>
    {prefs.shader!=='off' && <Shader mode={prefs.shader} accent={theme+accent}/>}
    <header><div className="container-wide topbar">
      <Navigation page={page}/>
      <div className="tools">
        <button className="search-btn" aria-label={t('Tìm tài sản')} onClick={()=>open('search')}>
          <Search size={17}/><span>{t('Tìm kiếm')}</span><kbd>Ctrl K</kbd>
        </button>
        <button className="icon-btn" title={t('Danh sách theo dõi')} aria-label={t('Danh sách theo dõi')} onClick={()=>open('watch')}><Star size={19}/></button>
        <button className="icon-btn" aria-label={t('Cài đặt')} onClick={()=>open('settings')}><Settings2 size={20}/></button>
      </div>
    </div></header>
    <main className="container-wide">
      <div className="hero">
        {background!=='plain' && <Wave animated={background==='wave'} palette={theme+accent}/>}
        <div key={page} className="page-title"><div className="eyebrow kicker">{systemPages.includes(page) ? 'QuantVision · '+t('Hệ thống') : prefs.language==='en' ? 'QuantVision · '+(kicker.startsWith('Quant')?'Quant':'Crypto & DeFi') : kicker}</div><h1>{title}</h1></div>
        <div className="source-tools">
          <a className="source" href="#health" title={t('Nguồn và chất lượng dữ liệu')}>
            <i/>{data.preview?'Gold preview':'Serving'}<span/> <time dateTime={data.release}>{t('Giá ngày')} {data.release.split('-').reverse().join('/')} UTC</time>
          </a>
          <button className="icon-btn reload" aria-label={t('Tải lại dữ liệu')} disabled={isFetching} onClick={()=>refetch()}>
            {isFetching?<RefreshCw className="spin" size={16}/>:<RefreshCw size={16}/>}
          </button>
        </div>
      </div>
      {systemPages.includes(page) && <div className="system-tabs" role="navigation" aria-label={t('Hệ thống')}>
        {systemPages.map(id=>{
          const [label,,Icon]=pages[id]
          return <a key={id} href={'#'+id} aria-current={page===id?'page':undefined}><Icon size={16}/>{t(label)}</a>
        })}
      </div>}
      {isError && <p role="alert" className="warning">{t('Không thể làm mới. Đang hiển thị lần tải thành công gần nhất.')}</p>}
      {storageError && <p className="warning">{t('Trình duyệt chặn lưu tùy chọn. Các thay đổi chỉ có hiệu lực trong tab này.')}</p>}
      <div className="page" key={page} onPointerDown={panTable} onPointerMove={e=>{
        if(prefs.mirror!=='on'||e.pointerType!=='mouse'||e.buttons)return
        const panel=(e.target as Element).closest<HTMLElement>('.kpi,.panel')
        if(!panel)return
        const rect=panel.getBoundingClientRect()
        panel.style.setProperty('--gleam-x',e.clientX-rect.left+'px')
        panel.style.setProperty('--gleam-y',e.clientY-rect.top+'px')
      }}>
        {page==='overview' || page==='terminal' ?
          <View {...props} editWatch={()=>open('watch')}/> : <View {...props}/>}
      </div>
      <footer><span>QuantVision · Crypto & DeFi</span>
        <a href="#health"><Activity size={15}/> {t('Chất lượng dữ liệu')}</a>
      </footer>
    </main>
    {modal && <Modal title={modal==='settings'?t('Cài đặt'):modal==='watch'?t('Danh sách theo dõi'):t('Tìm tài sản')} close={()=>open(null)}>
      {modal==='settings' ? <>
        <Appearance prefs={prefs} update={update}/>
        <div className="pref-row"><div><b>{t('Theo dõi')} {watchlist.length} {t('mã')}</b><small>{t('Được lưu trong trình duyệt này')}</small></div>
          <button className="btn" onClick={()=>watch(defaults)}>{t('Về mặc định')}</button></div>
        <a className="pref-row" href="#health" onClick={()=>open(null)}><Activity size={18}/>{t('Nguồn và chất lượng dữ liệu')}</a>
      </> : <SearchList {...props} edit={modal==='watch'} onSymbol={s=>{setChosen(s);open(null);location.hash='asset'}}/>}
    </Modal>}
  </>
}

const client = new QueryClient()
createRoot(document.getElementById('root')!).render(<QueryClientProvider client={client}><App/></QueryClientProvider>)
