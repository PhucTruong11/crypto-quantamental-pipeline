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
import type { ChartPeriod } from './types'
import { Overview, Terminal, AssetView } from './MarketView'
import { Screener, Sectors, Defi, Compare } from './Research'
import { Orderflow, Options, Radar, Health, Operations } from './Signals'
import { Pipeline } from './Pipeline'
import { Momentum, Risk, Correlation, Portfolio } from './QuantViews'
import { Breadth, Exposure, Sessions } from './QuantLab'
import { Drivers } from './Drivers'
import './glass.css'
import './workspace.css'
import './system.css'
import './overview.css'
import { Shader } from './Shader'
import { panTable } from './Board'
import { SearchList } from './SearchList'
import { SectionTabs } from './SectionTabs'
import { ChartColorProvider, ChartColors } from './ChartColors'
import { ToolDock, Notes, Converter, type DialogName } from './ToolDock'
import { Copilot } from './Copilot'
import { CsvExport } from './CsvExport'
import { Wave } from './Wave'
import { motionAllowed, useSlidingMarker } from './motion'
import './motion.css'
import './noir.css'
import type { PageProps } from './types'
import { fetchSnapshot, freshnessWarnings } from './snapshot'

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
  drivers: ['Dòng tiền & DeFi', 'Quant · Order flow & DeFi', Activity, Drivers],
  momentum: ['Động lượng thị trường', 'Quant · Momentum', ChartScatter, Momentum],
  risk: ['Rủi ro tài sản', 'Quant · Risk analytics', ShieldHalf, Risk],
  correlation: ['Tương quan tài sản', 'Quant · Correlation', Grid3X3, Correlation],
  portfolio: ['Mô phỏng danh mục', 'Quant · Portfolio lab', ChartPie, Portfolio],
  options: ['Quyền chọn', 'Deribit options', Activity, Options],
  radar: ['Radar theo giờ', 'Hourly baseline', RadarIcon, Radar],
  health: ['Chất lượng dữ liệu', 'Data health', CircleAlert, Health],
  operations: ['Hệ thống vận hành', 'Operations', Server, Operations],
  pipeline: ['Luồng dữ liệu', 'Data flow', Workflow, Pipeline],
} as const
type Page = keyof typeof pages
const destinations = Object.entries(pages).map(([id,[label,alias,icon]])=>({id,label,icon,aliases:[alias]}))
const systemPages: Page[] = ['health','operations','pipeline']
const shortcuts = [
  ['overview','Tổng quan'],['terminal','Biểu đồ'],['screener','Bộ lọc'],['momentum','Quant'],['health','Hệ thống'],
] as const
const groups: [string, Page[]][] = [
  ['Thị trường',['terminal','asset','screener']],
  ['Phân tích',['sectors','defi','compare','flow']],
  ['Quant',['breadth','sessions','drivers','momentum','exposure','risk','correlation','portfolio']],
]
const sections:[string,Page[]][]=[
  ['Thị trường',['overview',...groups[0][1]]],...groups.slice(1),['Hệ thống',systemPages],
]
const tabLabels:Partial<Record<Page,string>>={
  overview:'Tổng quan',breadth:'Độ rộng',sessions:'Nhịp dòng tiền',exposure:'Độ nhạy',
  momentum:'Động lượng',risk:'Rủi ro',correlation:'Tương quan',portfolio:'Danh mục',
}
const pageFromURL = () => {
  const page = location.hash.slice(1)
  if (page === 'pulse') return 'radar'
  return Object.hasOwn(pages,page) ? page as Page : 'overview'
}

function Navigation({page}: {page:Page}) {
  const marker=useSlidingMarker<HTMLElement>()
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
    <nav ref={marker} aria-label={t('Điều hướng chính')}>
      <a className={page==='overview'?'active':''} href="#overview">{t('Tổng quan')}</a>
      {groups.map(([label,items])=>dropdown(t(label), items))}
      <a href="#options" className={page==='options'?'active':''}>{t('Quyền chọn')}</a>
      <a href="#radar" className={page==='radar'?'active':''}>Radar</a>
      {dropdown(t('Hệ thống'),systemPages)}
    </nav>
  </>
}

function Modal({visible, title, close, children}: {visible:boolean; title:string; close:()=>void; children:ReactNode}) {
  const opener = useRef<Element|null>(null)
  return <Dialog.Root open={visible} onOpenChange={open=>{if(!open)close()}}>
    <Dialog.Portal>
      <Dialog.Overlay className="overlay"/>
      <Dialog.Content className="dialog panel" aria-describedby={undefined}
        onOpenAutoFocus={e=>{
          opener.current = document.activeElement
          const input = document.querySelector<HTMLElement>('.dialog input[type=search],.dialog .search-input input,.dialog textarea')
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

const defaults = ['BTC','ETH','SOL','BNB','XRP','DOGE']
const watchKey = 'quantvision.watch'
function readWatchlist() {
  try {
    const list = JSON.parse(localStorage.getItem(watchKey)??'null')
    if (Array.isArray(list) && list.every(s=>typeof s==='string')) return list as string[]
  } catch { /* Browser storage can be disabled. */ }
  return defaults
}

// A new window with an opener inherits a copy of its session storage.
const tabPrefix = 'quantvision.tab.'
if (window.opener && history.length===1 &&
    (performance.getEntriesByType('navigation')[0] as PerformanceNavigationTiming | undefined)?.type==='navigate') {
  try {
    for (const key of Object.keys(sessionStorage)) {
      if (key.startsWith(tabPrefix)) sessionStorage.removeItem(key)
    }
  } catch { /* Fall back to in-memory settings. */ }
}
function stored<T,>(key:string, initial:T, check:(v:T)=>boolean) {
  try {
    const value = JSON.parse(sessionStorage.getItem(tabPrefix+key)??'null')
    if (check(value)) return value as T
  } catch { /* Browser storage can be disabled. */ }
  return initial
}

const themes = { glass:'Glass', noir:'Noir', gold:'Obsidian Gold', eclipse:'Eclipse', seafoam:'Seafoam' }
const defaultTheme = 'noir'
const accents = { auto:'Theo giao diện', blue:'Xanh lam', mint:'Xanh ngọc', purple:'Tím', amber:'Vàng' }
const backgrounds = {wave:'Sóng động',still:'Sóng tĩnh',plain:'Tối giản'}
const densities = {standard:'Tiêu chuẩn',compact:'Thu gọn'}
const languages = {vi:'Tiếng Việt',en:'English'}
const materials = {auto:'Theo giao diện',clear:'Trong',glass:'Kính',frost:'Kính mờ',solid:'Đặc'}
const shaders = {off:'Tắt',mesh:'Mesh Drift',fluted:'Kính sọc'}
const switches = {on:'Bật',off:'Tắt'}
const motions = {auto:'Theo hệ thống',off:'Tắt'}
const scrollbars = {hidden:'Ẩn',visible:'Hiện'}

function preference(key:string, options:Record<string,string>, fallback=Object.keys(options)[0]) {
  return stored(key,fallback,v=>typeof v==='string' && Object.hasOwn(options,v))
}
const effects = {material:'glass',shader:'mesh'}
const initial = {
  theme:preference('theme',themes,defaultTheme), accent:preference('accent',accents),
  density:preference('density',densities), background:preference('background',backgrounds),
  language:preference('language',languages),
  material:preference('material',materials,effects.material),shader:preference('shader',shaders,effects.shader),
  mirror:preference('mirror',switches),scrollbars:preference('scrollbars',scrollbars),
  motion:preference('motion',motions),
  focus:preference('focus',switches,'off'),
  dock:preference('dock',{right:'Xếp dọc',bottom:'Xếp ngang'}),
}
type Preferences = typeof initial
function applyPreferences({language,background,...style}:Preferences) {
  const root = document.documentElement
  root.lang = language
  Object.assign(root.dataset,style)
}
applyPreferences(initial)

function Appearance({prefs,update,editColors}:{prefs:Preferences;update:(change:Partial<Preferences>)=>void;editColors:()=>void}) {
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
      <button className="text-link" onClick={()=>update({theme:defaultTheme,accent:'auto',density:'standard',background:'wave',
        ...effects,mirror:'on',scrollbars:'hidden',motion:'auto',focus:'off',dock:'right'})}>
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
      {choices('motion','Chuyển động',motions)}
      <button className="btn edit-colors" onClick={editColors}><CandlestickChart size={16}/>{t('Màu biểu đồ')}</button>
      <small>{t('Kéo tay nắm trên thẻ để đổi vị trí. Nhấn tay nắm để xem cách sắp xếp.')}</small>
    </div>
  </div>
}

function FreshnessNotice({cutoffs}:{cutoffs:Record<string,string>}) {
  const [now,setNow]=useState(Date.now)
  useEffect(()=>{
    const timer=window.setInterval(()=>setNow(Date.now()),30000)
    return ()=>window.clearInterval(timer)
  },[])
  const issues=freshnessWarnings(cutoffs,now)
  if (!issues.length) return null
  return <p role="status" className="warning">
    {t('Dữ liệu trễ hoặc thiếu mốc hợp lệ')} · {issues.map(scope=>{
      const value=Date.parse(cutoffs[scope])
      const stamp=Number.isFinite(value)?new Date(value).toISOString().slice(0,16).replace('T',' ')+' UTC':'—'
      return scope.toUpperCase()+' '+stamp
    }).join(' · ')}
  </p>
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
  const [chosen,setChosen] = useState(()=>stored('symbol','BTC',v=>typeof v==='string'))
  const [chartDays,setChartDays] = useState(()=>stored<ChartPeriod>('chartDays',90,v=>v==='4H'||v==='1D'||[0,7,30,90,180,365].includes(v)))
  const [studies,setStudies] = useState(()=>stored('studies',[7],v=>Array.isArray(v)&&v.every(n=>n===7||n===30)))
  const [candleMode,setCandleMode] = useState(()=>stored<boolean|null>('candleMode',null,v=>typeof v==='boolean'))
  const quickMarker=useSlidingMarker()
  const [modal,setModal] = useState<DialogName>('search')
  const [visible,setVisible] = useState(false)
  function open(next:typeof modal|null) {
    if(next) setModal(next)
    setVisible(next!==null)
  }
  const [watchlist,setWatchlist] = useState(readWatchlist)
  const [storageError,setStorageError] = useState(false)
  function saveWatchlist(next:string[]) {
    setWatchlist(next)
    try { localStorage.setItem(watchKey,JSON.stringify(next)) } catch { setStorageError(true) }
  }
  useEffect(()=>{
    function syncWatchlist(event:StorageEvent) {
      if (event.key===watchKey) setWatchlist(readWatchlist())
    }
    window.addEventListener('storage',syncWatchlist)
    return ()=>window.removeEventListener('storage',syncWatchlist)
  },[])
  const view = visible && modal==='csv' ? 'full'
    : page==='overview'||page==='terminal' ? (typeof chartDays==='number' && (chartDays>90||chartDays===0) ? 'full' : 'overview')
    : page==='options' ? 'options' : page==='flow'||page==='radar' ? 'orderflow'
    : page==='defi' ? 'history' : 'full'
  const {data,dataUpdatedAt,isFetching,isError,refetch,error} = useQuery({queryKey:['snapshot',view],queryFn:fetchSnapshot,
    select:result=>result.snapshot,
    retry:1,staleTime:60_000,refetchInterval:query=> query.state.data?.snapshot.preview === false ? 60_000 : false})
  const [heading,kicker,,View] = pages[page]
  const section = sections.find(([,ids])=>ids.includes(page))
  const titles={settings:'Cài đặt',watch:'Danh sách theo dõi',search:'Tìm tài sản hoặc trang',colors:'Màu biểu đồ',
    notes:'Ghi chú nhanh',csv:'Xuất dữ liệu CSV',convert:'Quy đổi nhanh',copilot:'QuantVision Copilot'}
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
      for (const [key,value] of Object.entries({...prefs,symbol:chosen,chartDays,studies,candleMode})) {
        sessionStorage.setItem(tabPrefix+key,JSON.stringify(value))
      }
    } catch {setStorageError(true)}
  },[prefs,chosen,chartDays,studies,candleMode])
  if (!data) return <div className="loading" role="status"><img src="/mark.svg" width="50" alt="QuantVision"/>
    {isError ? <><h2>{t('Không thể tải dữ liệu')}</h2><span className="muted">{t(error.message)}</span>
      <button className="btn" onClick={()=>refetch()}>{t('Thử lại')}</button></> : t('Đang tải dữ liệu thị trường…')}</div>
  const symbol = data.assets.some(a=>a.symbol===chosen) ? chosen : data.assets[0].symbol
  const props:PageProps & {readAt:number} = {data,symbol,watchlist,readAt:dataUpdatedAt,
    onSymbol:s=>{setChosen(s); if(!['flow','terminal','asset','overview','risk','momentum','sessions','drivers','exposure','radar'].includes(page)) location.hash='asset'},
    toggleWatch:s=>saveWatchlist(watchlist.includes(s)?watchlist.filter(v=>v!==s):[...watchlist,s]),
  }

  const focused=prefs.focus==='on'
  return <>
    {!focused && prefs.shader!=='off' && <Shader mode={prefs.shader} theme={theme} accent={accent} animated={prefs.motion!=='off' && background!=='still'}/>}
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
        {!focused && background!=='plain' && (prefs.shader==='off'||!['eclipse','seafoam'].includes(theme)) && <Wave animated={background==='wave' && prefs.motion!=='off'} palette={theme+accent}/>}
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
      {section && <SectionTabs key={section[0]} label={section[0]} selected={section[1].indexOf(page)}
        items={section[1].map(id=>[tabLabels[id]??pages[id][0],pages[id][2],id])}/>}
      {!data.preview && <FreshnessNotice cutoffs={data.cutoffs??{}}/>}
      {isError && <p role="alert" className="warning">{t('Không thể làm mới. Đang hiển thị lần tải thành công gần nhất.')}</p>}
      {storageError && <p className="warning" role="alert">{t('Không thể lưu thay đổi. Bạn có thể mất thay đổi khi tải lại trang.')}</p>}
      <div className="page" key={page} onPointerDown={panTable} onPointerMove={e=>{
        if(prefs.mirror!=='on'||e.pointerType!=='mouse'||e.buttons||!motionAllowed())return
        const panel=(e.target as Element).closest<HTMLElement>('.kpi,.panel')
        if(!panel)return
        const rect=panel.getBoundingClientRect()
        panel.style.setProperty('--gleam-x',e.clientX-rect.left+'px')
        panel.style.setProperty('--gleam-y',e.clientY-rect.top+'px')
      }}>
        <View {...props} editWatch={()=>open('watch')} days={chartDays} setDays={setChartDays}
          candles={candleMode??page==='terminal'} setCandles={setCandleMode}
          studies={studies} setStudies={setStudies} editColors={()=>open('colors')}/>
      </div>
      <footer><span>QuantVision · Crypto & DeFi</span>
        <a href="#health"><Activity size={15}/> {t('Chất lượng dữ liệu')}</a>
      </footer>
    </main>
    <div className="bottom-tools">
    <div ref={quickMarker} className="quick-nav" role="navigation" aria-label={t('Điều hướng nhanh')}>
      {shortcuts.map(([id,label])=>{
        const Icon=pages[id][2]
        return <a key={id} href={'#'+id} aria-current={page===id?'page':undefined}>
          <Icon size={19}/>{t(label)}
        </a>
      })}
    </div>
    <ToolDock open={open} horizontal={prefs.dock==='bottom'} focused={focused} toggleFocus={()=>update({focus:focused?'off':'on'})}
      rotate={()=>update({dock:prefs.dock==='right'?'bottom':'right'})}/>
    </div>
    <Modal visible={visible} title={t(titles[modal])} close={()=>open(null)}>
      {modal==='copilot' ? <Copilot symbol={symbol} symbols={data.assets.map(a=>a.symbol)} activeView={page}
        onNavigate={(hash,sym)=>{if(sym) setChosen(sym); open(null); location.hash=hash}}/> :
        modal==='csv' ? <CsvExport data={data} watchlist={watchlist} close={()=>open(null)}/> :
        modal==='convert' ? <Converter data={data} symbol={symbol}/> :
        modal==='colors' ? <ChartColors/> : modal==='notes' ? <Notes/> : modal==='settings' ? <>
        <Appearance prefs={prefs} update={update} editColors={()=>open('colors')}/>
        <div className="pref-row"><div><b>{t('Theo dõi')} {watchlist.length} {t('mã')}</b><small>{t('Được lưu trong trình duyệt này')}</small></div>
          <button className="btn" onClick={()=>saveWatchlist(defaults)}>{t('Về mặc định')}</button></div>
        <a className="pref-row" href="#health" onClick={()=>open(null)}><Activity size={18}/>{t('Nguồn và chất lượng dữ liệu')}</a>
      </> : <SearchList {...props} edit={modal==='watch'} destinations={destinations}
        onPage={id=>{open(null);location.hash=id}}
        onSymbol={s=>{setChosen(s);open(null);location.hash='asset'}}/>}
    </Modal>
  </>
}

const client = new QueryClient()
createRoot(document.getElementById('root')!).render(<QueryClientProvider client={client}><ChartColorProvider><App/></ChartColorProvider></QueryClientProvider>)
