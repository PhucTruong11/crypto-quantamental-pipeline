import { useLayoutEffect, useRef, useState, type PointerEvent, type ReactNode } from 'react'
import { Activity, Archive, ArrowLeftRight, Boxes, ChartCandlestick, ChartNoAxesCombined, ChevronLeft, ChevronRight,
  Clock3, Database, Grid3X3, Landmark, Layers3, ListFilter, Monitor, Network, RadioTower, Server, ShieldCheck,
  Minus, Plus, Scan, Users, Waves, type LucideIcon } from 'lucide-react'
import { t } from './i18n'
import { num } from './format'
import { motionAllowed } from './motion'
import { SlidingTabs } from './SectionTabs'
import type { Snapshot } from './types'
import './flow-map.css'

export type Branch = {id:string; title:string; path:number; steps:string[]}
type Tile = Branch & {row:number; icon:LucideIcon; note:string; from:string[]}
type Props = {
  data:Snapshot
  paused:boolean
  control:ReactNode
  selected?:string
  clear:()=>void
  onOpen:(branch:Branch,button:HTMLButtonElement)=>void
}
const headings=['Nguồn','Raw','Bronze','Silver','Gold','Đầu ra','Phân phối']

// The first step is the node opened in the detail panel.
export function atlas(data:Snapshot) {
  function tile(id:string,row:number,icon:LucideIcon,title:string,note:string,path:number,steps:string[],...from:string[]):Tile{
    return {id,row,icon,title,note:t(note),path,steps,from}
  }
  const count=(rows?:unknown[])=>rows==null?t('Thiếu nguồn'):num(rows.length,0)+' '+t('dòng')
  const columns=[
    [
      tile('binance',0,ChartCandlestick,'Binance','Spot · 1D',0,['origin','ingest','raw','manifest','check']),
      tile('okx',1,ArrowLeftRight,'OKX','Spot · 1D UTC',1,['origin','ingest','raw','manifest','check']),
      tile('seed',2,Users,'Danh mục mã','Seed · CSV',0,['dim_asset_universe','snap_dim_asset','dim_asset']),
      tile('hour',3,Waves,'Binance','Spot · 1H',2,['origin','ingest','raw','manifest','check']),
      tile('defi',4,Landmark,'DefiLlama','Bulk · 4 phản hồi',3,['origin','ingest','raw','manifest','check']),
    ],[
      tile('dailyRaw',0,Archive,'Klines · 1D','JSONL.gz',0,['raw','manifest','check'],'binance'),
      tile('okxRaw',1,Archive,'History · 1D','JSONL.gz',1,['raw','manifest','check'],'okx'),
      tile('hourRaw',3,Archive,'Klines · 1H','JSONL.gz',2,['raw','manifest','check'],'hour'),
      tile('defiRaw',4,Archive,'Bulk · DeFi','JSONL.gz',3,['raw','manifest','check'],'defi'),
    ],[
      tile('dailyBronze',0,Boxes,'Parquet · 1D','brz_ohlcv_1d',0,['brz_ohlcv_1d','check','audit'],'dailyRaw'),
      tile('okxBronze',1,Boxes,'Parquet · 1D','brz_okx_ohlcv_1d',1,['brz_okx_ohlcv_1d','check','audit'],'okxRaw'),
      tile('hourBronze',3,Boxes,'Parquet · 1H','brz_ohlcv_1h',2,['brz_ohlcv_1h','check','audit'],'hourRaw'),
      tile('defiBronze',4,Boxes,'Parquet · DeFi','brz_defillama_daily',3,['brz_defillama_daily','check','audit'],'defiRaw'),
    ],[
      tile('dailyLake',0,Layers3,'Nến ngày','stg_ohlcv_1d',0,['stg_ohlcv_1d','brz_ohlcv_1d'],'dailyBronze'),
      tile('okxLake',1,Layers3,'Nến đối soát','stg_okx_ohlcv_1d',1,['stg_okx_ohlcv_1d','brz_okx_ohlcv_1d'],'okxBronze'),
      tile('asset',2,Layers3,'Lịch sử mã','SCD 2',0,['dim_asset','snap_dim_asset','dim_asset_universe'],'seed'),
      tile('hourLake',3,Layers3,'Nến giờ','stg_ohlcv_1h',2,['stg_ohlcv_1h','brz_ohlcv_1h','dim_time_spine_1h'],'hourBronze'),
      tile('protocol',4,Layers3,'Giao thức','stg_protocol_fundamental',3,['stg_protocol_fundamental','brz_defillama_daily'],'defiBronze'),
    ],[
      tile('daily',.65,ChartNoAxesCombined,'Giá & kỹ thuật','Fact · 1D',0,['fact_price_daily','feature_technical_daily','fact_sector_correlation'],'dailyLake','okxLake','asset'),
      tile('orderflow',2.65,Waves,'Dòng lệnh',data.flow?'Feature · 1H':'Thiếu nguồn',2,['feature_orderflow_1h','fact_price_1h','dim_time_spine_1h'],'asset','hourLake'),
      tile('fund',4,Landmark,'Chỉ số DeFi','TVL · Fees',3,['fact_protocol_fundamental','stg_protocol_fundamental'],'protocol'),
    ],[
      tile('quality',0,ShieldCheck,'Giá & đối soát',count(data.bars),0,['fact_price_daily','prices'],'daily'),
      tile('matrix',1,Grid3X3,'Tương quan',count(data.matrix),0,['fact_sector_corr_matrix','fact_sector_correlation'],'daily'),
      tile('score',2,ListFilter,'Xếp hạng & ngành',count(data.assets),0,['screener_score','insight_sector'],'daily','orderflow','fund'),
      tile('radar',3,RadioTower,'Radar · 7D',count(data.baseline),2,['asset_baseline_7d','feature_orderflow_1h'],'orderflow'),
      tile('snapshots',4,Clock3,'Lịch sử DeFi',count(data.defi),3,['snapshots','fact_protocol_fundamental'],'fund'),
    ],[
      tile('read',1,Database,data.preview?'Gold preview':'Serving',data.preview?'Parquet':'PostgreSQL',0,['read','api','web'],'quality','matrix','score','radar','snapshots'),
      tile('api',2.5,Server,'FastAPI','GET · 60s',0,['api','read','web'],'read'),
      tile('web',4,Monitor,'QuantVision','React',0,['web','api'],'api'),
    ],
  ]
  const extra=[
    tile('audit',0,Archive,'Đối soát ghi','Audit · Watermark',0,['audit','watermark','manifest']),
    tile('reject',0,ShieldCheck,'Dữ liệu lỗi','Quarantine',0,['check','quarantine']),
    tile('ops',0,Activity,'dbt Ops','DuckDB',0,['ops_symbol_freshness','ops_quality_summary']),
    tile('options',0,Layers3,'Quyền chọn',count(data.options),0,data.preview||data.options?['options','deribit']:['options']),
    tile('status',0,Server,'Trạng thái nạp',data.preview?'Chỉ đọc từ Serving':count(data.ops),0,['status']),
  ]
  return {columns,extra}
}

const boardWidth=1462, boardHeight=470

function useMapZoom(){
  const scroller=useRef<HTMLDivElement>(null)
  const board=useRef<HTMLDivElement>(null)
  const [width,setWidth]=useState(boardWidth)
  const [zoom,setZoom]=useState<number|'fit'|'auto'>('auto')
  const fit=Math.min(1,width/boardWidth)
  const initial=fit<.8?1:fit
  const min=Math.min(fit,.55), max=2
  const scale=zoom==='fit'?fit:zoom==='auto'?initial:zoom
  const anchor=useRef<{x:number;y:number;left:number;top:number}|null>(null)
  const drag=useRef<{x:number;y:number;left:number;top:number}|null>(null)

  useLayoutEffect(()=>{
    const box=scroller.current!
    const measure=()=>setWidth(box.clientWidth)
    measure()
    const observer=new ResizeObserver(measure)
    observer.observe(box)
    return ()=>observer.disconnect()
  },[])

  function resize(delta:number,event?:WheelEvent){
    const next=Math.max(min,Math.min(max,scale+delta))
    if(next===scale)return
    event?.preventDefault()
    const box=scroller.current!
    const bounds=box.getBoundingClientRect(), rect=board.current!.getBoundingClientRect()
    const x=event?.clientX??bounds.left+bounds.width/2, y=event?.clientY??bounds.top+bounds.height/2
    // Keep the same point of the graph under the cursor after the scale changes.
    anchor.current={x:(x-rect.left)/scale,y:(y-rect.top)/scale,left:x-bounds.left,top:y-bounds.top}
    setZoom(next)
  }
  useLayoutEffect(()=>{
    const box=scroller.current!
    if(anchor.current){
      const {x,y,left,top}=anchor.current
      box.scrollLeft=x*scale-left
      box.scrollTop=y*scale-top
      anchor.current=null
    }
    function wheel(event:WheelEvent){
      if(event.ctrlKey||event.metaKey||event.shiftKey||Math.abs(event.deltaX)>=Math.abs(event.deltaY))return
      const delta=event.deltaMode===0?event.deltaY/100:Math.sign(event.deltaY)
      resize(-Math.max(-1,Math.min(1,delta))*.12,event)
    }
    box.addEventListener('wheel',wheel,{passive:false})
    return ()=>box.removeEventListener('wheel',wheel)
  },[scale,min])

  function start(e:PointerEvent<HTMLDivElement>){
    if(e.pointerType!=='mouse'||e.button!==0)return
    drag.current={x:e.clientX,y:e.clientY,left:e.currentTarget.scrollLeft,top:e.currentTarget.scrollTop}
  }
  function pan(e:PointerEvent<HTMLDivElement>){
    if(!drag.current||!(e.buttons&1))return
    const box=e.currentTarget, {x,y,left,top}=drag.current
    if(!box.hasPointerCapture(e.pointerId)){
      if(Math.hypot(e.clientX-x,e.clientY-y)<5)return
      box.setPointerCapture(e.pointerId)
    }
    box.scrollLeft=left+x-e.clientX
    box.scrollTop=top+y-e.clientY
  }
  function end(){drag.current=null}
  return {scroller,board,scale,initial,min,max,resize,fit:()=>setZoom('fit'),start,pan,end}
}

function ReleaseHandoff(){
  const [bundle,setBundle]=useState(false)
  const [focus,pick]=useState(3)
  const steps=[
    {name:'WAP',note:'Serving · PostgreSQL',icon:Database,info:'Sau kiểm định, ghi con trỏ Serving và sự kiện trong cùng giao dịch. Dashboard đọc Serving ngay cả khi Kafka tắt.'},
    {name:'Outbox',note:'Relay · scope_seq',icon:Layers3,info:'Relay gửi các sự kiện đã commit theo thứ tự từng scope. Sự kiện chưa được broker xác nhận vẫn nằm trong Outbox.'},
    {name:'Redpanda',note:'serving.release.v1',icon:RadioTower,info:'Bốn phân vùng cho Hourly, Daily, History và Ops. Kafka chuyển ID và metadata, dữ liệu bảng ở ngoài broker.'},
    bundle
      ?{name:'Claim-Check',note:'Parquet · SHA-256',icon:Archive,info:'WAP tạo gói trước khi công bố. Consumer kiểm manifest, hạn dùng và checksum. Thiếu gói thì dừng, không đọc bản mới nhất.'}
      :{name:'PostgreSQL',note:'to_release_id',icon:Database,info:'Consumer đối chiếu checksum đã ghi và đếm dòng đúng release trong PostgreSQL. Hourly và Ops không tạo gói Parquet.'},
    {name:'Consumer',note:'ACK · serving.dlq.v1',icon:ShieldCheck,info:'Ghi kết quả trước khi xác nhận offset. Lỗi xác minh chặn scope liên quan để xử lý và phát lại.'},
  ]
  return <div className="handoff release-path">
    <div className="signal-controls">
      <h3>{t('P6.3 · Sự kiện sau Serving')}</h3>
      <SlidingTabs label={t('Cách xác minh release')}>
        {[false,true].map(mode=><button key={String(mode)} className={bundle===mode?'active':''}
          aria-pressed={bundle===mode} onClick={()=>{setBundle(mode);pick(3)}}>
          {mode?'Daily + History':'Hourly + Ops'}
        </button>)}
      </SlidingTabs>
    </div>
    <HandoffSteps steps={steps} focus={focus} pick={pick}/>
    <small>{t('Sơ đồ minh họa. Chọn nhánh chỉ thay đổi cách xem, không bật Kafka hay lịch Airflow.')}</small>
  </div>
}

function RawHandoff(){
  const [pilot,setPilot]=useState(false)
  const [focus,pick]=useState(1)
  const steps=[
    {name:'Raw', note:'manifest.jsonl', icon:Archive, info:'Mỗi lần nạp Hourly hoặc Daily lưu phản hồi gốc, cửa sổ UTC và danh sách tệp.'},
    ...(pilot?[
      {name:'Outbox',note:'PostgreSQL',icon:Database,info:'Lưu ID và checksum trong cùng giao dịch với trạng thái bàn giao. Phát lại đúng bản Raw khi còn sự kiện chờ.'},
      {name:'Redpanda',note:'raw.ready.v1',icon:RadioTower,info:'Kafka chỉ chuyển tham chiếu tới manifest. Nếu chưa có ACK, dừng trước Bronze và giữ nguyên watermark.'},
      {name:'Consumer',note:'SHA-256',icon:ShieldCheck,info:'Đối chiếu ID, manifest và từng phản hồi Raw. Nếu thiếu tệp hoặc sai checksum, gửi lỗi tới raw.dlq.v1.'},
    ]:[{name:'Kiểm tra',note:'SHA-256',icon:ShieldCheck,info:'Đọc trực tiếp Raw, kiểm nguồn và checksum từng phản hồi trước khi ghi Bronze.'}]),
    {name:'Bronze',note:'Parquet',icon:Boxes,info:'Gộp dữ liệu theo khóa, kiểm trùng và đối soát phân vùng trước khi cập nhật tiến độ.'},
    {name:'Watermark',note:pilot?'DB → offset':'PostgreSQL',icon:Clock3,info:pilot?
      'Ghi watermark và kết quả trước khi xác nhận offset. Khi phát lại, kết quả đã ghi giúp tránh ghi Bronze lần nữa.':
      'Ghi trạng thái theo mã và tập dữ liệu. Batch mặc định hoạt động khi broker tắt.'},
  ]
  return <div className="handoff raw-path">
    <div className="signal-controls">
      <h3>{t('Từ Raw đến Bronze')}</h3>
      <SlidingTabs label={t('So sánh luồng ghi')}>
        {[false,true].map(mode=><button key={String(mode)} className={pilot===mode?'active':''}
          aria-pressed={pilot===mode} onClick={()=>{setPilot(mode);pick(mode?2:1)}}>
          {t(mode?'P5 · Thử nghiệm':'Batch · Mặc định')}
        </button>)}
      </SlidingTabs>
    </div>
    <HandoffSteps steps={steps} focus={focus} pick={pick} pilot={pilot}/>
  </div>
}

function HandoffSteps({steps,focus,pick,pilot}:{
  steps:{name:string;note:string;icon:LucideIcon;info:string}[]
  focus:number;pick:(i:number)=>void;pilot?:boolean
}){
  return <>
    <div className="handoff-path">
      {steps.map(({name,note,icon:Icon},i)=><button key={name} aria-pressed={i===focus} onClick={()=>pick(i)}>
        <Icon size={17}/><b>{t(name)}</b><small>{note}</small>
      </button>)}
    </div>
    <div className="handoff-info" aria-live="polite"><b>{t(steps[focus].name)}</b>
      <span>{t(steps[focus].info)}</span>
      {pilot&&<a className="text-link" href="#operations">{t('Xem số đo P5')} →</a>}
    </div>
  </>
}

export function FlowMap({data,paused,control,onOpen,selected='',clear}:Props) {
  const {columns,extra}=atlas(data)
  const [hover,setHover]=useState('')
  const {scroller,board,scale,initial,min,max,resize,fit,start,pan,end}=useMapZoom()
  const active=hover||selected
  const trail=new Set([active])
  const tiles=columns.flat()
  // Reserve one grid unit between cards. The seed edge spans two skipped layers.
  const stride=6, units=columns.length*stride-1
  const points=new Map(columns.flatMap((column,i)=>column.map(tile=>[tile.id,{x:i*stride,y:tile.row+.5}] as const)))
  // Walk both directions independently so sibling feeds are not mistaken for descendants.
  for(const tile of [...tiles].reverse()) if(trail.has(tile.id)) tile.from.forEach(id=>trail.add(id))
  const downstream=new Set([active])
  for(const tile of tiles) if(tile.from.some(id=>downstream.has(id))){downstream.add(tile.id);trail.add(tile.id)}
  function button(tile:Tile){
    const {id,row,title,note,icon:Icon}=tile
    const split=note.lastIndexOf('_')+1
    return <button key={id} className="atlas-node" data-node={id} data-lit={trail.has(id)} style={{top:(row*20+10)+'%'}}
      onMouseEnter={()=>setHover(id)} onMouseLeave={()=>setHover('')}
      onFocus={()=>setHover(id)} onBlur={()=>setHover('')}
      aria-controls="branch-detail" aria-current={selected===id?'true':undefined}
      onClick={event=>{setHover('');onOpen(tile,event.currentTarget)}}>
      <Icon size={17} aria-hidden/><span><b>{t(title)}</b><small>{note.slice(0,split)}<wbr/>{note.slice(split)}</small></span>
    </button>
  }
  function move(direction:number) {
    const box=scroller.current!
    box.scrollBy({left:direction*Math.min(box.clientWidth*.8,box.scrollWidth*stride/units),behavior:motionAllowed()?'smooth':'instant'})
  }
  return <section className="panel flow-atlas" data-paused={paused} aria-label={t('Bản đồ hệ thống')}>
    <div className="atlas-head">
      <h2><Network size={19}/>{t('Bản đồ hệ thống')}</h2>
      <small>{t('Lăn chuột để thu phóng · Kéo để di chuyển · Chọn nút để xem chi tiết')}</small>
      <div className="atlas-controls">
        {selected&&<button className="text-link" onClick={clear}>{t('Tất cả')}</button>}
        <button className="icon-btn atlas-slide" aria-label={t('Cuộn sang trái')} onClick={()=>move(-1)}><ChevronLeft size={17}/></button>
        <button className="icon-btn atlas-slide" aria-label={t('Cuộn sang phải')} onClick={()=>move(1)}><ChevronRight size={17}/></button>
        <div className="atlas-zoom">
          <button className="icon-btn" aria-label={t('Thu nhỏ')} title={t('Thu nhỏ')} disabled={scale<=min} onClick={()=>resize(-.12)}><Minus size={16}/></button>
          <output>{Math.round(scale*100)}%</output>
          <button className="icon-btn" aria-label={t('Phóng to')} title={t('Phóng to')} disabled={scale>=max} onClick={()=>resize(.12)}><Plus size={16}/></button>
          <button className="icon-btn" aria-label={t('Vừa khung')} title={t('Vừa khung')} onClick={fit}><Scan size={16}/></button>
        </div>
        {control}
      </div>
    </div>
    <div className="atlas-scroll" ref={scroller} style={{maxHeight:boardHeight*initial}}
      onPointerDown={start} onPointerMove={pan} onPointerUp={end} onPointerCancel={end} onLostPointerCapture={end}>
      <div className="atlas-space" style={{width:boardWidth*scale,height:boardHeight*scale}}>
      <div className="atlas-board" data-tracing={trail.size>1} ref={board}
        style={{width:boardWidth,height:boardHeight,transform:'scale('+scale+')',columnGap:100/units+'%'}}>
        {columns.map((column,i)=><div className="atlas-lane" key={i} role="group" aria-label={t(headings[i])}>
          <strong><span>0{i+1}</span>{t(headings[i])}</strong>
          {column.map(button)}
        </div>)}
        <svg className="atlas-links" viewBox={'0 0 '+units+' 5'} preserveAspectRatio="none" aria-hidden>
          {tiles.map(tile=>tile.from.map(id=>{
            const a=points.get(id)!, b=points.get(tile.id)!
            const right=a.x+stride-1, mid=(right+b.x)/2
            const d=a.x===b.x?`M${mid} ${a.y} V${b.y}`:`M${right} ${a.y} C${mid} ${a.y} ${mid} ${b.y} ${b.x} ${b.y}`
            return <g key={id+tile.id} data-lit={trail.has(id)&&trail.has(tile.id)}>
              <path d={d}/><path className="packet" d={d}/>
            </g>
          }))}
        </svg>
        <span className="atlas-seed" data-lit={trail.has('seed')}>dbt snapshot · snap_dim_asset</span>
      </div>
      </div>
    </div>
    <div className="atlas-extra" role="group" aria-label={t('Nhánh bổ sung')}>{extra.map(button)}</div>
    <ReleaseHandoff/>
    <RawHandoff/>
  </section>
}
