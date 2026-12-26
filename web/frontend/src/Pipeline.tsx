import { useRef, useState } from 'react'
import { Archive, Boxes, Layers3, Cable, Monitor, Database, ArrowRight, FileCheck2,
  Pause, Play, ShieldCheck, History, ChartCandlestick, Waves, Landmark, ArrowLeftRight, ArrowUp, Server, RadioTower, Activity } from 'lucide-react'
import type { Snapshot } from './types'
import { num } from './format'
import { t } from './i18n'
import { motionAllowed, useSlidingMarker } from './motion'
import { FlowMap, type Branch } from './FlowMap'

const sources = [
  {name:'Binance · 1D', icon:ChartCandlestick, dataset:'binance_ohlcv_1d', bronze:'brz_ohlcv_1d', silver:'stg_ohlcv_1d', gold:'fact_price_daily', href:'#terminal'},
  {name:'OKX · 1D', icon:ArrowLeftRight, dataset:'okx_ohlcv_1d', bronze:'brz_okx_ohlcv_1d', silver:'stg_okx_ohlcv_1d', gold:'fact_price_daily', href:'#asset'},
  {name:'Binance · 1H', icon:Waves, dataset:'binance_ohlcv_1h', bronze:'brz_ohlcv_1h', silver:'stg_ohlcv_1h', gold:'feature_orderflow_1h', href:'#flow'},
  {name:'DefiLlama', icon:Landmark, dataset:'defillama_daily', bronze:'brz_defillama_daily', silver:'stg_protocol_fundamental', gold:'fact_protocol_fundamental', href:'#defi'},
]

// These are observed dashboard outputs, not row counts for upstream tasks.
export function sourceStats(data: Pick<Snapshot,'bars'|'flow'|'defi'>) {
  const sets = [data.bars, data.bars.filter(b=>b.okx!=null), data.flow?.filter(r=>!r.is_missing), data.defi]
  return sources.map((source,index)=>{
    const rows=sets[index]
    const symbols=new Set<string>()
    let first='',latest=''
    for (const row of rows??[]) {
      symbols.add(row.symbol)
      const ts='bar_ts' in row ? row.bar_ts : row.day
      if (!first || ts<first) first=ts
      if (ts>latest) latest=ts
    }
    return {...source, count:rows?.length, symbols:symbols.size, first, latest}
  })
}

function stageList(source: typeof sources[number], preview:boolean, replay:boolean) {
  const {dataset,bronze,silver,gold}=source
  const defi=dataset==='defillama_daily', hourly=dataset==='binance_ohlcv_1h', okx=dataset==='okx_ohlcv_1d'
  const key=defi?'symbol · snapshot_dt':'symbol · venue · interval · bar_ts'
  return [
    {icon:replay?History:Cable, name:replay?'Replay':'Ingestion', sub:replay?'context.json':'Python · REST', info:dataset,
      description:replay?t('Đọc lại phạm vi và báo cáo nguồn đã lưu. Replay bỏ qua bước gọi API.'):defi?t('Gộp bốn phản hồi theo danh mục tại ngày chụp UTC.'):
        t('Python chốt cửa sổ UTC, phân trang và lưu phản hồi để chạy lại.'),
      rule:replay?'context.json · source-report.json':defi?'TVL · Fees · Revenue':hourly?'Lookback · 3h':'Lookback · 5d'},
    {icon:Archive,name:'Raw',sub:'JSONL.gz',info:'Capture → RawReplayCapture',
      description:t('Giữ phản hồi gốc và thời điểm nhận. Lần chạy lại dùng cùng bộ kiểm tra.'),rule:'manifest · SHA-256'},
    {icon:ShieldCheck,name:t('Kiểm tra'),sub:'Python · Validator',info:'validator.py',
      description:defi?t('Phân biệt thiếu ánh xạ, thiếu chỉ số và giá trị bằng 0.'):okx?t('Chỉ nhận nến OKX đã hết kỳ với confirm = 1. Không suy ra số giao dịch.'):t('Kiểm tra nến đã đóng, biên OHLC, khối lượng và độ chính xác.'),
      rule:defi?'Bulk · 4/4 → snapshot_dt':t('Hàng lỗi → Quarantine')},
    {icon:Boxes,name:'Bronze',sub:'Parquet · dbt',info:dataset+' → '+bronze,
      description:t('Hàng hợp lệ được gộp theo khóa. dbt đọc file qua view. Với nến, chỉ tiến watermark sau khi ghi và kiểm tra.'),rule:key},
    {icon:Layers3,name:'Silver',sub:'dbt · DuckDB',info:silver,
      description:defi?t('Một mã mỗi ngày quan sát. Giữ trạng thái thiếu riêng cho từng chỉ số.'):t('Chuẩn hóa nến theo mã, sàn, khung thời gian và giờ mở UTC.'),rule:key},
    {icon:Database,name:'Gold',sub:hourly?'Feature · 1H':defi?'Fact · DeFi':'Fact · 1D',info:gold,
      description:defi?t('Ngày chụp DeFi có thể mới hơn ngày chốt điểm. Thiếu phí khác với phí bằng 0.'):hourly?t('Chỉ đếm giờ có nến, kể cả khi thiếu dòng tiền ròng.'):okx?t('Đối chiếu giá cùng mã và ngày UTC. Chỉ đếm các hàng có giá OKX.'):t('Giá đóng cửa ngày của Binance là gốc tính lợi suất.'),
      rule:defi?'TVL · Fees 30D · Revenue 30D':hourly?'fact_price_1h · dim_time_spine_1h':'Binance 1D ← OKX 1D · UTC'},
    {icon:FileCheck2,name:preview?'Preview':'Serving',sub:preview?'Parquet':'PostgreSQL',info:preview?'Gold preview':'serving.'+gold,
      description:preview?t('Bản sao Gold cục bộ, chưa công bố qua Serving.'):t('Đọc qua tài khoản chỉ đọc của Serving.'),rule:preview?'read_preview()':'read_serving()'},
    {icon:Monitor,name:'Dashboard',sub:'FastAPI · React',info:'/api/dashboard',
      description:t('Kiểm tra khóa và ngày chốt trước khi trả dữ liệu cho giao diện.'),rule:defi?'≤ 31 snapshots':hourly?'≤ 168h':'≤ 730d'},
  ]
}

const stamp=(iso:string)=>iso.slice(0,16).replace('T',' ')

// Direct refs only. The dashboard's selected source stays separate from the inspected model.
export const dbtParents: Record<string,string[]> = {
  snap_dim_asset:['dim_asset_universe'],
  dim_asset:['snap_dim_asset'],
  dim_time_spine_1h:['stg_ohlcv_1h'],
  fact_price_daily:['stg_ohlcv_1d','stg_okx_ohlcv_1d','dim_asset'],
  fact_price_1h:['stg_ohlcv_1h','dim_asset'],
  fact_protocol_fundamental:['stg_protocol_fundamental'],
  feature_orderflow_1h:['stg_ohlcv_1h','fact_price_1h','dim_time_spine_1h','dim_asset'],
  feature_technical_daily:['fact_price_daily'],
  fact_sector_correlation:['fact_price_daily','feature_technical_daily'],
  fact_sector_corr_matrix:['fact_price_daily'],
  asset_baseline_7d:['feature_orderflow_1h'],
  screener_score:['feature_technical_daily','feature_orderflow_1h','fact_sector_correlation','fact_protocol_fundamental','dim_asset'],
  insight_sector:['screener_score','feature_orderflow_1h'],
  ops_symbol_freshness:['dim_asset','stg_ohlcv_1h','stg_ohlcv_1d','stg_okx_ohlcv_1d','stg_protocol_fundamental'],
  ops_quality_summary:['ops_symbol_freshness','screener_score','fact_price_daily'],
}

type Step=ReturnType<typeof stageList>[number]
type Node=Step & {id:string;step:number}

const routeFor=(s:typeof sources[number])=>['ingest','raw','check',s.bronze,s.silver,s.gold,'read','web']

export function lineage(path:number,data:Snapshot,replay:boolean) {
  const {preview}=data
  const source=sources[path]
  const stages=stageList(source,preview,replay)
  const route=routeFor(source)
  const nodes:Record<string,Node>={}
  const parents:Record<string,string[]>={...dbtParents}
  function add(id:string,step:number,details:Partial<Step>,inputs?:string[]){
    nodes[id]={...stages[step],id,step,...details}
    if(inputs)parents[id]=inputs
  }
  function branch(id:string,step:number,name:string,description:string,rule:string,inputs?:string[]){
    add(id,step,{name,info:id,sub:rule,description:t(description),rule},inputs)
  }
  add('ingest',0,{},['origin'])
  const endpoint=['/api/v3/klines','/api/v5/market/history-candles','/api/v3/klines','/protocols · /v2/chains · /overview/fees'][path]
  add('origin',0,{name:replay?'Archive':source.name,sub:replay?'JSONL.gz':'REST · UTC',info:replay?'context.json':endpoint,
    description:t(replay?'Chọn phản hồi đã lưu từ lần nạp gốc để kiểm tra lại.':'Đọc dữ liệu công khai theo phạm vi đã chọn.'),rule:source.dataset},[])
  add('raw',1,{},['ingest'])
  add('check',2,{},['raw','manifest'])
  branch('manifest',1,'Manifest','So khớp nội dung các phản hồi với mã kiểm tra trước khi gộp dữ liệu.', 'SHA-256',['raw'])
  const defi=source.dataset==='defillama_daily'
  if(defi) branch('task_error',2,'Task error','Nếu thiếu phản hồi bắt buộc, tác vụ ghi lỗi và giữ nguyên mốc cũ.','task_state · error',['check'])
  else branch('quarantine',2,'Quarantine','Tách hàng lỗi cùng lý do để điều tra và chạy lại.','validator.py',['check'])
  for(const s of sources){
    const steps=stageList(s,preview,replay)
    add(s.bronze,3,{...steps[3],sub:s.name},s===source?['check']:[])
    add(s.silver,4,{...steps[4],sub:s.name},[s.bronze])
    if(!nodes[s.gold]||s===source)add(s.gold,5,steps[5])
  }
  branch('audit',3,'Audit','Đối soát khóa, số dòng và nội dung nghiệp vụ sau khi ghi Bronze.','Parquet · UTC',[source.bronze])
  branch('watermark',3,'Watermark',defi?'Mốc DeFi lấy ngày chụp lúc 00:00 UTC sau khi đối soát thành công.':'Chỉ tiến mốc cho mã và tập dữ liệu đủ điều kiện sau đối soát.',
    defi?'snapshot_dt · 00:00 UTC':'PostgreSQL · state',['audit'])
  branch('dim_asset_universe',4,'Seed','Danh mục gốc dùng để theo dõi thay đổi thành phần tài sản.','CSV · dbt',[])
  branch('snap_dim_asset',4,'Snapshot','Lưu phiên bản danh mục theo thời gian hiệu lực.','dbt · SCD2')
  branch('dim_asset',4,'Dimension','Chuẩn hóa danh mục và xác định phiên bản hiện tại của từng mã.','SCD2 · is_current')
  branch('dim_time_spine_1h',4,'Dimension','Tạo dãy giờ liên tục giữa hai mốc nến để phát hiện khoảng trống.','UTC · 1H')
  branch('fact_price_1h',5,'Fact','Tổng hợp giá và thanh khoản theo mã và giờ UTC.','OHLCV · 1H')
  branch('feature_technical_daily',5,'Feature','Tính lợi suất và biến động từ lịch sử giá ngày.','1D · 7D · 30D')
  branch('fact_sector_correlation',5,'Fact','Đo tương quan, beta với BTC và phần lợi suất còn lại sau khi điều chỉnh.','BTC · 30D')
  branch('fact_sector_corr_matrix',5,'Fact','So sánh tương quan lợi suất từng cặp ngành trên các ngày ghép được.','Pearson · 30D')
  branch('screener_score',5,'Mart','Ghép kỹ thuật, dòng tiền, độ nhạy với BTC và chỉ số DeFi để xếp hạng tài sản.','symbol · as_of_dt')
  branch('insight_sector',5,'Mart','Tổng hợp theo ngành và phân bổ thanh khoản theo phiên.','sector · as_of_dt')
  branch('asset_baseline_7d',5,'Baseline','Tính mức tham chiếu bảy ngày cho Radar từ những giờ có nến.','168 × 1H')
  branch('ops_symbol_freshness',5,'dbt Ops','Đo độ mới từng mã theo nguồn đã cấu hình. Không đọc bảng này từ API web.','symbol · dataset')
  branch('ops_quality_summary',5,'dbt Ops','Gộp độ mới, độ phủ điểm và số lần lệch giá trên 1%. Kết quả nội bộ của dbt.','1 row · evaluated_at_utc')
  add('prices',6,{name:t('Chất lượng dữ liệu'),sub:'SQL · UTC',info:'quality · exceptions',
    description:t('Đếm sai lệch trên toàn lịch sử giá ngày. Danh sách chi tiết giữ tối đa 100 trường hợp gần nhất.'),rule:'okx_close_diff_pct > 0.01'},['fact_price_daily'])
  add('snapshots',6,{name:t('Lịch sử DeFi'),sub:'SQL · UTC',info:'defi · snapshot_days',
    description:t('Đọc tối đa 31 ngày chụp có chỉ số và 366 mốc ngày để tìm khoảng trống.'),rule:'snapshot_dt · symbol'},['fact_protocol_fundamental'])
  if(preview) add('deribit',0,{name:'Deribit',icon:Activity,sub:'BTC · ETH',info:'Deribit · fetch_options()',
    description:t('Chuẩn hóa quyền chọn riêng khi xuất bản xem trước, không đi qua Bronze hay dbt.'),rule:'--options'},[])
  add('options',6,{name:t('Quyền chọn'),icon:Activity,sub:'BTC · ETH',info:preview?'options.parquet':'serving.option_chain',
    description:t('Một hợp đồng theo mã, kỳ đáo hạn, giá thực hiện và loại quyền. OI trễ 8 giờ.'),rule:'expiry · strike · side'},preview?['deribit']:[])
  add('alerts',6,{name:t('Radar cảnh báo'),icon:RadioTower,sub:'Serving · 5m',info:'serving.realtime_alerts',
    description:t('Cảnh báo 5 phút chỉ đến từ Serving. Đường cơ sở 7 ngày không phải danh sách cảnh báo.'),rule:'detected_at · LIMIT 100'},[])
  add('status',6,{name:t('Hệ thống vận hành'),icon:Server,sub:'Serving · UTC',info:'serving.pipeline_health',
    description:t('Bảng tùy chọn cho biết trạng thái, watermark và thời điểm công bố theo mã và tập dữ liệu.'),rule:'run_status · watermark_utc · published_at'},[])
  add('read',6,{info:preview?'Gold preview':'PostgreSQL · serving',rule:preview?'current → read_preview()':'READ ONLY · REPEATABLE READ'},[
    'fact_price_daily','screener_score',...(data.flow?['feature_orderflow_1h']:[]),
    'insight_sector','fact_sector_corr_matrix','asset_baseline_7d','prices','snapshots',
    ...(data.options?['options']:[]),...(!preview&&data.alerts?['alerts']:[]),...(!preview&&data.ops?['status']:[]),
  ])
  add('api',7,{icon:Server,name:'FastAPI',sub:'GET · JSON',rule:'validate() · 60s · HTTP 503'},['read'])
  add('web',7,{name:'QuantVision',sub:'React',info:'Dashboard · '+data.release+' UTC',
    description:t('Ngày giá lấy từ nến ngày mới nhất. Dòng tiền, quyền chọn và DeFi có mốc riêng.'),rule:preview?t('Tải lại thủ công'):'React Query · 60s'},['api'])
  return {route,stages,nodes,parents}
}

const fields:Record<string,string>={
  ops_symbol_freshness:'freshness_status · is_configured',
  ops_quality_summary:'pipeline_status · stale_series · okx_outliers_total',
  dim_asset:'symbol · sector · is_current',
  fact_price_daily:'close · pct_return_1d · okx_close_diff_pct',
  fact_price_1h:'prev_close_1h · pct_return_1h',
  feature_orderflow_1h:'is_missing · net_taker_flow_usd · vol_zscore_24h',
  feature_technical_daily:'ret_7d · ret_30d · vol_30d_ann · drawdown_90d',
  fact_protocol_fundamental:'tvl_usd · fees_30d_usd · revenue_30d_usd',
  fact_sector_correlation:'beta_vs_btc_30d · residual_return_30d',
  fact_sector_corr_matrix:'sector_corr_30d · pair_days_30d',
  screener_score:'composite_score_weighted · sector_rank',
  insight_sector:'asset_count · avg_ret_7d · avg_taker_buy_7d',
  asset_baseline_7d:'bars_available_7d · baseline_status',
}

function outputFor(data:Snapshot,id:string){
  function feed(href:string,label:string,rows?:unknown[]){
    const count=rows?num(rows.length,0)+' '+t('dòng'):t(data.preview&&label!=='options'?'Chỉ đọc từ Serving':'Thiếu nguồn')
    return {href,label:label+' · '+count}
  }
  switch(id){
    case 'options': case 'deribit': return feed('#options','options',data.options)
    case 'alerts': return feed('#radar','realtime_alerts',data.alerts)
    case 'status': return feed('#operations','pipeline_health',data.ops)
    case 'asset_baseline_7d': return feed('#radar','baseline',data.baseline)
    case 'prices': return feed('#health','exceptions',data.exceptions)
    case 'snapshots': return feed('#defi','snapshot_days',data.snapshot_days)
    case 'screener_score': return feed('#screener','assets',data.assets)
    case 'insight_sector': return feed('#sectors','sectors',data.sectors)
    case 'fact_sector_corr_matrix': return feed('#sectors','matrix',data.matrix)
    case 'ops_symbol_freshness': case 'ops_quality_summary': return {href:'#operations',label:'dbt · DuckDB'}
    case 'dim_asset': case 'snap_dim_asset': case 'dim_asset_universe': return {href:'#screener',label:'SCD 2 · dbt'}
    case 'api': case 'read': case 'web': return {href:'#operations',label:'/api/dashboard'}
  }
}

function Wing({items,upstream=false,onPick}:{items:Node[];upstream?:boolean;onPick:(id:string)=>void}){
  if(!items.length)return null
  const label=t(upstream?'Đầu vào':'Đầu ra')
  return <div className={'wing '+(upstream?'inputs':'outputs')} role="group" aria-label={label}>
    <svg className="edges" viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true">
      {items.map(({id},index)=>{
        const edge=100*(index+.5)/items.length
        const [a,b]=upstream?[edge,50]:[50,edge]
        const d='M0 '+a+' C46 '+a+' 54 '+b+' 100 '+b
        return <g key={id}><path className="wire" d={d}/><path className="packet" d={d} pathLength="100"/></g>
      })}
    </svg>
    <div className="relations">
      {items.map(({id,step,icon:Icon,sub,name,info})=><button key={id} onClick={()=>onPick(id)} data-step={step}>
        <Icon size={18} aria-hidden/><span><small>{name} · {sub}</small><b>{id.includes('_')?id:info}</b></span>
        <ArrowRight size={14} aria-hidden/>
      </button>)}
    </div>
  </div>
}

export function Pipeline({data}:{data:Snapshot}) {
  const marker=useSlidingMarker()
  const detail=useRef<HTMLElement>(null)
  const opener=useRef<HTMLButtonElement>(null)
  const [branch,setBranch]=useState<Branch>()
  const [path,pick]=useState(0)
  const [inspected,inspect]=useState('fact_price_daily')
  const [paused,pause]=useState(false)
  const [replay,switchMode]=useState(false)
  const routes=sourceStats(data)
  const source=routes[path]
  const {nodes,parents,route,stages}=lineage(path,data,replay)
  const focus=nodes[inspected]?inspected:route[5]
  const active=nodes[focus]
  const output=outputFor(data,focus)
  const standalone=output&&branch
  const incoming=parents[focus].map(id=>nodes[id])
  const outgoing=Object.keys(parents).filter(id=>parents[id].includes(focus)).map(id=>nodes[id])
  const toggleLabel=t(paused?'Tiếp tục hiệu ứng':'Tạm dừng hiệu ứng')
  function follow(id:string){
    const next=sources.findIndex(s=>s.silver===id||s.bronze===id||(s.gold===id&&source.gold!==id))
    if(next>=0)pick(next)
    inspect(id)
  }
  const scroll=()=>motionAllowed()?'smooth':'instant'
  const pauseButton=<button className="icon-btn pipe-pause" aria-label={toggleLabel} title={toggleLabel} onClick={()=>pause(!paused)}>
    {paused?<Play size={17}/>:<Pause size={17}/>}
  </button>
  return <>
  <FlowMap data={data} paused={paused} control={pauseButton} selected={branch?.id}
    clear={()=>{setBranch(undefined);pick(0);inspect('fact_price_daily')}} onOpen={(group,button)=>{
    opener.current=button
    setBranch(group)
    pick(group.path)
    inspect(group.steps[0])
    requestAnimationFrame(()=>{
      detail.current?.focus({preventScroll:true})
      detail.current?.scrollIntoView({behavior:scroll()})
    })
  }}/>
  <section id="branch-detail" className="panel lineage" ref={detail} tabIndex={-1} aria-label={t('Chi tiết nhánh')} data-paused={paused}>
    <div className="branch-head">
      <h2><Layers3 size={18}/>{t(branch?.title??'Chi tiết nhánh')}</h2>
      <button className="map-back text-link" onClick={()=>{
        const button=opener.current??document.querySelector<HTMLButtonElement>('.atlas-node')
        button?.focus({preventScroll:true})
        button?.closest('.flow-atlas')?.scrollIntoView({behavior:scroll()})
      }}><ArrowUp size={15}/>{t('Bản đồ hệ thống')}</button>
    </div>
    {branch&&<div className="branch-steps" role="group" aria-label={t('Nhánh bổ sung')}>
      {branch.steps.map(id=>nodes[id]&&<button key={id} aria-pressed={focus===id} onClick={()=>{pick(branch.path);inspect(id)}}>
        {id.includes('_')?id:nodes[id].name}
      </button>)}
    </div>}
    {!standalone&&<><div className="line-tools">
      <div className="tabs" role="group" aria-label={t('Chế độ minh họa')}>
        {[false,true].map(mode=><button key={String(mode)} aria-pressed={mode===replay}
          onClick={()=>{switchMode(mode);inspect('ingest')}}>{mode?<History size={15}/>:<Cable size={15}/>}{t(mode?'Phát lại Raw':'Nạp từ API')}</button>)}
      </div>
      <small>{t(replay?'Đọc bản lưu, bỏ qua API.':'Chọn một nhánh để lần theo quan hệ giữa các bảng.')}</small>
    </div>
    <div className="pipe-inputs" role="group" aria-label={t('Nguồn')}>
      {routes.map(({icon:Icon,name},i)=><button key={name} aria-label={name} aria-pressed={path===i} onClick={()=>{
        setBranch(undefined)
        pick(i)
        inspect(routeFor(routes[i])[active.step])
      }}><Icon size={16}/>{name}</button>)}
    </div></>}
    <div className="pipe-map" key={focus+'-'+path+replay}>
      <Wing items={incoming} upstream onPick={follow}/>
      <div className="pipe-detail" aria-live="polite" data-step={active.step}>
        <div><active.icon size={21}/><span>{active.name}<small>{active.sub}</small></span></div>
        <code>{active.info}</code><p>{active.description}</p>
        {fields[focus]&&<small className="field-names">{fields[focus]}</small>}
        {active.sub!==active.rule&&<small>{active.rule}</small>}
      </div>
      <Wing items={outgoing} onPick={follow}/>
    </div>
    {!standalone&&<div ref={marker} className="pipe-track" role="group" aria-label={t('Các bước xử lý')}>
      {stages.map(({name},i)=><button key={i} aria-pressed={active.step===i} onClick={()=>inspect(route[i])}>
        <span>0{i+1}</span>{name}
      </button>)}
    </div>}
    <div className={output?'pipe-foot branch-output':'pipe-foot'}>
      {output?<b>{output.label}</b>:<div>
        <b>{source.name} · {source.count==null?t('Thiếu nguồn'):<>{num(source.count,0)} {t('dòng')} · {source.symbols} {t('mã')}</>}</b>
        <small>{source.latest?stamp(source.first)+' → '+stamp(source.latest)+' UTC':t('Chưa có dữ liệu')}</small>
      </div>}
      <small>{t('Đường nét đứt minh họa phụ thuộc. Số dòng theo nguồn trên dashboard.')}</small>
      <a className="text-link" href={output?.href??source.href}>{t('Xem phân tích')} <ArrowRight size={15}/></a>
    </div>
  </section>
  </>
}
