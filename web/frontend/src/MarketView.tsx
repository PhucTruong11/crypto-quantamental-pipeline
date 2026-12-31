import { Board } from './Board'
import { useSlidingMarker } from './motion'
import { SlidingTabs } from './SectionTabs'
import { t } from './i18n'
import { useId, useMemo, useState } from 'react'
import type { EChartsOption } from 'echarts'
import { ArrowDownRight, ArrowUpRight, ChartCandlestick, ChartNoAxesCombined, ChartSpline,
  ChevronDown, Expand, Layers, Palette, Plus, Star, TrendingUp, Users, Wallet, Grid2X2, ChartBar, Check } from 'lucide-react'
import { Coin, names } from './Coin'
import { Chart } from './Chart'
import { useChartPalette, type ChartPalette } from './ChartColors'
import { calendar, pricePeriods, seriesFor, summarize, volumeDelta, movingAverage, priceWindow, candleRange } from './market'
import { analyzeCloses, summarizeSector } from './quant'
import { compact, num, pct, price, shortDate, tone } from './format'
import type { Candle, ChartPeriod, PageProps, Snapshot } from './types'

type WatchProps = PageProps & {
  editColors:()=>void
  candles:boolean; setCandles:(candles:boolean)=>void
  editWatch?:()=>void; days:ChartPeriod; setDays:(days:ChartPeriod)=>void
  studies:number[]; setStudies:(periods:number[])=>void
}

function Spark({values, color}: {values:(number|null)[];color:string}) {
  const id = useId()
  const numbers = values.filter(v=>v!==null)
  if (numbers.length<2) return <span className="muted">—</span>
  const min = Math.min(...numbers), span = Math.max(...numbers)-min
  const path = values.map((v,i)=>v==null?'':(i===0 || values[i-1]===null?'M':'L')
    + (i*100/(values.length-1)) + ' ' + (span ? 32 - (v-min)/span * 29 : 17)).join(' ')
  return <svg className="spark" viewBox="0 0 100 38" preserveAspectRatio="none" aria-hidden="true">
    <defs><linearGradient id={id} x1="0" y1="0" x2="0" y2="1">
      <stop stopColor={color} stopOpacity=".25"/><stop offset="1" stopColor={color} stopOpacity="0"/>
    </linearGradient></defs>
    {numbers.length===values.length && <path d={path+' L100 38 L0 38Z'} fill={'url(#'+id+')'}/>}
    <path d={path} fill="none" stroke={color} strokeWidth="1.65" vectorEffect="non-scaling-stroke" strokeLinejoin="round"/>
  </svg>
}

function Indicators({data}:{data:Snapshot}) {
  const days = useMemo(()=>{
    const symbols = new Set(data.assets.map(a=>a.symbol))
    const grouped = Map.groupBy(data.bars.filter(b=>symbols.has(b.symbol)), b=>b.day)
    return calendar(data.release, 20).map(day=>summarize(grouped.get(day)??[]))
  },[data])
  const last = days.at(-1)!, prev = days.at(-2)!
  const delta = volumeDelta(last,prev)
  return <section className="indicators" aria-label={t('Chỉ số toàn thị trường')}>
    <a className="panel" href="#screener" title={t('Bộ lọc tài sản')}>
      <span className="indicator-title"><Wallet/>{t('Giá trị giao dịch')}<ArrowUpRight/></span>
      <div className="metric"><strong>{compact(last.volume)} <small>USDT</small></strong>
        <Spark values={days.map(d=>d.volume)} color="var(--gold)"/></div>
      <small><b className={tone(delta)}>{pct(delta)}</b> {t('so với hôm trước')}{last.volumeCount!==data.assets.length && ' · '+last.volumeCount+' '+t('mã')}</small>
    </a>
    <a className="panel" href="#breadth" title={t('Độ rộng và sức mạnh ngành')}>
      <span className="indicator-title"><Users/>{t('Độ rộng thị trường')}<ArrowUpRight/></span>
      <div className="metric breadth">
        {last.count ? <><strong className="up"><ArrowUpRight/>{last.up}</strong><i/><strong className="down"><ArrowDownRight/>{last.down}</strong></> : <strong>—</strong>}
        <div className="breadth-bar" title={last.flat+' '+t('mã đi ngang')}>
          <i style={{background:'var(--up)',flex:last.up}}/><i style={{flex:last.flat}}/><i style={{background:'var(--down)',flex:last.down}}/>
        </div>
      </div>
      <small>{t('Tăng / giảm trong')} {last.count} {t('mã')}{last.flat>0 && ' · '+last.flat+' '+t('đi ngang')}</small>
    </a>
    <a className="panel" href="#flow" title={t('Dòng tiền')}>
      <span className="indicator-title"><ChartNoAxesCombined/>{t('Mua chủ động')}<ArrowUpRight/></span>
      <div className="metric"><strong>{last.buy==null?'—':num(last.buy*100)+'%'}</strong>
        <Spark values={days.map(d=>d.buy)} color="var(--indicator)"/></div>
      <small>{t('Tỷ lệ mua trung bình ·')} {last.buyCount} {t('mã')}</small>
    </a>
    <a className="panel" href="#momentum" title={t('Động lượng thị trường')}>
      <span className="indicator-title"><TrendingUp/>{t('Lợi suất trung bình')}<ArrowUpRight/></span>
      <div className="metric"><strong className={tone(last.change)}>{pct(last.change)}</strong>
        <Spark values={days.map(d=>d.change)} color={tone(last.change)==='down'?'var(--down)':'var(--up)'}/></div>
      <small>{t('Trong 1 ngày ·')} {last.count} {t('mã')}</small>
    </a>
  </section>
}

function Picker({data,symbol,onSymbol}:PageProps) {
  return <label className="pair">
    <Coin symbol={symbol} size={35}/><b>{names[symbol]??symbol}</b>
    <span>{symbol}/USDT</span><ChevronDown size={16}/>
    <select aria-label={t('Chọn tài sản')} value={symbol} onChange={e=>onSymbol(e.target.value)}>
      {data.assets.map(a=><option key={a.symbol} value={a.symbol}>{a.symbol} / USDT</option>)}
    </select>
  </label>
}

function periodLabel(n:ChartPeriod) {
  return typeof n==='string'?n:n>365?'MAX':n+t('N')
}

function Period<T extends ChartPeriod>({days, set, periods}:{days:T;set:(days:T)=>void;periods:T[]}) {
  return <SlidingTabs periods label={t('Khoảng thời gian')}>
    {periods.map(n=><button key={n} className={days===n?'active':''} aria-pressed={days===n} onClick={()=>set(n)}>{periodLabel(n)}</button>)}
  </SlidingTabs>
}

function pointLabel(day:string, bar:Candle|null) {
    return day+' UTC\n'+(!bar?t('Thiếu nến'):
      [t('Mở')+'   '+price(bar.open),t('Cao')+'   '+price(bar.high),t('Thấp')+'   '+price(bar.low),
      t('Đóng')+'   '+price(bar.close),t('Giá trị')+'   '+compact(bar.volume)+' USDT'].join('\n'))
}

type Average = {period:number; color:string; values:(number|null)[]; enabled:boolean}
function priceChart(rows:(Candle|null)[], dates:string[], candles:boolean, large:boolean, colors:ChartPalette,
  averages:Average[], labels:string[]):EChartsOption {
  const {up,down,wickUp,wickDown,line:accent} = colors
  const close = rows.at(-1)?.close
  const right = Math.max(72,price(close).length*7+14)
  const axis = {type:'category' as const,data:dates,boundaryGap:true, splitLine:{show:false}}
  const ohlc = rows.map(b=>b?[b.open,b.close,b.low,b.high]:[NaN,NaN,NaN,NaN])
  return {
    axisPointer:{link:[{xAxisIndex:'all'}]},
    tooltip:{trigger:'axis',confine:true,renderMode:'richText',axisPointer:{type:'line',lineStyle:{color:'#888'}},
      formatter:params=>{
        const i = (Array.isArray(params)?params[0]:params).dataIndex
        return labels[i]
      }},
    grid:[{left:9,right,top:15,bottom:70},{left:9,right,height:42,bottom:30}],
    xAxis:[{...axis,axisLabel:{show:false}},{...axis,gridIndex:1,axisLabel:{formatter:(v:string)=>v.length>10?v.slice(-5):shortDate(v),hideOverlap:true,margin:13}}],
    yAxis:[{type:'value',scale:true,position:'right',splitNumber:5,boundaryGap:['8%','8%'],
      axisLabel:{margin:13,formatter:(v:number)=>v>=100?num(v,0):String(Number(v.toPrecision(5)))}},
      {type:'value',gridIndex:1,show:false}],
    dataZoom:large?[{type:'inside',xAxisIndex:[0,1],minValueSpan:3,zoomOnMouseWheel:'ctrl'}]:undefined,
    series:[
      {
        ...(candles ? {type:'candlestick' as const, data:ohlc,barMaxWidth:18,
          itemStyle:{color:up,color0:down,borderColor:wickUp,borderColor0:wickDown}} :
          {type:'line' as const, data:rows.map(r=>r?.close??null),showSymbol:dates.length<=4,smooth:.13,
            lineStyle:{width:2,color:accent},itemStyle:{color:accent},
            areaStyle:{color:{type:'linear' as const,x:0,y:0,x2:0,y2:1,colorStops:[
              {offset:0,color:accent+'61'},{offset:1,color:accent+'00'}]}}}),
        markLine:close?{precision:12,silent:true,symbol:'none',label:{show:false},
          lineStyle:{color:accent,opacity:.58,width:1,type:'dashed'}, data:[{yAxis:close}]}:undefined,
      },
      ...averages.filter(a=>a.enabled).map(({period,color,values})=>({
        type:'line' as const,name:'SMA '+period,data:values,showSymbol:false,connectNulls:false,
        lineStyle:{width:1.5,color,type:period===7?'solid' as const:'dashed' as const},itemStyle:{color},
      })),
      {type:'bar',xAxisIndex:1,yAxisIndex:1,barMaxWidth:14,
        data:rows.map(b=>({value:b?.volume??'-',itemStyle:{color:b && b.close<b.open?down:up,opacity:.55}}))},
    ],
  }
}

function PricePanel(props:WatchProps & {large?:boolean}) {
  const {data,symbol,large,watchlist,toggleWatch,setDays,studies,setStudies} = props
  const periods:ChartPeriod[]=data.hourly_bars?.length ? ['4H','1D',...pricePeriods(data)] : pricePeriods(data)
  const days=periods.includes(props.days)?props.days:periods.at(-1)!
  const intraday=typeof days==='string'
  const {candles,setCandles} = props
  const language = document.documentElement.lang
  const colors = useChartPalette()
  const {dates, rows, option, averages, labels, total, end, change, range} = useMemo(()=>{
    const {history,dates,end,dailyChange}=priceWindow(data,symbol,days)
    const rows=history.slice(-dates.length)
    const closes=history.map(b=>b?.close??null)
    const range=intraday?candleRange(rows):null
    const averages=[7,30].map((period,i)=>({
      period, enabled:studies.includes(period), color:i?colors.sma30:colors.sma7,
      values:movingAverage(closes,period).slice(-dates.length),
    }))
    const labels=rows.map((bar,i)=>pointLabel(dates[i],bar)+averages.filter(a=>a.enabled)
      .map(a=>'\nSMA '+a.period+'   '+price(a.values[i])).join(''))
    return {dates, rows, averages, labels, end, range, change:intraday?range?.change:dailyChange,
      total:intraday?null:analyzeCloses(closes.slice(-dates.length)).change,
      option:priceChart(rows,dates,candles,!!large,colors,averages,labels)}
  },[data,symbol,days,intraday,candles,large,colors,language,studies])
  const current = rows.at(-1)
  const summary = intraday?range:current
  const watch = watchlist.includes(symbol)
  return <section className="panel price-panel" aria-label={t('Diễn biến giá')}>
    <div className="panel-head price-head">
      <Picker {...props}/>
      <div className="chart-tools">
        <Period days={days} set={n=>setDays(typeof n==='number'&&n>365?0:n)} periods={periods}/>
        <SlidingTabs>
          <button title={t('Đường giá')} aria-label={t('Đường giá')} aria-pressed={!candles} onClick={()=>setCandles(false)}><ChartSpline size={17}/></button>
          <button title={t('Nến')} aria-label={t('Nến')} aria-pressed={candles} onClick={()=>setCandles(true)}><ChartCandlestick size={17}/></button>
        </SlidingTabs>
        <button className="icon-btn" title={t('Màu biểu đồ')} aria-label={t('Màu biểu đồ')} onClick={props.editColors}>
          <Palette size={17}/></button>
        {large ? <button className="icon-btn star" aria-label={t('Theo dõi')+' '+symbol} aria-pressed={watch} onClick={()=>toggleWatch(symbol)}>
          <Star size={18} fill={watch?'currentColor':'none'}/></button>
          : <a className="icon-btn" title={t('Mở biểu đồ')} aria-label={t('Mở biểu đồ')} href="#terminal"><Expand size={17}/></a>}
      </div>
    </div>
    <div className="quote"><strong key={symbol}>{price(current?.close)}</strong>
      <span className={'change '+tone(change)}>{change!=null && change!==0 && (change>0?<ArrowUpRight/>:<ArrowDownRight/>)}{pct(change)} · {intraday?days:'1'+t('N')}</span>
      <a href="#asset" className="text-link">{t('Hồ sơ')} {symbol}<ArrowUpRight size={15}/></a>
    </div>
    {(large || intraday) && <div className="ohlc">{intraday && <strong>{periodLabel(days)}</strong>}{[t('Mở'),t('Cao'),t('Thấp'),t('Giá trị')].map((s,i)=><div key={s}>{s} <b>
      {i===3?compact(summary?.volume)+' USDT':price([summary?.open,summary?.high,summary?.low][i])}</b></div>)}</div>}
    <div className="studies">
      {averages.map(a=><button key={a.period} aria-pressed={a.enabled}
        title={t('Trung bình giá đóng cửa')+' · '+a.period+' '+t(intraday?'giờ':'ngày')}
        onClick={()=>setStudies(a.enabled?studies.filter(p=>p!==a.period):[...studies,a.period])}>
        <i style={{color:a.color}}>{a.enabled&&<Check size={11}/>}</i>
        SMA {a.period} <b>{price(a.values.at(-1))}</b>
      </button>)}
      <span key={days} className="window-return">{intraday
        ? <b>{rows.filter(Boolean).length}/{rows.length} {t('nến')} · 1H</b>
        : <>{periodLabel(days)} <b className={tone(total)}>{pct(total)}</b></>}</span>
    </div>
    {rows.some(Boolean)?<div className="price-plot">
      <Chart label={t('Giá và giá trị giao dịch')+' '+symbol+' '+t('trong')+' '+(intraday?days+' · 1H':days+' '+t('ngày. Dùng phím trái và phải để xem từng nến.'))}
        height={large?405:285} points={labels} option={option}/>
      <i className="plot-sweep" aria-hidden="true" key={symbol+'-'+days+'-'+candles}/>
    </div> : <p className="muted">{t('Chưa có nến trong kỳ đã chọn.')}</p>}
    <div className="chart-meta"><span>{intraday?t('Binance Spot · Nến 1 giờ'):large?t('Ctrl + cuộn để thu phóng'):t('Binance Spot · Nến 1 ngày')}</span>
      <span>{!intraday && rows.includes(null)?rows.filter(Boolean).length+' / '+rows.length+' '+t('nến'):dates[0]+' – '+end+' UTC'}</span>
    </div>
  </section>
}

function Watchlist({data,symbol,onSymbol,watchlist,editWatch}:WatchProps) {
  const [tab,setTab] = useState(0)
  const marker=useSlidingMarker()
  const dates = calendar(data.release,14)
  const saved = watchlist.filter(s=>data.assets.some(a=>a.symbol===s))
  const displayed = tab===0 ? saved : data.bars.filter(b=>b.day===data.release && b.change_1d!=null &&
    (tab===1 ? b.change_1d>0 : b.change_1d<0) && data.assets.some(a=>a.symbol===b.symbol))
    .sort((a,b)=>Math.abs(b.change_1d!)-Math.abs(a.change_1d!)).slice(0,6).map(b=>b.symbol)
  return <section className="panel watch">
    <div className="panel-head">
      <div ref={marker} className="watch-tabs" role="group" aria-label={t('Xếp hạng biến động ngày')}>
        {[t('Theo dõi'),t('Tăng mạnh'),t('Giảm mạnh')].map((name,i)=>
          <button key={name} aria-pressed={tab===i} onClick={()=>setTab(i)}>
            {!i && <Star size={16}/>}{name}
          </button>)}
      </div>
      <button className="icon-btn add" aria-label={t('Thêm tài sản')} onClick={editWatch}><Plus size={18}/></button></div>
    <div className="watch-grid watch-labels"><span>{t('Tài sản')}</span><span>{t('14 ngày')}</span><span>{t('Giá (USDT)')}</span><span>{t('1 ngày')}</span></div>
    <div key={tab} className="watch-rows">
      {displayed.map(s=>{
        const bars = seriesFor(data.bars,s,dates)
        const bar = bars.at(-1)
        const trend = bars[0] && bar ? bar.close-bars[0].close : null
        return <button key={s} className="watch-grid" aria-pressed={s===symbol} onClick={()=>onSymbol(s)}>
          <span><Coin symbol={s}/><b>{s}</b></span>
          <Spark values={bars.map(b=>b?.close??null)} color={trend==null?'var(--muted)':trend<0?'var(--down)':'var(--up)'}/>
          <span>{price(bar?.close)}</span><span className={tone(bar?.change_1d)}>{pct(bar?.change_1d)}</span>
        </button>
      })}
      {!displayed.length && (tab===0 ? <button className="btn" onClick={editWatch}>{t('Chọn mã để theo dõi')}</button>
        : <p className="muted p-5">{t('Không có mã')} {tab===1?t('tăng'):t('giảm')} {t('trong ngày.')}</p>)}
    </div>
    <a className="watch-link" href="#screener">{t('Xem tất cả')} {data.assets.length} {t('mã')} <ArrowUpRight size={15}/></a>
  </section>
}

function Heatmap({data,onSymbol}:PageProps) {
  const [days,setDays] = useState(1)
  const [ranked,setRanked] = useState(false)
  const today = new Map(data.bars.filter(b=>b.day===data.release).map(b=>[b.symbol,b.change_1d]))
  const limit = days===1?.05:days===7?.15:.3
  const sectors = Array.from(Map.groupBy(data.assets,a=>a.sector),([sector,assets])=>{
    const rows = assets.map(a=>({symbol:a.symbol,change:days===1?today.get(a.symbol):days===7?a.ret_7d:a.ret_30d}))
      .sort((a,b)=>(b.change??-Infinity)-(a.change??-Infinity) || a.symbol.localeCompare(b.symbol))
    const stats=summarizeSector(rows.flatMap(({symbol,change})=>change==null?[]:[{symbol,change}]))
    return {sector,rows,...stats}
  }).sort((a,b)=>(b.mean??-Infinity)-(a.mean??-Infinity) || a.sector.localeCompare(b.sector))
  const scale=Math.max(...sectors.map(s=>Math.abs(s.mean??0)))||1
  function inspect(s:string) {onSymbol(s);location.hash='asset'}
  return <section className="panel market-map">
    <div className="panel-head">
      <h2><Layers size={19}/>{t('Bản đồ thị trường')}</h2>
      <div className="map-tools">
        <SlidingTabs label={t('Hiển thị theo ngành')}>
          <button aria-pressed={!ranked} onClick={()=>setRanked(false)}><Grid2X2 size={14}/>{t('Bản đồ')}</button>
          <button aria-pressed={ranked} onClick={()=>setRanked(true)}><ChartBar size={14}/>{t('Xếp hạng')}</button>
        </SlidingTabs>
        <Period days={days} set={setDays} periods={[1,7,30]}/>
      </div>
    </div>
    {ranked ? <div className="map-rank" role="table" aria-label={t('Xếp hạng')}>
      <div className="rank-row muted" role="row">
        {['Ngành','Lợi suất trung bình','Mã tăng','Trung vị','Dẫn đầu'].map(label=>
          <span key={label} role="columnheader">{t(label)}</span>)}
      </div>
      {sectors.map(({sector,rows,mean,median,count,up,leader})=>
        <div className="rank-row" role="row" key={sector}>
          <b role="rowheader">{sector}</b>
          <div className="rank-mean" role="cell"><span className="rank-bar" aria-hidden="true">
            <i className={tone(mean)} style={{width:Math.abs(mean??0)/scale*50+'%'}}/>
          </span><b className={tone(mean)}>{pct(mean)}</b></div>
          <span role="cell">{count?up+' / '+count:'—'}</span><span role="cell" className={tone(median)}>{pct(median)}</span>
          <div role="cell">{leader ? <button className="map-leader" onClick={()=>inspect(leader)}>
            <Coin size={21} symbol={leader}/><b>{leader}</b><span className={tone(rows[0].change)}>{pct(rows[0].change)}</span>
          </button> : '—'}</div>
        </div>)}
    </div> : <div className="map-sectors">
      {sectors.map(({sector,rows,mean,count})=>
        <div key={sector}>
          <a className="sector-name" href="#sectors">{sector}<small>{count}/{rows.length}</small>
            <b className={tone(mean)}>{pct(mean)}</b></a>
          <div className="tiles">
            {rows.map(({symbol:s,change:v})=>{
                const bg = !v?'var(--line)':`color-mix(in srgb, var(--${tone(v)}) ${13+Math.min(1,Math.abs(v)/limit)*34}%, var(--panel))`
                return <button key={s} style={{background:bg}} onClick={()=>inspect(s)}>
                  <b>{s}</b>{pct(v)}</button>
              })}
          </div>
        </div>)}
    </div>}
    <div className="map-foot">
      <small>{t('Mỗi ngành tính trung bình trên các mã có lợi suất trong kỳ.')}</small>
      {!ranked && <span>{pct(-limit)}<i aria-hidden="true"/>{pct(limit)}</span>}
    </div>
  </section>
}

export function Overview(props:WatchProps) {
  return <>
    <Indicators data={props.data}/>
    <Board id="overview" className="market-grid" wideFrom={2}>
      <PricePanel {...props}/><Watchlist {...props}/>
      <Heatmap {...props}/>
    </Board>
  </>
}
export function Terminal(props:WatchProps) {
  return <>
    <Board id="terminal" className="market-grid"><PricePanel {...props} large/><Watchlist {...props}/></Board>
    <div className="related"><a className="btn" href="#flow">{t('Dòng tiền')} {props.symbol}</a><a className="btn" href="#compare">{t('So sánh tài sản')}</a></div>
  </>
}

export function AssetView(props:PageProps) {
  const {data,symbol,watchlist,toggleWatch} = props
  const asset = data.assets.find(a=>a.symbol===symbol)!
  const latestDay = data.defi.map(r=>r.day).sort().at(-1)
  const defi = data.defi.find(r=>r.symbol===symbol && r.day===latestDay)
  const bars = data.bars.filter(b=>b.symbol===symbol).sort((a,b)=>b.day.localeCompare(a.day))
  const bar = bars.find(b=>b.day===data.release)
  const watched = watchlist.includes(symbol)
  return <>
    <section className="panel">
      <div className="panel-head">
        <Picker {...props}/>
        <button className="btn star" aria-pressed={watched} onClick={()=>toggleWatch(symbol)}>
          <Star size={16} fill={watched?'currentColor':'none'}/>{watched?t('Đang theo dõi'):t('Theo dõi')}</button>
      </div>
      <div className="kpis">{[[t('Đóng cửa · USDT'), price(bar?.close)], [t('Lợi suất 7 ngày'),pct(asset.ret_7d)],
        [t('Lợi suất 30 ngày'),pct(asset.ret_30d)],[t('Biến động năm hóa · 30N'), asset.vol_30d_ann==null?'—':num(asset.vol_30d_ann*100)+'%']]
        .map(([label,value])=><div className="kpi" key={label}><label>{label}</label><strong>{value}</strong></div>)}</div>
      <div className="related"><a href="#terminal" className="btn primary">{t('Biểu đồ giá')}</a><a className="btn" href="#flow">{t('Dòng tiền')}</a><a className="btn" href="#compare">{t('So sánh')}</a></div>
    </section>
    <Board id="asset" className="grid-2" wideFrom={2}>
      <section className="panel"><h2>{t('Xếp hạng ·')} {asset.sector}</h2>
        <dl>{[[t('Hạng trong ngành'),asset.position??'—'],[t('Điểm / 100'),asset.score==null?'—':num(asset.score*100)],
          [t('Yếu tố có dữ liệu'),asset.factors],[t('Trạng thái'),asset.status],[t('Ngày DeFi dùng tính điểm'),asset.snapshot??'—']]
          .map(([k,v])=><div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>
        <small>{t('Chỉ so hạng trong ngành. PARTIAL nghĩa là thiếu một số yếu tố. Beta đang được đối soát.')}</small></section>
      <section className="panel"><h2>DeFi · {latestDay??t('Chưa có dữ liệu')}</h2>
        <dl>{[['TVL',defi?.tvl,defi?.tvl_status],[t('Phí 30 ngày'),defi?.fees,defi?.fees_30d_status],[t('Doanh thu 30 ngày'),defi?.revenue,defi?.revenue_30d_status]]
          .map(([k,v,status])=><div key={String(k)}><dt>{k} · USD</dt><dd>{typeof v==='number'?compact(v):'—'} <small>{status}</small></dd></div>)}</dl>
        <a className="text-link" href="#defi">{t('Xem dữ liệu giao thức')} <ArrowUpRight size={15}/></a></section>

    <section className="panel"><div className="panel-head"><h2>{t('Nến ngày ·')} {symbol}/USDT</h2><span className="muted">UTC</span></div>
      <div className="table-wrap history"><table><thead><tr>{[t('Ngày'),t('Mở'),t('Cao'),t('Thấp'),t('Đóng'),t('Thay đổi'),t('Giá trị (USDT)'),t('Đóng OKX')]
        .map(col=><th key={col}>{col}</th>)}</tr></thead>
        <tbody>{bars.map(b=><tr key={b.day}><td>{b.day}</td><td>{price(b.open)}</td><td>{price(b.high)}</td><td>{price(b.low)}</td>
          <td>{price(b.close)}</td><td className={tone(b.change_1d)}>{pct(b.change_1d)}</td><td>{compact(b.volume)}</td><td>{price(b.okx)}</td></tr>)}</tbody>
      </table></div>
    </section>
    </Board>
  </>
}
