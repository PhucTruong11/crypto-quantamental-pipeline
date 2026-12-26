import { useState } from 'react'
import { ArrowUpRight, ChartNoAxesCombined, Clock3, Layers } from 'lucide-react'
import { t } from './i18n'
import { Board } from './Board'
import { SlidingTabs, usePriceWindow } from './SectionTabs'
import { Chart, noirPalette } from './Chart'
import { Metric, Trend, WindowBar } from './QuantViews'
import { Coin } from './Coin'
import { compact, num, pct, shortDate, tone } from './format'
import { calendar } from './market'
import { analyzeCloses, prices, relativeRisk, sessionProfile, summarizeSector } from './quant'
import type { PageProps, Snapshot } from './types'

export function AssetPicker({data,symbol,onSymbol}:PageProps) {
  return <><Coin symbol={symbol} size={28}/>
    <select value={symbol} aria-label={t('Chọn tài sản')} onChange={e=>onSymbol(e.target.value)}>
      {data.assets.map(a=><option key={a.symbol} value={a.symbol}>{a.symbol} / USDT</option>)}
    </select></>
}

function Benchmark({data,value,set}:{data:Snapshot;value:string;set:(s:string)=>void}) {
  return <label className="quant-tools">{t('Mốc so sánh')}
    <select value={value} onChange={e=>set(e.target.value)}>
      {data.assets.map(a=><option key={a.symbol}>{a.symbol}</option>)}
    </select>
  </label>
}

function returns(data:Snapshot,dates:string[]) {
  return data.assets.map(a=>{
    const closes=prices(data.bars,a.symbol,dates)
    return {...a,closes,...analyzeCloses(closes)}
  })
}

export function Breadth({data,onSymbol}:PageProps) {
  const colors = noirPalette()?.series ?? ['#82d7ff','#fbcb87','#c998ff']
  const [period,setPeriod,periods]=usePriceWindow(data,7,[7,30,60,90])
  const [benchmark,setBenchmark]=useState('BTC')
  const [sector,setSector]=useState('')
  const dates=calendar(data.release,period)
  const universe=returns(data,dates)
  const ranked=universe.flatMap(r=>r.complete?[{...r,change:r.change!}]:[])
  const selected=universe.find(a=>a.symbol===benchmark)??universe[0]
  const base=selected.complete?selected.change:null
  const peers=ranked.filter(a=>a.symbol!==selected.symbol)
  const groups=[...new Set(universe.map(a=>a.sector))].sort().map(name=>{
    const group=ranked.filter(a=>a.sector===name)
    return {name,group,total:universe.filter(a=>a.sector===name).length,...summarizeSector(group)}
  }).sort((a,b)=>(b.mean??-Infinity)-(a.mean??-Infinity))
  const current=groups.find(g=>g.name===sector)??groups[0]
  const market=summarizeSector(ranked)
  const path=(group:typeof ranked)=>dates.map((_,i)=>group.length?
    group.reduce((sum,r)=>sum+r.closes[i]!/r.first!-1,0)/group.length:null)
  const display=(n:number|null)=><span className={tone(n)}>{pct(n)}</span>
  return <>
    <WindowBar periods={periods} dates={dates} setPeriod={setPeriod}>
      <Benchmark data={data} value={selected.symbol} set={setBenchmark}/>
      <small>{ranked.length}/{universe.length} {t('mã đủ')} {dates.length} {t('giá đóng cửa')}</small>
    </WindowBar>
    <div className="kpis">
      <Metric label={t('Mã tăng')} value={market.up+' / '+market.count} note={t('Lợi suất dương theo USDT')}/>
      <Metric label={t('Vượt mốc')} value={base==null?'—':peers.filter(r=>r.change>base).length+' / '+peers.length}
        note={selected.symbol+' · '+pct(base)}/>
      <Metric label={t('Trung vị')} value={pct(market.median)} color={tone(market.median)} note={t('Lợi suất cả kỳ')}/>
      <Metric label={t('Giảm nhưng vượt mốc')} value={base==null?'—':String(peers.filter(r=>r.change<0 && r.change>base).length)}
        note={t('Loại mã tham chiếu')}/>
    </div>
    <Board id="breadth" className="quant-split" wideFrom={2}>
      <section className="panel">
        <div className="panel-head"><h2><Layers size={18}/>{t('Sức mạnh từng ngành')}</h2>
          <small>{t('Chọn ngành để phân tích')}</small></div>
        <div className="table-wrap"><table>
          <thead><tr>{['Ngành','Mã tăng','Trung bình','Trung vị','Dẫn đầu','Bỏ mã dẫn đầu'].map(s=><th key={s}>{t(s)}</th>)}</tr></thead>
          <tbody>{groups.map(g=><tr key={g.name} className={current===g?'active-row':''}>
            <td><button className="sector-pick" aria-pressed={current===g} onClick={()=>setSector(g.name)}>{g.name}</button></td>
            <td>{g.up}/{g.count}</td><td>{display(g.mean)}</td><td>{display(g.median)}</td>
            <td>{g.leader??'—'}</td><td>{display(g.withoutLeader)}</td>
          </tr>)}</tbody>
        </table></div>
        <p className="q-note">{t('Mỗi mã có trọng số bằng nhau. Bỏ một mã có lợi suất cao nhất để đo mức phụ thuộc của ngành.')}</p>
      </section>
      <section className="panel">
        <div className="panel-head"><h2>{current.name}</h2><small>{current.count}/{current.total} {t('mã có dữ liệu')}</small></div>
        <strong className="q-big">{display(current.mean)}</strong>
        <p className="q-note">{t('Bỏ mã dẫn đầu')} · {current.leader??'—'} → {display(current.withoutLeader)}</p>
        <div className="quant-ranking lab-list">
          {[...current.group].sort((a,b)=>b.change-a.change).map(r=><button key={r.symbol} onClick={()=>onSymbol(r.symbol)}>
            <Coin symbol={r.symbol} size={21}/><b>{r.symbol}</b>{display(r.change)}
          </button>)}
        </div>
      </section>
      <section className="panel">
        <div className="panel-head"><h2><ChartNoAxesCombined size={19}/>{t('Đóng góp của mã dẫn đầu')}</h2><small>{current.name}</small></div>
        {current.count>0?<Trend dates={dates} label={t('Hiệu suất theo ngành')} series={[
          {name:current.name,values:path(current.group),color:colors[0]},
          ...(current.count>1?[{name:t('Bỏ mã dẫn đầu'),values:path(current.group.filter(r=>r.symbol!==current.leader)),color:colors[1]}]:[]),
          ...(base!=null?[{name:selected.symbol,values:selected.closes.map(v=>v!/selected.first!-1),color:colors[2]}]:[]),
        ]}/>:<p className="muted">{t('Chưa có dữ liệu')}</p>}
        <p className="q-note">{t('Dùng danh mục hiện tại và các mã đủ giá cả kỳ. Mã dẫn đầu được xác định cuối kỳ. Đây là phân tích hồi cứu.')}</p>
      </section>
    </Board>
  </>
}

export function Exposure(props:PageProps) {
  const colors = noirPalette()?.series ?? ['#71c8fa','#fbc278']
  const {symbol,data,onSymbol}=props
  const [period,setPeriod,periods]=usePriceWindow(data,60)
  const [benchmark,setBenchmark]=useState(symbol==='BTC'?'ETH':'BTC')
  const dates=calendar(data.release,period)
  const all=returns(data,dates)
  const base=all.find(a=>a.symbol===benchmark)??all[0]
  const fits=all.map(a=>({...a,...relativeRisk(base.returns,a.returns)}))
  const focus=fits.find(a=>a.symbol===symbol)!
  const {beta,intercept,r2,count}=focus
  const expected=base.returns.map(v=>v==null||beta==null||intercept==null?null:intercept+beta*v)
  return <>
    <WindowBar periods={periods} dates={dates} setPeriod={setPeriod}>
      <AssetPicker {...props}/><Benchmark data={data} value={base.symbol} set={setBenchmark}/>
    </WindowBar>
    <div className="kpis">
      <Metric label={'Beta · '+base.symbol} value={num(beta,3)} note={t('Độ nhạy tuyến tính')}/>
      <Metric label={t('Hệ số chặn ngày')} value={pct(intercept)} note={t('Hồi quy OLS')} color={tone(intercept)}/>
      <Metric label="R²" value={r2==null?'—':num(r2*100)+'%'} note={t('Tỷ lệ phương sai được giải thích')}/>
      <Metric label={t('Ngày ghép cặp')} value={count+' / '+period} note={t('Yêu cầu độ phủ 80%')}/>
    </div>
    <Board id="exposure" className="quant-split">
      <section className="panel">
        <div className="panel-head"><h2>{symbol} · {t('Thực tế và ước lượng')}</h2><small>{base.symbol} · UTC</small></div>
        {beta==null?<p className="muted">{t('Thiếu cặp lợi suất hoặc mã tham chiếu không biến động.')}</p>:
          <Trend dates={dates.slice(1)} label={t('Thực tế và ước lượng')} series={[
            {name:symbol,values:focus.returns,color:colors[0]},
            {name:t('Ước lượng'),values:expected.map((v,i)=>focus.returns[i]==null?null:v),color:colors[1]},
          ]}/>}
        <p className="q-note">{t('Ước lượng = hệ số chặn + beta × lợi suất tham chiếu. Dùng lợi suất ngày cùng kỳ, không trừ lãi suất phi rủi ro. Đây không phải dự báo.')}</p>
      </section>
      <section className="panel">
        <div className="panel-head"><h2>{t('Xếp theo beta')}</h2><small>{base.symbol}</small></div>
        <div className="quant-ranking">
          {fits.filter(a=>a.symbol!==base.symbol).sort((a,b)=>(b.beta??-Infinity)-(a.beta??-Infinity)).map(a=>
            <button key={a.symbol} onClick={()=>onSymbol(a.symbol)} aria-pressed={a.symbol===symbol}>
              <Coin symbol={a.symbol} size={21}/><b>{a.symbol}</b><small>{a.count}/{period}</small><span>{num(a.beta,3)}</span>
            </button>)}
        </div>
      </section>
    </Board>
  </>
}

const hourText=(hour:number)=>String(hour).padStart(2,'0')
export function Sessions(props:PageProps) {
  const {data,symbol}=props
  const [offset,setOffset]=useState<0|7>(0)
  const [hour,select]=useState<number|null>(null)
  const [period,setPeriod]=useState(7)
  const longHistory=data.hourly_days?.some(row=>row.net_by_hour)
  const days=longHistory?period:7
  if(!data.flow?.length)return <section className="panel">{t('Chưa có dữ liệu dòng lệnh')}</section>
  const {cells,dates,hours,week,start,end}=sessionProfile(data,symbol,offset,days)
  const labels=days===7?dates.map(shortDate):Array.from({length:7},(_,i)=>
    new Date(Date.UTC(2024,0,1+i)).toLocaleDateString(document.documentElement.lang,{weekday:'short',timeZone:'UTC'}))
  const ordered=hours.filter(h=>h.avg!=null).sort((a,b)=>Math.abs(b.avg!)-Math.abs(a.avg!))
  const selected=hours[hour??ordered[0]?.hour??0]
  const peak=Math.abs(ordered[0]?.avg??0)||1
  const matrix=hours.map(({hour})=>labels.map((_,i)=>{
    // A rolling 168-hour window may touch eight distinct dates.
    if(days===7)return cells.get(dates[i]+'T'+hourText(hour))
    const {sum,count}=week[hour][i]
    return count?sum/count:null
  }))
  const cellPeak=Math.max(1,...matrix.flat().map(v=>Math.abs(v??0)))
  const palette=noirPalette()
  const daily=dates.map(d=>cells.get(d+'T'+hourText(selected.hour))??null)
  const unit=offset?'UTC+7':'UTC'
  const color=(n:number|null)=>n==null||n===0?'var(--muted)':n>0?'var(--up)':'var(--down)'
  return <>
    <div className="quant-toolbar">
      <div className="quant-tools"><AssetPicker {...props}/>
        <SlidingTabs>{([0,7] as const).map(z=>
          <button key={z} aria-pressed={offset===z} onClick={()=>{setOffset(z);select(null)}}>{z?t('Việt Nam · UTC+7'):'UTC'}</button>)}</SlidingTabs>
      </div>
      <div className="quant-tools">
        <small>{start?.slice(0,16).replace('T',' ')} – {end?.slice(0,16).replace('T',' ')} UTC</small>
        {longHistory&&<SlidingTabs periods label={t('Kỳ phân tích')}>
          {[7,30,90].map(n=><button key={n} aria-pressed={days===n} onClick={()=>{setPeriod(n);select(null)}}>{n}{t('N')}</button>)}
        </SlidingTabs>}
      </div>
    </div>
    <Board id="sessions" className="grid-2" wideFrom={2}>
      <section className="panel">
        <div className="panel-head"><h2><Clock3 size={18}/>{t('Đồng hồ dòng tiền')}</h2><small>{cells.size}/{days*24} {t('giờ')}</small></div>
        <svg className="session-clock" viewBox="-166 -166 332 332" role="img" aria-label={t('Dòng tiền trung bình theo giờ')}>
          {[62,105,143].map(r=><circle key={r} r={r} stroke="var(--line)" fill="none" strokeDasharray={r===105?'none':'2 5'}/>)}
          {hours.map(h=>{
            const angle=h.hour*15
            const y=-105-(h.avg??0)/peak*34
            return <g key={angle} transform={'rotate('+angle+')'} onClick={()=>select(h.hour)} style={{cursor:'pointer'}}>
              <title>{hourText(h.hour)}:00 · {compact(h.avg)} USDT · {h.count}/{days}</title>
              <path d="M-7 -63 L-18 -144 H18 L7 -63 Z" fill={h===selected?'#ffffff17':'transparent'}/>
              <line y1="-105" y2={y} stroke={color(h.avg)} strokeWidth={h===selected?11:7} strokeLinecap="round" opacity={h.avg==null?.25:1}/>
              <text transform={'translate(0 -154) rotate('+(-angle)+')'} fill={h===selected?'var(--gold)':'var(--muted)'}>{hourText(h.hour)}</text>
            </g>
          })}
          <text y="-20" fill="var(--muted)">{hourText(selected.hour)}:00 · {unit}</text>
          <text y="4" className="clock-amount" fill={color(selected.avg)}>{compact(selected.avg)}</text>
          <text y="24" fill="var(--muted)">USDT · {selected.count}/{days}</text>
        </svg>
        <p className="q-note">{t('Mỗi thanh là dòng tiền ròng trung bình của một giờ. Hướng ra là mua ròng, hướng vào là bán ròng.')}</p>
      </section>
      <section className="panel">
        <div className="panel-head"><h2>{t('Khung giờ nổi bật')}</h2><small>{symbol} · USDT</small></div>
        <div className="quant-rank-head hours-head"><span>{unit}</span><span>{t('Số ngày')}</span><span>{t('Trung bình')}</span></div>
        <div className="quant-ranking hours-list">
          {ordered.map(h=><button key={h.hour} aria-pressed={h===selected} onClick={()=>select(h.hour)}>
            <b>{hourText(h.hour)}:00</b><span>{h.count}/{days}</span>
            <i><i style={{width:Math.abs(h.avg!)/peak*100+'%',background:color(h.avg)}}/></i>
            <span className={tone(h.avg)}>{compact(h.avg)}</span>
          </button>)}
          {!ordered.length&&<p className="q-note">{t('Chưa có dữ liệu')}</p>}
        </div>
        <p className="q-note">{t('Xếp theo độ lớn tuyệt đối của trung bình mỗi giờ. Bỏ các giờ thiếu dữ liệu.')}</p>
      </section>
      <section className="panel">
        <div className="panel-head"><h2>{days===7?t('Dòng tiền theo ngày và giờ'):t('Dòng tiền trung bình theo thứ và giờ')}</h2>
          <a className="text-link" href="#flow">{t('Dòng tiền')} {symbol}<ArrowUpRight size={15}/></a></div>
        {days>7&&<>
          <div className="quant-highlight"><b>{symbol} · {hourText(selected.hour)}:00 {unit}</b>
            <span>{t('Trung bình')} <b className={tone(selected.avg)}>{compact(selected.avg)} USDT</b></span>
            <small>{t('Chọn một giờ trong bảng để xem từng ngày.')}</small></div>
          <Chart height={200} label={t('Dòng tiền ròng')+' · '+hourText(selected.hour)+':00 '+unit}
            points={dates.map((d,i)=>d+' · '+num(daily[i])+' USDT')}
            option={{grid:{top:15,left:6,right:12,bottom:8,containLabel:true},
              tooltip:{trigger:'axis',confine:true,valueFormatter:v=>num(typeof v==='number'?v:null)+' USDT'},
              xAxis:{type:'category',data:dates,axisLabel:{formatter:shortDate,hideOverlap:true}},
              yAxis:{type:'value',axisLabel:{formatter:(v:number)=>compact(v)}},
              series:[{type:'bar',name:symbol,barMaxWidth:18,data:daily.map(v=>({value:v??'-',
                itemStyle:{color:v!=null&&v<0?palette?.down??'#fa8699':palette?.up??'#57d6b2'}}))}]}}/>
        </>}
        <div className="table-wrap"><table className="hour-map">
          <thead><tr><th>{unit}</th>{labels.map((label,i)=><th key={i}>{label}</th>)}</tr></thead>
          <tbody>{hours.map(h=><tr key={h.hour} className={h===selected?'active-row':''}>
            <th><button onClick={()=>select(h.hour)}>{hourText(h.hour)}:00</button></th>
            {matrix[h.hour].map((value,i)=>{
              const label=labels[i]+' · '+hourText(h.hour)+':00 '+unit+' · '+num(value)+' USDT'
                +(days===7?'':' · n = '+week[h.hour][i].count)
              return <td key={i} style={{background:value==null?undefined:
                'color-mix(in srgb,'+color(value)+' '+(8+Math.sqrt(Math.abs(value)/cellPeak)*40)+'%,transparent)'}}>
                <button title={label} aria-label={label} onClick={()=>select(h.hour)}>{compact(value)}</button></td>
            })}</tr>)}</tbody>
        </table></div>
        <p className="q-note">{days>7?t('Tính theo giờ mở nến trong các ngày UTC đã chốt. Dấu — biểu thị thiếu dữ liệu.'):t('Giờ mở nến Binance Spot. Dấu — là ô thiếu hoặc ngoài cửa sổ 168 giờ. Đổi múi giờ chỉ đổi cách nhóm.')}</p>
      </section>
    </Board>
  </>
}
