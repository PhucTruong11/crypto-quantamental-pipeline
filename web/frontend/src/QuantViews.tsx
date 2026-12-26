import { Board } from './Board'
import { SlidingTabs, usePriceWindow } from './SectionTabs'
import { t } from './i18n'
import { useState, type ReactNode } from 'react'
import { ChartNoAxesCombined, ArrowUpRight, ArrowDownRight, Grid3X3, Layers, X, Scale } from 'lucide-react'
import { use } from 'echarts/core'
import { ScatterChart } from 'echarts/charts'
import { Chart, noirPalette } from './Chart'
import { Coin } from './Coin'
import { calendar } from './market'
import { analyzeCloses, pearson, prices, riskProfile, simulate } from './quant'
import { num, pct, price, shortDate, tone } from './format'
import type { PageProps, Snapshot } from './types'
import './quant.css'

use([ScatterChart])

const defaultColors = ['#71c8fa','#a891ff','#59d6b6','#ffbd77','#fe8597','#8da5ff','#50cdc8','#ebb2ed']
const axisPercent = (v:number) => num(v*100, Math.abs(v)<.01 ? 1 : 0)+'%'
const unsigned = (v:number|null) => pct(v).replace(/^\+/,'')
const labelDate = (day:string) => day.split('-').reverse().join('/')
const pctPoint = (v:unknown) => typeof v==='number' ? pct(v) : '—'
const grid = {top:18,bottom:8,left:6,right:18,containLabel:true}

export function WindowBar({dates, setPeriod, children,periods}:{
  dates:string[];setPeriod:(n:number)=>void; children:ReactNode;periods:number[]
}) {
  return <div className="quant-toolbar">
    <div className="quant-tools">{children}</div>
    <div className="quant-tools">
      <small>{labelDate(dates[0])} – {labelDate(dates.at(-1)!)} UTC</small>
      <SlidingTabs periods label={t('Kỳ phân tích')}>
        {periods.map(n=><button key={n} aria-pressed={dates.length===n+1} onClick={()=>setPeriod(n)}>{n>365?'MAX':n+t('N')}</button>)}
      </SlidingTabs>
    </div>
  </div>
}

export function Metric({label, value, note, color=''}:{label:string;value:string;note:string;color?:string}) {
  return <div className="kpi"><label>{label}</label><strong className={color}>{value}</strong><small>{note}</small></div>
}

export function Trend({dates, series, label, correlation=false}:{
  dates:string[]; series:{name:string;values:(number|null)[];color:string}[]; label:string; correlation?:boolean
}) {
  const format = (v:unknown)=>correlation ? num(typeof v==='number'?v:null,3) : pctPoint(v)
  return <Chart label={label} height={270}
    points={dates.map((d,i)=>d+' · '+series.map(s=>s.name+' '+format(s.values[i])).join(' · '))}
    option={{
      grid:{...grid,top:series.length>1?50:14},
      legend:{show:series.length>1,top:0,icon:'roundRect',itemWidth:17,itemHeight:5},
      tooltip:{trigger:'axis',confine:true,valueFormatter:format},
      xAxis:{type:'category',data:dates,boundaryGap:false,axisLabel:{formatter:shortDate,hideOverlap:true},splitLine:{show:false}},
      yAxis:correlation ? {type:'value',min:-1,max:1,interval:.5} : {type:'value',axisLabel:{formatter:axisPercent}},
      series:series.map(({name,values,color},i)=>({
        name,type:'line',data:values,showSymbol:false,connectNulls:false,
        itemStyle:{color},lineStyle:{width:2,type:i?'dashed':'solid'},
        areaStyle:i || correlation ? undefined : {color,opacity:.14},
      })),
    }}/>
}

export function Momentum({data,symbol,onSymbol}:PageProps) {
  const palette = noirPalette()
  const colors = palette?.series ?? defaultColors
  const [period,setPeriod,periods]=usePriceWindow(data,30)
  const [sector,setSector]=useState('')
  const dates=calendar(data.release,period)
  const pool=data.assets.filter(a=>!sector || a.sector===sector)
  const stats=pool.map(a=>({...a,...analyzeCloses(prices(data.bars,a.symbol,dates))}))
  const ranked=stats.filter(a=>a.complete).sort((a,b)=>b.change!-a.change!)
  const current=ranked.find(a=>a.symbol===symbol)??ranked[0]
  const sectors=[...new Set(data.assets.map(a=>a.sector))].sort()
  const color=(sector:string)=>colors[sectors.indexOf(sector)%colors.length]
  return <>
    <WindowBar periods={periods} dates={dates} setPeriod={setPeriod}>
      <select aria-label={t('Ngành động lượng')} value={sector} onChange={e=>setSector(e.target.value)}>
        <option value="">{t('Tất cả ngành')}</option>
        {sectors.map(name=><option key={name}>{name}</option>)}
      </select>
      <small>{ranked.length}/{pool.length} {t('mã đủ')} {period+1} {t('giá đóng cửa')}</small>
    </WindowBar>
    {!current ? <section className="panel muted">{t('Chưa đủ dữ liệu cho kỳ này. Thử đổi ngành hoặc rút ngắn kỳ.')}</section> :
      <Board id="momentum" className="quant-split">
        <section className="panel">
          <div className="panel-head"><h2><ChartNoAxesCombined size={18}/>{t('Lợi suất và biến động')}</h2>
            <small>{t('Biến động ngày →')}</small></div>
          <div className="quant-legend">
            {sectors.filter(s=>!sector || sector===s).map(s=><span key={s}><i style={{background:color(s)}}/>{s}</span>)}
          </div>
          <Chart height={335} onPick={onSymbol} label={t('Mỗi điểm là một mã. Trục ngang là độ lệch chuẩn ngày, trục dọc là lợi suất cả kỳ.')}
            option={{
              grid:{...grid,top:32,right:32},
              xAxis:{type:'value',min:0,max:({max})=>Math.max(.01,Math.ceil(max*110)/100),axisLabel:{formatter:(v:number)=>num(v*100,1)+'%',hideOverlap:true}},
              yAxis:{type:'value',scale:true,boundaryGap:['5%','5%'],axisLabel:{formatter:axisPercent}},
              tooltip:{trigger:'item',renderMode:'richText',confine:true,formatter:params=>{
                const p=Array.isArray(params)?params[0]:params
                const [x,y]=p.value as number[]
                return p.name+'\n'+t('Lợi suất')+'   '+pct(y)+'\n'+t('Biến động ngày')+'   '+unsigned(x)
              }},
              series:[{type:'scatter',data:[...ranked.filter(a=>a!==current),current].map(a=>{
                const active=a.symbol===current.symbol
                return {name:a.symbol,value:[a.volatility!,a.change!],symbolSize:active?17:11,
                  itemStyle:{color:color(a.sector),opacity:active?1:.76,borderColor:active?'#fff':'transparent',borderWidth:2},
                  label:{show:active,position:'top',formatter:'{b}',color:'#fff',fontWeight:600,
                    backgroundColor:palette?.surface??'#0e1a31',borderRadius:5,padding:[4,6]},
                }
              })}],
            }}/>
          <div className="quant-highlight">
            <Coin symbol={current.symbol}/><b>{current.symbol}</b>
            <span className={tone(current.change)}>{pct(current.change)}</span>
            <span>{t('Biến động ngày')} {unsigned(current.volatility)}</span>
            <a className="text-link" href="#risk" onClick={()=>onSymbol(current.symbol)}>{t('Xem rủi ro')} <ArrowUpRight size={15}/></a>
          </div>
        </section>
        <section className="panel">
          <div className="panel-head"><h2><Layers size={18}/>{t('Xếp hạng động lượng')}</h2><small>{period} {t('ngày')}</small></div>
          <div className="quant-rank-head"><span>{t('Hạng · Mã')}</span><span>{t('Lợi suất')}</span></div>
          <div className="quant-ranking">
            {ranked.map((a,i)=><button key={a.symbol} onClick={()=>onSymbol(a.symbol)} aria-pressed={current.symbol===a.symbol}>
              <small>{i+1}</small><Coin symbol={a.symbol} size={25}/><b>{a.symbol}</b>
              <span className={tone(a.change)}>{pct(a.change)}</span>
            </button>)}
          </div>
        </section>
      </Board>}
    <p className="q-note">{t('Xếp theo lợi suất đóng cửa cả kỳ. Chọn mã trong bảng hoặc trên biểu đồ. Độ biến động dùng độ lệch chuẩn mẫu của lợi suất ngày.')}</p>
    {stats.some(a=>!a.complete)&&<details className="panel"><summary>{t('Mã thiếu dữ liệu')}</summary>
      {stats.filter(a=>!a.complete).map(a=><p key={a.symbol}>{a.symbol} · {a.days}/{period} {t('lợi suất ngày')}</p>)}</details>}
  </>
}

export function Risk({data,symbol,onSymbol}:PageProps) {
  const palette = noirPalette()
  const [period,setPeriod,periods]=usePriceWindow(data,0)
  const [confidence,setConfidence]=useState<95|99>(95)
  const [month,setMonth]=useState('')
  const dates=calendar(data.release,period)
  const stats=analyzeCloses(prices(data.bars,symbol,dates))
  const {months,ranked,sharpe,sortino,tail,valueAtRisk,shortfall}=riskProfile(dates,stats,confidence)
  const selected=months.find(m=>m.month===month)
  const points=selected?.points??months.flatMap(m=>m.points)
  const maxChange=Math.max(.01,...months.map(m=>Math.abs(m.change??0)))
  const daily=stats.volatility
  const positive=ranked.filter(a=>a.r>0).length
  return <>
    <WindowBar periods={periods} dates={dates} setPeriod={n=>{setPeriod(n);setMonth('')}}>
      <Coin symbol={symbol} size={28}/>
      <select aria-label={t('Tài sản rủi ro')} value={symbol} onChange={e=>onSymbol(e.target.value)}>
        {data.assets.map(a=><option key={a.symbol} value={a.symbol}>{a.symbol} / USDT</option>)}
      </select>
      <a className="text-link" href="#asset">{t('Hồ sơ')} {symbol}<ArrowUpRight size={15}/></a>
    </WindowBar>
    <div className="kpis">
      <Metric label={t('Lợi suất cả kỳ')} value={pct(stats.change)} note={t('Giá cuối kỳ')+' '+price(stats.last)+' USDT'} color={tone(stats.change)}/>
      <Metric label={t('Biến động ngày')} value={unsigned(daily)} note={stats.days+'/'+period+' '+t('lợi suất hợp lệ')}/>
      <Metric label={t('Biến động năm hóa')} value={unsigned(daily==null?null:daily*Math.sqrt(365))} note={t('Độ lệch chuẩn ngày × √365')}/>
      <Metric label={t('Sụt giảm lớn nhất')} value={pct(stats.drawdown)} note={t('Từ đỉnh đóng cửa trong kỳ')} color={tone(stats.drawdown)}/>
    </div>
    <Board id="risk" className="quant-split" wideFrom={2}>
      <section className="panel">
        <div className="panel-head"><h2><ArrowDownRight size={18}/>{t('Sụt giảm từ đỉnh ·')} {symbol}</h2>
          <small>{t('Cuối kỳ')} <b className={tone(stats.drawdowns.at(-1))}>{pct(stats.drawdowns.at(-1))}</b></small>
        </div>
        {stats.complete ? <Trend dates={dates} label={t('Sụt giảm từ đỉnh của')+' '+symbol}
          series={[{name:t('Sụt giảm'),values:stats.drawdowns,color:palette?.down??'#ff879c'}]}/> :
          <p className="q-note">{t('Thiếu giá đóng cửa trong kỳ. Không xác định được đỉnh liên tục để tính sụt giảm.')}</p>}
        <p className="q-note">{t('Mốc 0% là ngày giá đóng cửa chạm hoặc vượt đỉnh trước đó trong kỳ.')}</p>
      </section>
      <section className="panel">
        <div className="panel-head"><h2>{t('Nhịp tăng giảm')}</h2><small>{symbol} · UTC</small></div>
        <strong className="q-big">{stats.days?unsigned(positive/stats.days):'—'}</strong>
        <p className="q-note">{positive}/{stats.days} {t('ngày hợp lệ có lợi suất dương')}</p>
        <div className="q-ratio">{[positive,ranked.filter(a=>a.r===0).length,ranked.filter(a=>a.r<0).length].map((n,i)=>
          n>0 && <i key={i} style={{flex:n,background:['var(--up)','var(--muted)','var(--down)'][i]}}/>)}</div>
        <dl>{[t('Ngày tốt nhất'),t('Ngày kém nhất')].map((name,i)=> {
          const point=ranked.at(i===0?-1:0)
          return <div key={name}><dt>{name}<small className="block">{point?labelDate(point.day):'—'}</small></dt>
            <dd className={tone(point?.r)}>{pct(point?.r)}</dd></div>
        })}</dl>
      </section>

    <section className="panel risk-tail">
      <div className="panel-head"><h2>{t('Hiệu suất và rủi ro đuôi trái')}</h2>
        <SlidingTabs label={t('Độ tin cậy')}>{([95,99] as const).map(n=>
          <button key={n} aria-pressed={confidence===n} onClick={()=>setConfidence(n)}>{n}%</button>)}</SlidingTabs>
      </div>
      <div className="risk-measures">
        <Metric label="Sharpe" value={num(sharpe)} note={t('Năm hóa · lãi suất 0%')}/>
        <Metric label="Sortino" value={num(sortino)} note={t('Năm hóa · mục tiêu 0%')}/>
        <Metric label={'VaR · '+confidence+'%'} value={unsigned(valueAtRisk)} note={t('Ngưỡng lỗ một ngày')}/>
        <Metric label="Expected shortfall" value={unsigned(shortfall)} note={t('Lỗ trung bình trong đuôi')}/>
      </div>
      {tail.length?<details>
        <summary>{t('Các ngày trong đuôi')} · {tail.length}/{stats.days}</summary>
        <div className="tail-days">{tail.map(p=><span key={p.day}>{labelDate(p.day)} <b className={tone(p.r)}>{pct(p.r)}</b></span>)}</div>
      </details>:<p className="q-note">{t('Chưa đủ mẫu cho VaR và ES. Số lợi suất tối thiểu')} · {confidence===95?20:100}</p>}
      <p className="q-note">{t('Cần ít nhất 80% lợi suất ngày. VaR và ES dùng mức lỗ lịch sử, số dương là lỗ. ES tính theo phần trọng số ở ngày biên.')}</p>
    </section>

    <section className="panel">
      <div className="panel-head"><h2>{t('Lợi suất theo tháng')}</h2>
        <button className="text-link" aria-pressed={!selected} onClick={()=>setMonth('')}>{t('Cả kỳ')} · {period}{t('N')}</button>
      </div>
      <div className="month-strip">
        {months.map(m=><button key={m.month} aria-pressed={m===selected}
          onClick={()=>setMonth(m===selected?'':m.month)}
          style={{background:'color-mix(in srgb,var('+((m.change??0)<0?'--down':'--up')+') '+(5+Math.abs(m.change??0)/maxChange*26)+'%,transparent)'}}>
          <small>{m.month}{m.partial?' *':''}</small><b className={tone(m.change)}>{pct(m.change)}</b>
        </button>)}
      </div>
      <p className="q-note">{t('Chọn tháng để xem từng ngày. * Tháng chỉ nằm một phần trong kỳ. Dấu — là thiếu giá, không ghép qua khoảng trống.')}</p>
      <div className="quant-highlight">
        <b>{t('Lợi suất từng ngày')} · {selected?.month??symbol}</b>
        <small>{selected?.days??stats.days}/{points.length} {t('ngày · UTC')}</small>
        {selected&&<span>{t('Số ngày tăng')} <b>{points.filter(p=>p.r!=null&&p.r>0).length}</b></span>}
      </div>
      {(selected?.days??stats.days)>0 ? <Chart height={212} label={t('Lợi suất giữa hai giá đóng cửa liên tiếp')}
        points={points.map(p=>p.day+' '+pct(p.r))}
        option={{grid,tooltip:{trigger:'axis',confine:true,valueFormatter:pctPoint},
          xAxis:{type:'category',data:points.map(p=>p.day),axisLabel:{formatter:shortDate,hideOverlap:true}},
          yAxis:{type:'value',axisLabel:{formatter:axisPercent}},
          series:[{type:'bar',name:t('Lợi suất'),barMaxWidth:17,data:points.map(({r:v})=>({
            value:v??'-',itemStyle:{color:v!=null&&v<0 ? palette?.down??'#fa8699' : palette?.up??'#57d6b2'},
          }))}],
        }}/> : <p className="q-note">{t('Chưa có hai ngày liền nhau đủ dữ liệu.')}</p>}
      <p className="q-note">{t('Bỏ các cặp ngày thiếu giá. Biến động năm hóa chỉ mô tả mẫu đã quan sát.')}</p>
    </section>
    </Board>
  </>
}

function initialPicks({symbol,watchlist,data}:PageProps,limit:number) {
  const active=data.assets.map(a=>a.symbol)
  return [...new Set([symbol,...watchlist,...active])].filter(s=>active.includes(s)).slice(0,limit)
}

function AddSymbol({data,list,add}:{data:Snapshot;list:string[];add:(s:string)=>void}) {
  const options=data.assets.filter(a=>!list.includes(a.symbol))
  if (!options.length || list.length>=8) return null
  return <select aria-label={t('Thêm mã')} value="" onChange={e=>add(e.target.value)}>
    <option value="" disabled>{t('+ Thêm mã')}</option>
    {options.map(a=><option key={a.symbol}>{a.symbol}</option>)}
  </select>
}

export function Correlation(props:PageProps) {
  const palette = noirPalette()
  const negative = palette?.down ?? '#ff728b', positive = palette?.up ?? '#578feb'
  const maxTint = palette ? 42 : 66
  const {data}=props
  const [period,setPeriod,periods]=usePriceWindow(data,60)
  const [picks,setPicks]=useState(()=>initialPicks(props,6))
  const [pair,setPair]=useState<string[]>([])
  const list=picks.filter(s=>data.assets.some(a=>a.symbol===s))
  const dates=calendar(data.release,period)
  const series=list.map(s=>analyzeCloses(prices(data.bars,s,dates)).returns)
  const matrix=series.map(a=>series.map(b=>pearson(a,b)))
  const [x,y]=pair.length===2 && pair.every(s=>list.includes(s)) ? pair.map(s=>list.indexOf(s)) : [0,1]
  const rolling=list.length<2?[]:dates.slice(14).map((_,i)=>
    pearson(series[x].slice(i,i+14),series[y].slice(i,i+14)).r)
  return <>
    <WindowBar periods={periods} dates={dates} setPeriod={setPeriod}>
      <AddSymbol data={data} list={list} add={s=>setPicks([...list,s])}/>
      <small>{list.length}{t('/8 mã · Lợi suất ngày')}</small>
    </WindowBar>
    <div className="quant-tools">
      {list.map(s=><button key={s} className="btn" aria-label={t('Bỏ')+' '+s} disabled={list.length<=2}
        onClick={()=>setPicks(list.filter(v=>v!==s))}><Coin symbol={s} size={20}/>{s}{list.length>2 && <X size={14}/>}</button>)}
    </div>
    {list.length<2 ? <section className="panel">{t('Cần ít nhất hai tài sản để so sánh.')}</section> :
      <Board id="correlation" className="quant-split q-corr">
        <section className="panel">
          <div className="panel-head"><h2><Grid3X3 size={18}/>{t('Ma trận Pearson')}</h2>
            <small className="q-scale">−1 <i/> +1</small></div>
          <div className="table-wrap">
            <table className="q-matrix" aria-label={t('Tương quan lợi suất theo cặp')}>
              <thead><tr><th>{t('Mã')}</th>{list.map(s=><th key={s}>{s}</th>)}</tr></thead>
              <tbody>{matrix.map((row,i)=><tr key={list[i]}>
                <th scope="row">{list[i]}</th>
                {row.map(({r,count},j)=><td key={list[j]}>
                  <button disabled={i===j} aria-label={list[i]+' '+t('và')+' '+list[j]+', '+num(r)+', '+count+' '+t('ngày')}
                    aria-pressed={i===x&&j===y || i===y&&j===x} onClick={()=>setPair([list[i],list[j]])}
                    style={{background:i===j?'#a4befe10':'color-mix(in srgb, '+((r??0)<0?negative:positive)+' '+Math.abs(r??0)*maxTint+'%, transparent)'}}>
                    {num(r)}
                  </button>
                </td>)}
              </tr>)}</tbody>
            </table>
          </div>
          <p className="q-note">{t('Chọn một ô để xem cặp mã. Cần ít nhất')} {Math.ceil(period*.8)} {t('ngày lợi suất chung và cả hai chuỗi có biến động.')}</p>
        </section>
        <section className="panel">
          <div className="panel-head"><h2><Coin symbol={list[x]} size={24}/>{list[x]} · <Coin symbol={list[y]} size={24}/>{list[y]}</h2>
            <small>{matrix[x][y].count}/{period} {t('ngày chung')}</small></div>
          <strong className="q-big">{num(matrix[x][y].r,3)}</strong>
          <p className="q-note">{t('Hệ số cả kỳ · Biểu đồ dùng cửa sổ 14 ngày')}</p>
          {rolling.some(v=>v!=null)?<Trend correlation label={t('Hệ số Pearson trượt 14 ngày')} dates={dates.slice(14)}
            series={[{name:'Pearson',values:rolling,color:palette?.up??defaultColors[0]}]}/>:
            <p className="q-note">{t('Không có cửa sổ đủ dữ liệu.')}</p>}
        </section>
      </Board>}
    <p className="q-note">{t('+1 biểu thị hai chuỗi biến động cùng chiều, −1 là ngược chiều. Mỗi cửa sổ dùng các ngày có đủ hai giá liên tiếp cho cả hai mã và yêu cầu độ phủ từ 80%.')}</p>
  </>
}

function equalWeights(symbols:string[]) {
  const base=Math.floor(10000/symbols.length)
  return symbols.map((symbol,i)=>({symbol,weight:String((base+(i<10000% symbols.length?1:0))/100)}))
}

export function Portfolio(props:PageProps) {
  const colors = noirPalette()?.series ?? defaultColors
  const {data}=props
  const [period,setPeriod,periods]=usePriceWindow(data,60)
  const [allocation,setAllocation]=useState(()=>equalWeights(initialPicks(props,4)))
  const [benchmark,setBenchmark]=useState(data.assets.some(a=>a.symbol==='BTC')?'BTC':data.assets[0].symbol)
  const dates=calendar(data.release,period)
  const list=allocation.map(a=>a.symbol)
  const weights=allocation.map(a=>Number(a.weight))
  const total=weights.reduce((sum,v)=>sum+v,0)
  const valid=weights.every(v=>v>0 && v<=100) && Math.abs(total-100)<1e-8
  const histories=list.map(s=>prices(data.bars,s,dates))
  const values=simulate(histories,weights)
  const stats=analyzeCloses(values??[])
  const index=prices(data.bars,benchmark,dates)
  const comparison=analyzeCloses(index)
  const difference=stats.change==null || comparison.change==null ? null : (stats.change-comparison.change)*100
  const missing=list.filter((_,i)=>!histories[i][0])
  return <>
    <WindowBar periods={periods} dates={dates} setPeriod={setPeriod}>
      <label htmlFor="reference" className="muted">{t('Mốc so sánh')}</label>
      <select id="reference" value={benchmark} onChange={e=>setBenchmark(e.target.value)}>
        {data.assets.map(a=><option key={a.symbol}>{a.symbol}</option>)}
      </select>
    </WindowBar>
    <Board id="portfolio" className="quant-split q-portfolio">
      <section className="panel">
        <div className="panel-head"><h2><Scale size={18}/>{t('Phân bổ ban đầu')}</h2>
          <button className="btn" onClick={()=>setAllocation(equalWeights(list))}>{t('Chia đều')}</button>
        </div>
        <div className="q-ratio">{allocation.map(({symbol},i)=>
          <i key={symbol} style={{flex:Math.max(0,weights[i]),background:colors[i]}}/>)}</div>
        {allocation.map(({symbol,weight},i)=>
          <div className="q-allocation" key={symbol}>
            <i style={{background:colors[i]}}/><Coin symbol={symbol} size={23}/><b>{symbol}</b>
            <input type="number" aria-label={t('Tỷ trọng')+' '+symbol} min="0.01" max="100" step="0.01" value={weight}
              onChange={e=>setAllocation(allocation.map((a,j)=>i===j?{symbol,weight:e.target.value}:a))}/>
            <span>%</span>
            <button aria-label={t('Bỏ')+' '+symbol} className="icon-btn" disabled={list.length===1}
              onClick={()=>setAllocation(allocation.filter(a=>a.symbol!==symbol))}><X size={16}/></button>
          </div>)}
        <div className="quant-toolbar q-total">
          <AddSymbol data={data} list={list} add={symbol=>setAllocation([...allocation,{symbol,weight:'0'}])}/>
          <strong className={valid?'up':'down'}>{t('Tổng')} {num(total)}%</strong>
        </div>
        <p className="q-note">{t('Chỉnh tỷ trọng từng mã hoặc bấm Chia đều. Tối đa 8 mã.')}</p>
      </section>
      <section className="panel">
        <div className="panel-head"><h2>{t('Hiệu suất tích lũy')}</h2><small>{t('Giữ nguyên số lượng tài sản')}</small></div>
        {!values?<p role="alert" className="warning">{valid?t('Thiếu giá đầu kỳ của')+' '+missing.join(', ')+'.':t('Mỗi tỷ trọng phải lớn hơn 0 và tổng phải bằng 100%.')}</p>:<>
          <div className="kpis">
            <Metric label={t('Danh mục')} value={pct(stats.change)} color={tone(stats.change)} note={stats.days+'/'+period+' '+t('lợi suất ngày')}/>
            <Metric label={t('Chênh với')+' '+benchmark} value={num(difference)} color={tone(difference)} note={t('Điểm phần trăm')}/>
            <Metric label={t('Sụt giảm lớn nhất')} value={pct(stats.drawdown)} color={tone(stats.drawdown)} note={t('Từ đỉnh trong kỳ')}/>
          </div>
          <Trend label={t('Lợi suất danh mục so với')+' '+benchmark} dates={dates} series={[
            {name:t('Danh mục'),values:values.map(v=>v==null?null:v-1),color:colors[0]},
            {name:benchmark,values:index.map(v=>v && comparison.first?v/comparison.first-1:null),color:colors[3]},
          ]}/>
          {!stats.complete && <p className="warning">{t('Thiếu giá thành phần. Đường danh mục ngắt tại ngày thiếu và không tính sụt giảm lớn nhất.')}</p>}
          {!comparison.complete && <p className="warning">{t('Mốc so sánh thiếu dữ liệu trong kỳ.')}</p>}
        </>}
      </section>
    </Board>
    <p className="q-note">{t('Mô phỏng lịch sử với các mã hiện có. Mua theo giá đóng cửa đầu kỳ, giữ đến cuối kỳ, không tái cân bằng. Chưa tính phí, trượt giá hoặc thay đổi danh mục niêm yết.')}</p>
  </>
}
