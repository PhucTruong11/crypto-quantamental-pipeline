import { Board } from './Board'
import { SectionTabs, SlidingTabs, usePriceWindow } from './SectionTabs'
import { sourceStats } from './Pipeline'
import catalog from './catalog'
import { useQuery } from '@tanstack/react-query'
import { t } from './i18n'
import { useState, type ReactNode } from 'react'
import { Activity, ChartBar, Clock3, Grid2X2, List, Radio, RadioTower, Unplug, Server, Database, RefreshCw, ArrowUpRight, ShieldAlert } from 'lucide-react'
import { Chart, noirPalette } from './Chart'
import { Coin } from './Coin'
import { compact, num, price, tone } from './format'
import { calendar, seriesFor, flowWindow } from './market'
import type { Bar, PageProps, Snapshot } from './types'
import './signals.css'
import './operations.css'

type Hour = NonNullable<Snapshot['flow']>[number]
type Contract = NonNullable<Snapshot['options']>[number]

const HOUR = 3_600_000
const DAY = 24 * HOUR
function flowColors() {
  const palette = noirPalette()
  return palette ? [palette.up, palette.down, palette.text] : ['#56cda6', '#dc8992', '#e5c38a']
}
const grid = { top: 48, left: 8, right: 16, bottom: 8, containLabel: true }
const percent = (value: number | null) => value == null ? '—' : num(value * 100) + '%'
const day = (value?: string | null) => value ? value.slice(0, 10).split('-').reverse().join('/') : '—'
const stamp = (value?: string | null) => value ? day(value) + ' ' + value.slice(11, 16) : '—'
const multiple = (value: number | null) => value == null ? '—' : num(value) + '×'

function Table({ columns, children }: { columns: string[]; children: ReactNode }) {
  return <div className="table-wrap">
    <table>
      <thead><tr>{columns.map(c => <th key={c} scope="col">{c}</th>)}</tr></thead>
      <tbody>{children}</tbody>
    </table>
  </div>
}

function Message({ title, children }: { title: string; children: ReactNode }) {
  return <div className="signal-message" role="status">
    <Unplug size={21} aria-hidden />
    <div><strong>{title}</strong><p>{children}</p></div>
  </div>
}

function total(values: (number | null | undefined)[]) {
  if (!values.length) return null
  let sum = 0
  for (const value of values) {
    if (value == null) return null
    sum += value
  }
  return sum
}

function bought(row?: Hour) {
  return row?.volume != null && row.sell != null ? row.volume - row.sell : null
}

export function flowTotals(rows: (Hour | undefined)[]) {
  const volume = total(rows.map(r => r?.volume))
  const buy = total(rows.map(bought))
  const sell = total(rows.map(r => r?.sell))
  const net = total(rows.map(r => r?.net))
  return { buy, sell, net, share: volume && buy != null ? buy / volume : null }
}

const flowPeriods = [4, 24, 72, 168]
const sessions = [
  ['Asia', 'Châu Á', '00–07h'],
  ['Europe', 'Châu Âu', '08–15h'],
  ['US', 'Mỹ', '16–23h'],
]

export function Orderflow({ data, symbol, onSymbol }: PageProps) {
  const [hours, setHours] = useState(24)
  if (!data.flow?.length) return <section className="panel">
    <Message title={t('Chưa có dữ liệu dòng lệnh')}>{t('Bản dữ liệu này chưa có nến giờ Binance Spot.')}</Message>
  </section>
  const slots = flowWindow(data.flow, symbol, hours)
  const rows = slots.map(slot => slot.row)
  const totals = flowTotals(rows)
  const missing = rows.filter(r => r?.net == null || bought(r) == null).length
  return <div className="signals">
    <div className="signal-controls">
      <div className="signal-inline">
        <Coin symbol={symbol} size={28} />
        <select aria-label={t('Cặp giao dịch')} value={symbol} onChange={e => onSymbol(e.target.value)}>
          {data.assets.map(a => <option key={a.symbol} value={a.symbol}>{a.symbol} / USDT</option>)}
        </select>
        <span className="muted">Binance Spot</span>
      </div>
      <SlidingTabs>
        {flowPeriods.map(n => <button key={n} className={n === hours ? 'active' : ''}
          aria-pressed={n === hours} onClick={() => setHours(n)}>{n === 168 ? t('7 ngày') : n === 24 ? t('1 ngày') : n + ' '+t('giờ')}</button>)}
      </SlidingTabs>
    </div>
    <div className="kpis">
      <div className="kpi"><label>{t('Mua chủ động')}</label><strong className="up">{compact(totals.buy)}</strong><small>USDT</small></div>
      <div className="kpi"><label>{t('Bán chủ động')}</label><strong className="down">{compact(totals.sell)}</strong><small>USDT</small></div>
      <div className="kpi"><label>{t('Dòng tiền ròng')}</label><strong className={tone(totals.net)}>{compact(totals.net)}</strong><small>{t('Mua trừ bán · USDT')}</small></div>
      <div className="kpi"><label>{t('Tỷ trọng mua')}</label><strong>{percent(totals.share)}</strong><small>{t('Theo giá trị giao dịch')}</small></div>
    </div>
    <Board id="flow">
    <section className="panel">
      <div className="panel-head">
        <h2>{t('Giao dịch theo giờ · USDT')}</h2>
        <small className="muted">{stamp(slots[0].time)} – {stamp(slots[hours - 1].time)} UTC</small>
      </div>
      {!!missing && <p className="signal-warning" role="status">{t('Thiếu dữ liệu')} {missing}/{hours} {t('giờ. Chỉ cộng các chỉ số đủ kỳ.')}</p>}
      {rows.some(r => r?.volume != null || r?.net != null) &&
        <Chart label={t('Giá trị mua, bán chủ động và dòng tiền ròng theo giờ của')+' ' + symbol} height={326} option={{
          grid, color: flowColors(),
          tooltip: { trigger: 'axis', confine: true },
          legend: { top: 2, data: [t('Mua'), t('Bán'), t('Ròng')] },
          xAxis: { type: 'category', data: slots.map(s => stamp(s.time)),
            axisLabel: { formatter: (v: string) => hours <= 24 ? v.slice(-5) : v.slice(0, 5) + '\n' + v.slice(-5) } },
          yAxis: { type: 'value', axisLabel: { formatter: (v: number) => compact(v) } },
          series: [
            { name: t('Mua'), type: 'bar', stack: 'volume', data: rows.map(r => bought(r) ?? '-') },
            { name: t('Bán'), type: 'bar', stack: 'volume', data: rows.map(r => r?.sell ?? '-') },
            { name: t('Ròng'), type: 'line', symbolSize: 5, showSymbol: hours <= 24, data: rows.map(r => r?.net ?? '-') },
          ],
        }} />}
    </section>
    <section className="panel">
      <div className="panel-head"><h2>{t('Phân bổ theo phiên')}</h2><small className="muted">{t('Chỉ tính giờ có nến · USDT')}</small></div>
      <Table columns={[t('Phiên UTC'), t('Số giờ'), t('Mua'), t('Bán'), t('Tỷ trọng mua'), t('Ròng')]}>
        {sessions.map(([key, name, time], index) => {
          const expected = slots.filter(s=>Math.floor(new Date(s.time).getUTCHours()/8)===index).length
          if (!expected) return null
          const group = rows.filter(r => r?.session_name === key)
          const { buy, sell, share, net } = flowTotals(group)
          return <tr key={key}>
            <td>{t(name)} <span className="muted">{time}</span></td><td>{group.length} / {expected}</td>
            <td>{compact(buy)}</td><td>{compact(sell)}</td>
            <td><span className="signal-inline">
              {share != null && <progress className="signal-share" aria-hidden value={share} max={1} />}{percent(share)}
            </span></td>
            <td className={tone(net)}>{compact(net)}</td>
          </tr>
        })}
      </Table>
      <details>
        <summary>{t('Chi tiết từng giờ')}</summary>
        <Table columns={[t('Mở nến UTC'), t('Mua'), t('Bán'), t('Ròng'), t('Số giao dịch'), 'Z-score 24h']}>
          {[...slots].reverse().map(({ time, row }) => <tr key={time}>
            <td>{stamp(time)}</td><td>{num(bought(row))}</td><td>{num(row?.sell ?? null)}</td>
            <td className={tone(row?.net ?? null)}>{num(row?.net ?? null)}</td>
            <td>{num(row?.trades ?? null, 0)}</td><td>{num(row?.z ?? null)}</td>
          </tr>)}
        </Table>
      </details>
    </section>
    </Board>
  </div>
}

export function optionTerm(rows: Contract[]) {
  const pairs = new Map<number, { strike: number; call?: Contract; put?: Contract }>()
  for (const contract of rows) {
    const { strike, side } = contract
    if (!pairs.has(strike)) pairs.set(strike, { strike })
    pairs.get(strike)![side === 'C' ? 'call' : 'put'] = contract
  }
  const legs = [...pairs.values()].sort((a, b) => a.strike - b.strike)
  const ref = rows.find(r => r.underlying != null && r.underlying > 0)?.underlying
  const closest = ref == null ? null : legs.reduce((a, b) =>
    Math.abs(a.strike - ref) <= Math.abs(b.strike - ref) ? a : b)
  const iv = total([closest?.call?.iv, closest?.put?.iv])
  const call = total(rows.filter(r => r.side === 'C').map(r => r.oi))
  const put = total(rows.filter(r => r.side === 'P').map(r => r.oi))
  // USD payout at the lowest strike. Crossing a strike changes its slope by both OIs.
  let pain: number | null = null
  if (call != null && put != null && call + put > 0 && legs.every(l => l.call && l.put)) {
    let slope = -put
    for (const leg of legs) {
      slope += leg.call!.oi! + leg.put!.oi!
      if (slope >= 0) { pain = leg.strike; break }
    }
  }
  return {
    legs, call, put, pain, ref, atm: closest?.strike, iv: iv == null ? null : iv / 2,
    ratio: call && put != null ? put / call : null,
  }
}

export function Options({ data, symbol }: PageProps) {
  const [section, setSection] = useState(0)
  const [currency, setCurrency] = useState(symbol === 'ETH' ? 'ETH' : 'BTC')
  const [expiry, setExpiry] = useState('')
  const chain = data.options?.filter(r => r.currency === currency) ?? []
  const dates = [...new Set(chain.map(r => r.expiry))].sort()
  const selected = dates.includes(expiry) ? expiry : dates[0]
  const captured = chain.length ? new Date(Math.max(...chain.map(r => Date.parse(r.as_of)))).toISOString() : null

  return <div className="signals">
    <SectionTabs label="Quyền chọn" selected={section} onSelect={setSection} items={[
      ['Tất cả', Grid2X2], ['Vị thế mở', ChartBar], ['Biến động hàm ý', Activity], ['Chuỗi quyền chọn', List],
    ]} />
    <div className="signal-controls">
      <SlidingTabs>
        {['BTC', 'ETH'].map(c => <button key={c} className={currency === c ? 'active' : ''}
          aria-pressed={currency === c} onClick={() => setCurrency(c)}>
          <span className="signal-inline"><Coin symbol={c} size={20} />{c}</span>
        </button>)}
      </SlidingTabs>
      {selected && <label className="signal-inline">{t('Đáo hạn')}
        <select value={selected} onChange={e => setExpiry(e.target.value)}>
          {dates.map(d => <option key={d} value={d}>{day(d)}</option>)}
        </select>
      </label>}
    </div>
    {selected ? <>
      <div className="signal-inline signal-info">
        <Clock3 size={16} aria-hidden /> Deribit · {stamp(captured)} UTC
        <span className="signal-warning">{t('OI trễ 8 giờ')}</span>
      </div>
      {!data.preview && captured && Date.now() - Date.parse(captured) > 2 * HOUR &&
        <p role="status" className="signal-warning">{t('Bản chụp Deribit đã cũ hơn 2 giờ. Kiểm tra thời điểm trước khi sử dụng.')}</p>}
      <OptionChain rows={chain.filter(row => row.expiry === selected)} currency={currency} section={section} />
    </> : <section className="panel">
      <Message title={t('Chưa có quyền chọn')+' ' + currency}>
        {data.preview ? t('Bản xem thử này chưa có dữ liệu Deribit cho tài sản đã chọn.') : t('Chưa có chuỗi quyền chọn cho tài sản này trong Serving.')}
      </Message>
    </section>}
  </div>
}

function OptionChain({ rows, currency, section }: { rows: Contract[]; currency: string; section: number }) {
  const { legs, call, put, pain, ref, ratio, iv, atm } = optionTerm(rows)
  const strike = (v: number) => num(v, Number.isInteger(v) ? 0 : 2)
  const legend = { top: 2, data: ['Call', 'Put'] }
  const color = flowColors().slice(0, 2)
  const panels = [
    <section className="panel" key="oi">
      <div className="panel-head"><h2>{t('Vị thế mở ·')} {currency}</h2></div>
      {rows.some(r => r.oi != null) ? <Chart height={300} label={t('Vị thế mở theo giá thực hiện')} option={{
        grid, legend, color, tooltip: { trigger: 'axis', confine: true },
        xAxis: { type: 'category', data: legs.map(r => strike(r.strike)) },
        yAxis: { type: 'value', axisLabel: { formatter: (v: number) => compact(v) } },
        series: [
          { name: 'Call', type: 'bar', data: legs.map(r => r.call?.oi ?? '-') },
          { name: 'Put', type: 'bar', data: legs.map(r => r.put?.oi ?? '-') },
        ],
      }} /> : <p className="muted">{t('Thiếu vị thế mở cho kỳ hạn này.')}</p>}
      <small className="muted">{t('Giá thực hiện (USD)')}</small>
    </section>,
    <section className="panel" key="iv">
      <div className="panel-head"><h2>{t('Biến động hàm ý · IV (%)')}</h2></div>
      {rows.some(r => r.iv != null) ? <Chart height={300} label={t('Biến động hàm ý theo giá thực hiện')} option={{
        grid, legend, color, tooltip: { trigger: 'axis', confine: true },
        xAxis: { type: 'value', scale: true, splitNumber: 4, axisLabel: { hideOverlap: true } },
        yAxis: { type: 'value', scale: true, axisLabel: { formatter: '{value}%' } },
        series: [
          { name: 'Call', type: 'line', symbolSize: 5, data: legs.map(r => [r.strike, r.call?.iv ?? '-']) },
          { name: 'Put', type: 'line', symbolSize: 5, lineStyle: { type: 'dashed' },
            data: legs.map(r => [r.strike, r.put?.iv ?? '-']) },
        ],
      }} /> : <p className="muted">{t('Thiếu biến động hàm ý cho kỳ hạn này.')}</p>}
      <small className="muted">{t('Giá thực hiện (USD)')}</small>
    </section>,
    <section className="panel" key="chain">
      <div className="panel-head"><h2>{t('Chuỗi quyền chọn ·')} {day(rows[0].expiry)}</h2>
        <small className="muted">{t('Giá cơ sở')} {price(ref)} USD</small>
      </div>
      <Table columns={[t('Giá thực hiện (USD)'), 'OI Call', 'OI Put', 'IV Call (%)', 'IV Put (%)']}>
        {legs.map(r => <tr key={r.strike} className={r.strike === atm ? 'signal-atm' : ''}>
          <td>{strike(r.strike)} {r.strike === atm && <b>ATM</b>}</td>
          <td>{num(r.call?.oi)}</td><td>{num(r.put?.oi)}</td>
          <td>{num(r.call?.iv)}</td><td>{num(r.put?.iv)}</td>
        </tr>)}
      </Table>
      <p className="signal-info">{t('IV tại ATM lấy trung bình IV Call và Put ở giá thực hiện gần giá cơ sở nhất.')}</p>
    </section>,
  ]
  return <>
    <div className="kpis">
      <div className="kpi"><label>OI Call · {currency}</label><strong className="up">{num(call)}</strong><small>{t('Quyền mua')}</small></div>
      <div className="kpi"><label>OI Put · {currency}</label><strong className="down">{num(put)}</strong><small>{t('Quyền bán')}</small></div>
      <div className="kpi"><label>Put / Call</label><strong>{multiple(ratio)}</strong><small>{t('Theo vị thế mở cùng kỳ hạn')}</small></div>
      <div className="kpi"><label>{t('IV tại ATM')}</label><strong>{iv == null ? '—' : num(iv) + '%'}</strong>
        <small>{t('Giá thực hiện')} {atm == null ? '—' : strike(atm)} USD</small>
      </div>
    </div>
    <p className="signal-info">Max Pain · <strong>{pain == null ? '—' : strike(pain)+' USD'}</strong> · {t('Giá thực hiện có tổng giá trị nội tại thấp nhất theo OI của kỳ hạn này. Nếu bằng nhau, lấy giá thấp hơn.')}</p>
    {section ? panels[section - 1] : <Board id="options" className="grid-2" wideFrom={2}>{panels}</Board>}
  </>
}

function AssetName({ symbol }: { symbol: string }) {
  return <span className="signal-inline"><Coin symbol={symbol} size={22} />{symbol}</span>
}

function buyShare(row?: Hour) {
  if (!row || row.is_missing || row.volume == null || row.volume <= 0 || row.sell == null ||
      row.sell < 0 || row.sell > row.volume) return null
  return (row.volume - row.sell) / row.volume
}

export function radarLeaders(baseline: Snapshot['baseline'], flow: Hour[]) {
  const latest = flow.reduce((last, row) => Math.max(last, Date.parse(row.bar_ts)), -Infinity)
  const current = new Map(flow.filter(row => Date.parse(row.bar_ts) === latest).map(row => [row.symbol, row]))
  return baseline.flatMap(row => {
    const share = buyShare(current.get(row.symbol))
    if (share == null || row.buy == null || row.status !== 'READY' || Date.parse(row.last_hour) !== latest) return []
    return [{symbol: row.symbol, delta: (share - row.buy) * 100}]
  }).sort((a,b) => Math.abs(b.delta) - Math.abs(a.delta))
}

const pointsLabel = (v:number) => (v > 0 ? '+' : '') + num(v) + ' ' + t('điểm %')

type RadarProps = Pick<PageProps,'symbol'|'onSymbol'> & {data:Pick<Snapshot,'baseline'|'flow'>}

function RadarCharts({data:{baseline,flow=[]},symbol,onSymbol}: RadarProps) {
  const [hours,setHours] = useState(24)
  const [net,setNet] = useState(false)
  const slots = flowWindow(flow,symbol,hours)
  const latest = slots.at(-1)!
  const ref = baseline.find(r=>r.symbol===symbol && r.status==='READY' && Date.parse(r.last_hour)===Date.parse(latest.time))?.buy
  const leaders = radarLeaders(baseline,flow)
  const [up,down,text] = flowColors()
  const values = slots.map(({row})=>{
    if(net) return row?.net ?? null
    const share=buyShare(row)
    return share==null ? null : share*100
  })
  const format = (value:number|null) => value==null ? '—' : net ? compact(value)+' USDT' : num(value)+'%'
  const label = t(net?'Dòng tiền ròng':'Tỷ trọng mua')
  const current = values.at(-1) ?? null
  return <Board id="radar" className="quant-split">
    <section className="panel radar-trend">
      <div className="panel-head">
        <div className="signal-inline">
          <Coin symbol={symbol} size={26}/>
          <select aria-label={t('Cặp giao dịch')} value={symbol} onChange={e=>onSymbol(e.target.value)}>
            {baseline.map(r=><option key={r.symbol} value={r.symbol}>{r.symbol} / USDT</option>)}
          </select>
        </div>
        <SlidingTabs>{flowPeriods.map(n=><button key={n} className={hours===n?'active':''}
          aria-pressed={hours===n} onClick={()=>setHours(n)}>{n===168?t('7 ngày'):n===24?'1D':n+'H'}</button>)}</SlidingTabs>
      </div>
      <div className="signal-controls">
        <div className="radar-value">
          <strong>{format(current)}</strong>
          {!net && ref!=null && current!=null && <span className={tone(current-ref*100)}>{pointsLabel(current-ref*100)}</span>}
        </div>
        <SlidingTabs>{[false,true].map(mode=><button key={String(mode)} className={net===mode?'active':''}
          aria-pressed={net===mode} onClick={()=>setNet(mode)}>{t(mode?'Dòng tiền ròng':'Tỷ trọng mua')}</button>)}</SlidingTabs>
      </div>
      <div className="signal-controls signal-info"><small>{stamp(latest.time)} UTC</small>
        {!net && <small className="radar-key">{t('Trung bình 7 ngày')} · {percent(ref??null)}</small>}
      </div>
      {values.some(v=>v!=null) ? <Chart height={254} label={symbol+' · '+label+' · 1H'}
        points={slots.map((s,i)=>stamp(s.time)+' UTC · '+format(values[i]))}
        option={{
          grid:{...grid,top:22},tooltip:{trigger:'axis',confine:true,valueFormatter:v=>typeof v==='number'?format(v):'—'},
          xAxis:{type:'category',data:slots.map(s=>stamp(s.time)),boundaryGap:net,
            axisLabel:{hideOverlap:true,formatter:(v:string)=>hours<=24?v.slice(-5):v.slice(0,5)+'\n'+v.slice(-5)}},
          yAxis:{type:'value',scale:!net,splitNumber:4,axisLabel:{formatter:(v:number)=>net?compact(v):v+'%'}},
          series:net?[{type:'bar',name:label,data:values.map(v=>v==null?'-':{value:v,itemStyle:{color:v>=0?up:down}})}]:
            [{type:'line',name:label,color:up,showSymbol:hours<=24,symbolSize:5,data:values,
              areaStyle:{color:{type:'linear',x:0,y:0,x2:0,y2:1,colorStops:[{offset:0,color:up},{offset:1,color:'transparent'}]},opacity:.22}},
             ...(ref==null?[]:[{type:'line' as const,name:t('Trung bình 7 ngày'),color:text,showSymbol:false,
               lineStyle:{type:'dashed' as const,width:1},data:slots.map(()=>ref*100)}])],
        }}/> : <p className="signal-info">{t('Chưa có dữ liệu dòng lệnh')}</p>}
    </section>
    <section className="panel radar-ranking">
      <div className="panel-head"><h2><Radio size={18}/>{t('Lệch khỏi mức nền')}</h2><small className="muted">1H / 7D</small></div>
      <p className="signal-info">{t('Tỷ trọng mua giờ cuối trừ trung bình 7 ngày. Chọn mã để xem biểu đồ.')}</p>
      {leaders.slice(0,6).map(({symbol:code,delta})=><button key={code} aria-pressed={code===symbol} onClick={()=>onSymbol(code)}>
        <AssetName symbol={code}/>
        <span className="radar-scale" aria-hidden><i className={tone(delta)} style={{
          width:Math.abs(delta)/(Math.abs(leaders[0].delta)||1)*50+'%', [delta<0?'right':'left']:'50%'
        }}/></span>
        <span className={tone(delta)}>{pointsLabel(delta)}</span>
      </button>)}
      {!leaders.length && <p className="muted">{t('Chưa đủ dữ liệu cùng giờ để so sánh.')}</p>}
    </section>
  </Board>
}

export function Radar({ data: { baseline, flow }, symbol, onSymbol }: RadarProps) {
  const ready = baseline.filter(r => r.status === 'READY').length
  return <div className="signals">
    {!!flow?.length && !!baseline.length &&
      <RadarCharts data={{baseline,flow}} symbol={symbol} onSymbol={onSymbol}/>}
    <section className="panel">
      <div className="panel-head">
        <h2>{t('Đường cơ sở 7 ngày')} · 1H</h2>
        <span className="signal-inline signal-info"><Radio size={16} aria-hidden />{ready} / {baseline.length} {t('mã sẵn sàng')}</span>
      </div>
      <p className="signal-info">{t('Mỗi mã cần ít nhất 120 nến trong 168 giờ. Tỷ trọng mua là trung bình các tỷ lệ theo giờ.')}</p>
      {baseline.length ? <Table columns={[t('Mã'), t('Nến giờ cuối UTC'), t('Số giờ có nến'), t('Tỷ trọng mua'), t('Trạng thái')]}>
        {baseline.map(r => <tr key={r.symbol}>
          <td>{flow?.length ? <button className="text-link" aria-pressed={symbol===r.symbol}
            onClick={()=>{onSymbol(r.symbol);document.querySelector('.radar-trend')?.scrollIntoView({block:'center'})}}>
            <AssetName symbol={r.symbol}/></button> : <AssetName symbol={r.symbol}/>}</td><td>{stamp(r.last_hour)}</td>
          <td><span className="signal-inline">
            <progress aria-hidden max={168} value={r.bars} />{r.bars} / 168
          </span></td>
          <td>{percent(r.buy)}</td>
          <td className={r.status === 'READY' ? 'up' : 'signal-warning'}>
            {r.status === 'READY' ? t('Sẵn sàng') : r.status === 'WARMUP' ? t('Đang tích lũy') : r.status}
          </td>
        </tr>)}
      </Table> : <p className="signal-info">{t('Chưa có dữ liệu đường cơ sở.')}</p>}
    </section>
  </div>
}

export function dailyCheck(rows: (Bar | null)[]) {
  const result = { missing: 0, invalid: 0, unpaired: 0, spreads: 0 }
  for (const bar of rows) {
    if (!bar) {
      result.missing++
      continue
    }
    const { open, high, low, close, volume, okx } = bar
    if (![open, high, low, close].every(v => Number.isFinite(v) && v > 0)
      || low > Math.min(open, close) || high < Math.max(open, close)
      || volume == null || !Number.isFinite(volume) || volume < 0) result.invalid++
    if (!(close > 0)) continue
    if (okx == null || okx <= 0) result.unpaired++
    else if (Math.abs(okx - close) / close > 0.01 + Number.EPSILON) result.spreads++
  }
  return result
}

function Coverage({ data, lastHour }: { data: Snapshot; lastHour: number | null }) {
  const [period, setPeriod, periods] = usePriceWindow(data,30,[7,30,90],true)
  const [issue, setIssue] = useState('')
  const [symbol, setSymbol] = useState('')
  const days = calendar(data.release, period - 1)
  const hours = new Map<string, number>()
  for (const row of data.flow ?? []) {
    if (lastHour != null && !row.is_missing && Date.parse(row.bar_ts) > lastHour - 168 * HOUR)
      hours.set(row.symbol, (hours.get(row.symbol) ?? 0) + 1)
  }
  const checks = data.assets.map(asset => {
    const { symbol } = asset
    const counts = dailyCheck(seriesFor(data.bars, symbol, days))
    const gaps = lastHour == null ? null : 168 - (hours.get(symbol) ?? 0)
    const flags = []
    if (counts.missing) flags.push('Thiếu nến ngày')
    if (counts.invalid) flags.push('OHLCV lỗi')
    if (counts.spreads) flags.push('Lệch trên 1%')
    if (counts.unpaired) flags.push('Thiếu OKX')
    if (gaps) flags.push('Thiếu nến giờ')
    if (asset.freshness === 'STALE') flags.push('DeFi cũ')
    return { asset, gaps, flags, ...counts }
  })
  const visible = checks.filter(r => (!issue || r.flags.includes(issue)) && (!symbol || r.asset.symbol === symbol))
    .sort((a, b) => b.spreads - a.spreads || b.invalid - a.invalid || b.missing - a.missing || b.unpaired - a.unpaired)
  const count = (n: number | null) => <span className={n ? 'signal-warning' : ''}>{num(n, 0)}</span>
  return <section className="panel">
    <div className="panel-head"><h2>{t('Độ phủ theo mã')}</h2>
      <SlidingTabs periods>{periods.map(n => <button key={n} className={n === period ? 'active' : ''}
        aria-pressed={n === period} onClick={() => { setPeriod(n); setIssue('') }}>{n>365?'MAX':n+' '+t('ngày')}</button>)}</SlidingTabs>
    </div>
    <div className="signal-controls">
      <div className="signal-inline">
        <select aria-label={t('Lọc vấn đề')} value={issue} onChange={e => setIssue(e.target.value)}>
          <option value="">{t('Mọi vấn đề')}</option>
          {[...new Set(checks.flatMap(c => c.flags))].map(f => <option key={f} value={f}>{t(f)}</option>)}
        </select>
        <select aria-label={t('Lọc mã')} value={symbol} onChange={e => setSymbol(e.target.value)}>
          <option value="">{t('Tất cả mã')}</option>
          {data.assets.map(a => <option key={a.symbol}>{a.symbol}</option>)}
        </select>
      </div>
      <small className="muted" role="status">{visible.length} / {checks.length} {t('mã ·')} {day(days[0])} – {day(data.release)}</small>
    </div>
    <p className="signal-info">{t('Số ngày thiếu tính cả thời gian trước niêm yết. Cột thiếu giờ luôn xét 168 giờ gần nhất.')}</p>
    {visible.length ? <Table columns={[t('Mã'), t('Thiếu ngày'), t('OHLCV lỗi'), t('Thiếu OKX'), t('Lệch > 1%'), t('Thiếu giờ / 168'), t('Ngày DeFi chấm điểm')]}>
      {visible.map(({ asset, missing, invalid, unpaired, spreads, gaps }) => <tr key={asset.symbol}>
        <td><AssetName symbol={asset.symbol} /></td><td>{count(missing)}</td><td>{count(invalid)}</td>
        <td>{count(unpaired)}</td><td>{count(spreads)}</td><td>{count(gaps)}</td>
        <td>{asset.freshness === 'NOT_APPLICABLE' ? t('Không áp dụng') : day(asset.snapshot)}
          {asset.freshness === 'STALE' && <span className="signal-warning"> {t('· Cũ')}</span>}
        </td>
      </tr>)}
    </Table> : <p className="signal-info">{t('Không có mã phù hợp với bộ lọc.')}</p>}
  </section>
}

function lag(n: number, unit: string) {
  return n === 0 ? <span className="up">{t('Đủ mốc')}</span> :
    <span className="signal-warning">{n < 0 ? t('Kiểm tra mốc UTC') : t('Chậm')+' ' + n + ' ' + unit}</span>
}

function HistoryCoverage({ data }: { data: Snapshot }) {
  if (!data.hourly_days?.length && !data.defi_history?.length) return null
  const days = calendar(data.release, 89)
  const symbols = new Set(data.assets.map(a => a.symbol))
  const inWindow = (r: { symbol: string; day: string }) =>
    symbols.has(r.symbol) && r.day >= days[0] && r.day <= data.release
  const hourly = data.hourly_days?.filter(inWindow)
  const history = data.defi_history?.filter(inWindow)
  const mapped = new Set<string>()
  const tracked = new Set<string>()
  let observed = 0, full = 0
  for (const row of history ?? []) {
    tracked.add(row.symbol)
    if ([row.tvl_status, row.fees_status, row.revenue_status].every(s => s === 'unmapped')) continue
    mapped.add(row.symbol)
    const values = [row.tvl, row.fees, row.revenue]
    if (values.some(Number.isFinite)) observed++
    if (values.every(Number.isFinite)) full++
  }
  const expected = days.length * symbols.size
  const expectedDeFi = days.length * mapped.size
  const metric = (label: string, value: number, target: number) => <div>
    <span>{label}</span>
    <strong>{target ? <>{num(value, 0)} <small>/ {num(target, 0)}</small></> : '—'}</strong>
    {target > 0 && <progress aria-label={label} value={value} max={target} />}
  </div>
  return <section className="panel">
    <div className="panel-head">
      <h2 className="signal-inline"><ChartBar size={19} aria-hidden />{t('Độ phủ lịch sử')} · {t('90 ngày')}</h2>
      <small className="muted">{day(days[0])} – {day(data.release)} UTC</small>
    </div>
    <div className="history-coverage">
      {hourly && metric(t('Nến giờ Binance'), hourly.reduce((n, h) => n + h.hours, 0), expected * 24)}
      {hourly && metric(t('Cặp mã–ngày đủ 24 giờ'), hourly.filter(h => h.hours === 24).length, expected)}
      {history && metric(t('Cặp mã–ngày có dữ liệu DeFi'), observed, expectedDeFi)}
      {history && metric(t('Đủ TVL, phí và doanh thu'), full, expectedDeFi)}
    </div>
    <div className="signal-controls history-caption">
      {history && <span>{mapped.size} {t('mã đã ánh xạ')} · {tracked.size - mapped.size} {t('mã chưa ánh xạ')}. {t('Lịch sử DeFi hồi cứu được tính riêng với các bản chụp thực tế.')}</span>}
      <a className="text-link" href="#drivers">{t('Xem phân tích Quant')} <ArrowUpRight size={15} aria-hidden /></a>
    </div>
  </section>
}

export function Health({ data }: PageProps) {
  const { quality: [q], exceptions, snapshot_days: snapshots } = data
  const now = Date.now()
  const today = Math.floor(now / DAY)
  const latest = snapshots[0]?.day
  const first = snapshots.at(-1)?.day
  const gaps = first ? (Date.parse(latest) - Date.parse(first)) / DAY + 1 - snapshots.length : null
  // The coverage window includes placeholder hours. Freshness requires an observed candle.
  const windowEnd = data.flow?.length ? Math.max(...data.flow.map(r => Date.parse(r.bar_ts))) : null
  const observed = data.flow?.filter(r=>!r.is_missing)
  const lastHour = observed?.length ? Math.max(...observed.map(r => Date.parse(r.bar_ts))) : null
  const defiLag = today - Date.parse(latest) / DAY

  return <div className="signals">
    <div className="kpis">
      <div className="kpi"><label>{t('Nến ngày Binance')}</label><strong>{num(q.candles, 0)}</strong><small>{day(q.first_day)} – {day(q.last_day)}</small></div>
      <div className="kpi"><label>{t('Đã đối chiếu OKX')}</label><strong>{num(q.compared, 0)}</strong><small>{t('Cặp giá cùng ngày UTC')}</small></div>
      <div className="kpi"><label>{t('Chênh lệch trên 1%')}</label><strong className={q.anomalies ? 'signal-warning' : ''}>{num(q.anomalies, 0)}</strong><small>{t('Toàn bộ lịch sử đối chiếu')}</small></div>
      <div className="kpi"><label>{t('Ngày thiếu bản chụp DeFi')}</label><strong>{num(gaps, 0)}</strong><small>{first ? day(first) + ' – ' + day(latest) : t('Chưa có dữ liệu')}</small></div>
    </div>
    <HistoryCoverage data={data} />
    <Board id="health">
    <section className="panel">
      <div className="panel-head">
        <h2 className="signal-inline"><Activity size={19} aria-hidden />{t('Độ mới dữ liệu')}</h2>
        <small className="muted">{t('Kiểm tra lúc')} {stamp(new Date(now).toISOString())} UTC</small>
      </div>
      <Table columns={[t('Nguồn'), t('Mốc mới nhất UTC'), t('So với kỳ đã đóng')]}>
        <tr><td>{t('Binance · ngày')}</td><td>{day(q.last_day)}</td><td>{lag(today - Date.parse(q.last_day) / DAY - 1, t('ngày'))}</td></tr>
        <tr><td>{t('Dòng lệnh · giờ mở nến')}</td><td>{lastHour == null ? '—' : stamp(new Date(lastHour).toISOString())}</td>
          <td>{lastHour == null ? t('Chưa có dữ liệu') : lag(Math.floor(now / HOUR) - lastHour / HOUR - 1, t('giờ'))}</td></tr>
        <tr><td>{t('DeFi · ngày ghi nhận')}</td><td>{day(latest)}</td>
          <td>{latest ? lag(defiLag === 0 ? 0 : defiLag - 1, t('ngày')) : t('Chưa có dữ liệu')}</td></tr>
      </Table>
      <p className="signal-info">{t('Mốc chung có thể đủ dù một số mã thiếu nến. DeFi cần dữ liệu ít nhất đến hôm qua.')}</p>
    </section>
    <Coverage data={data} lastHour={windowEnd} />
    <section className="panel">
      <div className="panel-head"><h2>{t('Chênh giá Binance và OKX trên 1%')}</h2><small className="muted">{t('Tối đa 100 trường hợp gần nhất')}</small></div>
      {exceptions.length ? <Table columns={[t('Mã'), t('Ngày UTC'), 'Binance (USDT)', 'OKX (USDT)', t('Lệch tuyệt đối')]}>
        {exceptions.map(r => <tr key={r.symbol + r.day}>
          <td><AssetName symbol={r.symbol} /></td><td>{day(r.day)}</td>
          <td>{price(r.close)}</td><td>{price(r.okx_close)}</td><td className="signal-warning">{percent(r.spread)}</td>
        </tr>)}
      </Table> : <p className="signal-info">{q.compared ? t('Chưa ghi nhận chênh lệch trên 1%.') : t('Chưa có cặp giá để đối chiếu.')}</p>}
    </section>
    </Board>
  </div>
}

async function checkApi({signal}:{signal:AbortSignal}) {
  const start=performance.now()
  const response=await fetch('/api/health',{signal:AbortSignal.any([signal,AbortSignal.timeout(8000)]),cache:'no-store'})
  if(!response.ok || (await response.json()).status!=='ok') throw new Error('health')
  return Math.round(performance.now()-start)
}

const feedRules:Record<string,{file:string;note:string}>={
  binance_ohlcv_1d:{file:'bars',note:'Ngày mở nến theo mã. Bao gồm giá đóng cửa trước kỳ để tính lợi suất.'},
  okx_ohlcv_1d:{file:'bars',note:'Đối chiếu giá cùng mã và ngày UTC. Chỉ đếm các hàng có giá OKX.'},
  binance_ohlcv_1h:{file:'flow',note:'Giờ mở nến. Các giờ thiếu nến được loại khỏi số đếm.'},
  defillama_daily:{file:'defi',note:'Ngày ghi nhận theo mã. Một dòng có thể thiếu TVL, phí hoặc doanh thu.'},
}

function feedWindow(times:(string|null)[] = []) {
  const observed=times.map(time=>Date.parse(time??'')).filter(Number.isFinite)
  return observed.length ? {
    first:new Date(Math.min(...observed)).toISOString(),latest:new Date(Math.max(...observed)).toISOString(),
  } : {first:'',latest:''}
}

// Frozen Docker replay measurements, not telemetry from the current environment.
function ReplayCost(){
  const [daily,setDaily]=useState(false)
  const measurements = daily ? [[4.556,5.447],[260.7,267.5],[2.554,2.984]] :
    [[2.748,3.061],[157.5,164.6],[1.515,1.738]]
  return <section className="panel replay-cost">
    <div className="panel-head">
      <h2><Activity size={18}/>P5 · {t('Chi phí phát lại Raw')}</h2>
      <SlidingTabs label={t('So sánh theo kỳ')}>
        {[false,true].map(mode=><button key={String(mode)} className={mode===daily?'active':''}
          aria-pressed={mode===daily} onClick={()=>setDaily(mode)}>{mode?'Daily':'Hourly'}</button>)}
      </SlidingTabs>
    </div>
    <p className="signal-info">{t('Thử nghiệm Docker ngày 28/12/2026 · 50 mã · Trung vị 3 lần chạy. Không phải số liệu trực tiếp.')}</p>
    <div className="cost-plots">
      {measurements.map(([before,after],i)=><div key={i}>
        <b>{t(['Thời gian chạy','RAM đỉnh worker','CPU worker và broker'][i])} · {['s','MiB','CPU-s'][i]}</b>
        {[before,after].map((v,j)=><div key={j}>
          <span>{j?'P5':'Batch'}</span><i><i style={{width:(v/Math.max(before,after))*100+'%'}}/></i>
          <strong>{num(v,i===1?1:3)}</strong>
        </div>)}
      </div>)}
    </div>
    <div className="ops-checks">
      <small>Redpanda · {daily?'173.2':'173.4'} MiB {t('sau lượt chạy, tính riêng với RAM worker.')}</small>
      <small>{t('Chỉ đo Raw → Bronze. CPU broker là ước tính. Không gồm gọi API, dbt và publish.')}</small>
    </div>
  </section>
}

export function Operations({data,readAt}:{data:Snapshot; readAt:number}) {
  const probe=useQuery({queryKey:['web-health'],queryFn:checkApi,retry:false})
  const [dataset,select]=useState('')
  const [selected,inspect]=useState(0)
  const {ops,options,baseline}=data
  const datasets=[...new Set(ops?.map(row=>row.dataset))]
  const filter=datasets.includes(dataset)?dataset:''
  const visible=ops?.filter(row=>!filter||row.dataset===filter)
  const feeds=[
    ...sourceStats(data).map(s=>({...s,...feedRules[s.dataset]})),
    {name:'Deribit',icon:Activity,count:options?.length,href:'#options',gold:'option_chain',file:'options',
      note:'Thời điểm chụp. Mỗi dòng ứng với một mã, kỳ hạn, giá thực hiện và phía Call hoặc Put.',
      ...feedWindow(options?.map(r=>r.as_of))},
    {name:'Radar · 1H',icon:RadioTower,count:baseline.length,href:'#radar',gold:'asset_baseline_7d',file:'baseline',
      note:'Tính mức tham chiếu bảy ngày cho Radar từ những giờ có nến.',...feedWindow(baseline.map(r=>r.last_hour))},
    {name:'Pipeline health',icon:Database,count:ops?.length,href:'#operations',gold:'pipeline_health',file:null,
      note:'Thời điểm công bố theo tập dữ liệu và mã. Watermark ghi nhận tiến độ nạp.',
      ...feedWindow(ops?.map(r=>r.published_at))},
  ]
  const feed=feeds[selected]
  const endpoint=data.preview && feed.file ? feed.file+'.parquet' : 'serving.'+feed.gold
  const formatTime=(value:string)=>value.length>10?stamp(value):day(value)
  const checkedAt=probe.isError?probe.errorUpdatedAt:probe.dataUpdatedAt
  const status=probe.isPaused?t('Ngoại tuyến'):probe.isFetching?t('Đang kiểm tra'):probe.isError?t('Lỗi phản hồi'):t('Đã kết nối')
  return <div className="signals operations">
    <div className="kpis">
      <div className="kpi" role="status"><label>FastAPI · /api/health</label>
        <strong className={probe.isFetching?'':probe.isError||probe.isPaused?'down':'up'}>{status}</strong>
        <small>{probe.isFetching||probe.isPaused?'…':<>{!probe.isError && probe.data+' ms · '}{stamp(new Date(checkedAt).toISOString())} UTC</>}</small>
      </div>
      <div className="kpi"><label>{t('Nguồn đang đọc')}</label><strong>{data.preview?'Gold preview':'Serving'}</strong>
        <small>{data.preview?'Parquet · '+t('Tải lại thủ công'):'PostgreSQL · 60s'}</small></div>
      <div className="kpi"><label>{t('Có dữ liệu')}</label><strong>{feeds.filter(f=>f.count).length} / {feeds.length}</strong>
        <small>{t('Tập dữ liệu trên dashboard')}</small></div>
      <div className="kpi"><label>{t('Baseline sẵn sàng')}</label><strong>{baseline.length?baseline.filter(row=>row.status==='READY').length+' / '+baseline.length:'—'}</strong>
        <small>asset_baseline_7d</small></div>
    </div>
    <ReplayCost/>
    <Board id="operations">
      <section className="panel">
        <div className="panel-head">
          <h2><Server size={19}/>{t('Kết nối và đầu ra')}</h2>
          <button className="btn" disabled={probe.isFetching} onClick={()=>probe.refetch()}>
            <RefreshCw size={15} className={probe.isFetching?'spin':''}/>{t('Kiểm tra API')}
          </button>
        </div>
        <div className="ops-body">
          <div className="feed-list">{feeds.map(({name,count,icon:Icon,file},index)=>
            <button className="feed" key={name} aria-pressed={index===selected}
              aria-controls="feed-detail" onClick={()=>inspect(index)}>
              <span className="signal-inline"><Icon size={16} aria-hidden/>{name}</span>
              <span className={count==null?'muted':count?'up':'signal-warning'}>
                {data.preview&&!file?t('Chỉ đọc từ Serving'):count==null?t('Thiếu nguồn'):count?t('Có dữ liệu'):t('Trống')}
              </span>
              <b>{count==null?'—':num(count,0)+' '+t('dòng')}</b>
            </button>)}</div>
          <aside className="ops-info" id="feed-detail" aria-live="polite">
            <div className="signal-controls">
              <h3>{feed.name}</h3>
              {feed.href!=='#operations'&&<a className="text-link" href={feed.href}>{t('Xem phân tích')}<ArrowUpRight size={14}/></a>}
            </div>
            <div>
              <code>{endpoint}</code>
              <small>{data.preview&&!feed.file?t('Chỉ đọc từ Serving'):feed.count==null?t('Thiếu nguồn'):
                !feed.count?t('Trống'):'symbols' in feed?feed.symbols+' '+t('mã')+' · '+feed.dataset:t('Có dữ liệu')}</small>
            </div>
            <div>
              <small>{t('Cửa sổ dữ liệu')} · UTC</small>
              <b>{formatTime(feed.first)}{feed.latest!==feed.first&&' → '+formatTime(feed.latest)}</b>
              <small>{t(feed.note)}</small>
            </div>
          </aside>
        </div>
        <div className="ops-checks">
          <small>{t('Lần đọc thành công')} · /api/dashboard · {stamp(new Date(readAt).toISOString())} UTC</small>
          <small>{t('Web chỉ kiểm tra FastAPI. Chưa có kết nối giám sát scheduler, DAG hay container.')}</small>
        </div>
      </section>
    <section className="panel">
      <div className="panel-head"><h2><Database size={19}/>Watermark · {t('Trạng thái vận hành')}</h2>
        {datasets.length>0&&<select aria-label={t('Tập dữ liệu')} value={filter} onChange={e=>select(e.target.value)}>
          <option value="">{t('Tất cả')}</option>{datasets.map(id=><option key={id}>{id}</option>)}
        </select>}
      </div>
      {visible?.length ? <>
      <div className="ops-summary">
        <span>{t('Có watermark')} <b>{visible.filter(r=>r.watermark_utc).length} / {visible.length}</b></span>
        <span>{t('Có mốc công bố')} <b>{visible.filter(r=>r.published_at).length} / {visible.length}</b></span>
      </div>
      <Table columns={[t('Tập dữ liệu'), t('Mã'), 'Watermark UTC', t('Trạng thái'), t('Công bố UTC')]}>
        {visible.map(r => <tr key={r.dataset + '/' + r.symbol}>
          <td>{r.dataset}</td><td>{r.symbol ?? '—'}</td><td>{stamp(r.watermark_utc)}</td>
          <td>{r.run_status}</td><td>{stamp(r.published_at)}</td>
        </tr>)}
      </Table></> : <Message title={data.preview?t('Gold preview không chứa watermark'):ops?t('Bảng vận hành trống'):t('Thiếu nguồn')}>
        {t('Chưa có dữ liệu vận hành. Mốc nến cuối không thay thế watermark.')}
      </Message>}
      <p className="signal-info">serving.pipeline_health · {t('Tối đa 500 dòng theo tập dữ liệu và mã.')}</p>
    </section>
    <section className="panel gov-panel">
      <div className="panel-head">
        <h2><ShieldAlert size={19}/>{t('Quản trị dữ liệu & Catalog')}</h2>
        <a className="text-link" href="#pipeline">{t('Truy vết dữ liệu')}<ArrowUpRight size={14}/></a>
      </div>
      <div className="history-coverage">
        <div><span>{t('Bảng Serving quản trị')}</span><strong>{Object.keys(catalog.views).length}</strong><small>dbt manifest</small></div>
        <div><span>{t('Cột có định nghĩa')}</span><strong>{Object.values(catalog.views).reduce((n,v)=>n+v.columns.length,0)}</strong><small>Glossary · Unit</small></div>
        <div><span>{t('Ngoại lệ giá > 1%')}</span><strong>{data.exceptions.length}</strong><small>fact_price_daily</small></div>
        <div><span>FRESH</span><strong>{ops?`${ops.filter(r=>r.run_status==='FRESH').length} / ${ops.filter(r=>r.run_status!=='NOT_CONFIGURED').length}`:'—'}</strong><small>pipeline_health</small></div>
      </div>
      <div className="ops-checks">
        {(['hourly','daily','history','ops','deribit'] as const).map(scope=>{
          const ev=data.preview?undefined:data.lineage?.[scope]
          const cutoff=ev?.slot??data.cutoffs?.[scope]
          const sla=scope==='daily'?'≤ 30h':scope==='history'?'≤ 54h':'≤ 3h'
          const cov=ev?.coverage
          const covLabel=cov?.total_symbols?` · ${cov.healthy_symbols}/${cov.total_symbols} (${ev?.publish_health??'HEALTHY'})`:(ev?.publish_health?` · ${ev.publish_health}`:'')
          return <small key={scope}>
            <b>{scope.toUpperCase()}</b>{covLabel} · SLA {sla} · {t('Mốc dữ liệu')}: {cutoff?stamp(cutoff):'—'} · {t('Mã bản phát hành')}: <code>{ev?.release_id??(ev?.slot?'slot':'—')}</code>
            {cov?.degraded_symbols?.length?` · ${t('Mã suy giảm')}: ${cov.degraded_symbols.join(', ')}`:''}
          </small>
        })}
      </div>
      <p className="signal-info">{t('Chỉ đọc Serving và catalog từ dbt manifest. Không mở quyền ghi hoặc log thô trên web.')}</p>
    </section>
    </Board>
  </div>
}
