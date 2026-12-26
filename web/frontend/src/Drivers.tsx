import { useState } from 'react'
import { Activity, ArrowUpRight, ChartNoAxesCombined } from 'lucide-react'
import { Board } from './Board'
import { Chart, noirPalette } from './Chart'
import { compact, num, pct, price, shortDate, tone } from './format'
import { t } from './i18n'
import { AssetPicker } from './QuantLab'
import { Metric } from './QuantViews'
import { driverWindow } from './quant'
import { SlidingTabs } from './SectionTabs'
import type { PageProps } from './types'

const labels={net:'Dòng tiền ròng',tvl:'TVL',fees:'Phí ngày',revenue:'Doanh thu ngày'}
const factorNames={net:'Lệch mua bán',tvl:'Thay đổi TVL',fees:'Thay đổi phí',revenue:'Thay đổi doanh thu'}
type Key=keyof typeof labels
type Rows=ReturnType<typeof driverWindow>['rows']

function HistoryChart({rows,metric}:{rows:Rows;metric:Key}) {
  const dates=rows.map(r=>r.day)
  const palette=noirPalette()
  const up=palette?.up??'#59d6b6',down=palette?.down??'#ff889c'
  const line=palette?.text??'#93cdff'
  const unit=metric==='net'?'USDT':'USD'
  const title=t(labels[metric])+' · '+unit
  const close=t('Giá đóng cửa · USDT')
  const hasValues=rows.some(r=>r[metric]!=null)
  return <>
    <div className="quant-legend">
      <span><i style={{background:line}}/>{close}</span>
      <span><i style={{background:up}}/>{title}</span>
    </div>
    <Chart label={close+' / '+title} height={306}
      points={rows.map(r=>r.day+' · '+price(r.close)+' USDT · '+t(labels[metric])+' '+compact(r[metric])+' '+unit)}
      option={{
        tooltip:{trigger:'axis',confine:true},
        axisPointer:{link:[{xAxisIndex:[0,1]}]},
        grid:[{left:58,right:14,top:15,height:133},{left:58,right:14,top:169,height:104}],
        xAxis:[0,1].map(gridIndex=>({gridIndex,type:'category',data:dates,axisTick:{show:false},
          axisLabel:{show:gridIndex===1,formatter:shortDate,hideOverlap:true},splitLine:{show:false}})),
        yAxis:[0,1].map(gridIndex=>({gridIndex,type:'value',splitNumber:3,scale:gridIndex===0||metric==='tvl',
          show:gridIndex===0||hasValues,axisLabel:{formatter:(v:number)=>Math.abs(v)<1&&v!==0 ? price(v) : compact(v)}})),
        series:[
          {name:close,type:'line',data:rows.map(r=>r.close),showSymbol:false,lineStyle:{width:2},
            itemStyle:{color:line},areaStyle:{opacity:.065},tooltip:{valueFormatter:v=>price(typeof v==='number'?v:null)}},
          {name:title,type:metric==='tvl'?'line':'bar',xAxisIndex:1,yAxisIndex:1,
            data:rows.map(r=>r[metric]),showSymbol:false,barMaxWidth:24,
            itemStyle:{color:(p:{value:unknown})=>Number(p.value)<0?down:up},lineStyle:{color:up,width:2},
            tooltip:{valueFormatter:v=>num(typeof v==='number'?v:null)}},
        ],
      }}/>
    {!hasValues && <p className="q-note" role="status">{t('Không có quan sát cho chỉ số đã chọn trong kỳ này.')}</p>}
  </>
}

export function Drivers(props:PageProps) {
  const {data,symbol}=props
  const [period,setPeriod]=useState(90)
  const [metric,setMetric]=useState<Key>('net')
  const {rows,change,factors}=driverWindow(data,symbol,period)
  const end=rows.at(-1)!
  const hours=rows.reduce((n,r)=>n+r.hours,0)
  const net=rows.every(r=>r.net!=null)?rows.reduce((n,r)=>n+r.net!,0):null
  const defiDays=rows.filter(r=>r.tvl!=null&&r.fees!=null&&r.revenue!=null).length
  const date=(day:string)=>day.split('-').reverse().join('/')
  if(!data.hourly_days?.length&&!data.defi_history?.length)
    return <section className="panel">{t('Nguồn hiện tại chưa có lịch sử dòng tiền và DeFi.')} <a className="text-link" href="#sessions">{t('Nhịp dòng tiền')} →</a></section>
  return <>
    <div className="quant-toolbar">
      <div className="quant-tools"><AssetPicker {...props}/><small>Binance Spot · DefiLlama</small></div>
      <div className="quant-tools"><small>{date(rows[0].day)} – {date(end.day)} UTC</small>
        <SlidingTabs periods label={t('Kỳ phân tích')}>
          {[7,30,90].map(n=><button key={n} aria-pressed={n===period} onClick={()=>setPeriod(n)}>{n}{t('N')}</button>)}
        </SlidingTabs>
      </div>
    </div>
    <div className="kpis">
      <Metric label={t('Lợi suất')+' · '+period+t('N')} value={pct(change)} color={tone(change)} note={symbol+' / USDT · '+price(end.close)}/>
      <Metric label={t('Dòng tiền ròng')+' · USDT'} value={compact(net)} color={tone(net)} note={num(hours,0)+' / '+num(period*24,0)+' '+t('giờ')}/>
      <Metric label={t('TVL cuối kỳ')+' · USD'} value={compact(end.tvl)} note={date(end.day)+' UTC'}/>
      <Metric label={t('Ngày đủ ba chỉ số DeFi')} value={defiDays+' / '+period} note={t('TVL, phí và doanh thu')}/>
    </div>
    <Board id="drivers" className="quant-split driver-board" wideFrom={2}>
      <section className="panel">
        <div className="panel-head"><h2><ChartNoAxesCombined size={18}/>{symbol} / USDT</h2>
          <SlidingTabs label={t('Chỉ số so sánh')}>
            {factors.map(({key})=><button key={key} aria-pressed={metric===key} onClick={()=>setMetric(key)}>{t(labels[key])}</button>)}
          </SlidingTabs>
        </div>
        <HistoryChart rows={rows} metric={metric}/>
      </section>
      <section className="panel">
        <div className="panel-head"><h2><Activity size={18}/>{t('Tương quan với lợi suất')}</h2><small>Pearson r</small></div>
        <div className="driver-row"><small>{t('Chỉ số')}</small><small>{t('Cùng ngày')}</small><small>{t('Ngày sau')}</small></div>
        {factors.map(({key,same,next})=><button key={key} className="driver-row" aria-pressed={key===metric} onClick={()=>setMetric(key)}>
          <span>{t(factorNames[key])}</span>
          {[same,next].map(({count,r},i)=><span key={i} className={tone(r)}>{num(r,3)}<small>n = {count}</small></span>)}
        </button>)}
        <p className="q-note">{t('Lệch mua bán là dòng tiền ròng chia cho giá trị giao dịch. Các chỉ số DeFi dùng chênh lệch USD giữa hai ngày liên tiếp.')}</p>
        <p className="q-note">{t('So với lợi suất cùng ngày hoặc ngày kế tiếp. Cần ít nhất 80% số cặp hợp lệ và cả hai chuỗi có biến động.')}</p>
      </section>
      <section className="panel">
        <div className="panel-head"><h2>{t('Đối chiếu từng ngày')}</h2><a className="text-link" href="#health">{t('Chất lượng dữ liệu')} <ArrowUpRight size={15}/></a></div>
        <p className="q-note">{t('DeFi là lịch sử hồi cứu, có thể đã được điều chỉnh sau ngày quan sát. Dấu — là thiếu dữ liệu.')}</p>
        <div className="table-wrap driver-table">
          <table><thead><tr>{['Ngày UTC','Lợi suất 1 ngày','1H','Dòng tiền ròng','TVL','Phí ngày','Doanh thu ngày','Phí 30 ngày','Doanh thu 30 ngày'].map((s,i)=>
            <th key={s}>{t(s)}{i===3?' · USDT':i>3?' · USD':''}</th>)}</tr></thead>
            <tbody>{rows.slice().reverse().map(r=><tr key={r.day}>
              <td>{date(r.day)}</td><td className={tone(r.ret)}>{pct(r.ret)}</td><td>{r.hours}/24</td>
              <td className={tone(r.net)}>{compact(r.net)}</td>
              {[r.tvl,r.fees,r.revenue,r.defi?.fees_30d,r.defi?.revenue_30d].map((v,i)=><td key={i} title={num(v)}>{compact(v)}</td>)}
            </tr>)}</tbody>
          </table>
        </div>
      </section>
    </Board>
  </>
}
