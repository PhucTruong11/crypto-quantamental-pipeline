import { useState } from 'react'
import { Download, FileSpreadsheet } from 'lucide-react'
import { Coin, names } from './Coin'
import { SlidingTabs, usePriceWindow } from './SectionTabs'
import { t } from './i18n'
import { calendar, csvColumns, defaultFields, watchlistCSV, type CSVField } from './market'
import type { Snapshot } from './types'

const columns=Object.keys(csvColumns) as CSVField[]

function toggle<T>(list:T[],item:T) {
  return list.includes(item)?list.filter(v=>v!==item):[...list,item]
}

export function CsvExport({data,watchlist,close}:{data:Snapshot;watchlist:string[];close:()=>void}) {
  const symbols=data.assets.map(a=>a.symbol)
  const tracked=symbols.filter(s=>watchlist.includes(s))
  const [search,setSearch]=useState('')
  const term=search.trim().toUpperCase()
  const visible=[...tracked,...symbols.filter(s=>!tracked.includes(s))]
    .filter(s=>(s+' '+(names[s]??'')).toUpperCase().includes(term))
  const [picked,setPicked]=useState(tracked)
  const [fields,setFields]=useState(defaultFields)
  const [days,setDays,periods]=usePriceWindow(data,1,[1,7,30,90],true)
  const selected=symbols.filter(s=>picked.includes(s))
  const rowCount=selected.length*days
  const dates=calendar(data.release,days-1)
  const allColumns=fields.length===columns.length
  const source=data.preview?'preview':'serving'
  const scope=selected.length===tracked.length && tracked.every(s=>selected.includes(s))?'watchlist':
    selected.length===symbols.length?'market':'selection'

  function pickGroup(group:string[]) {
    setSearch('')
    setPicked(group)
  }

  function download() {
    const csv=watchlistCSV(data,selected,columns.filter(k=>fields.includes(k)),days)
    const url=URL.createObjectURL(new Blob([csv],{type:'text/csv;charset=utf-8'}))
    const link=document.createElement('a')
    link.href=url
    link.download=['quantvision',source,scope,days>1?days+'d':null,data.release].filter(Boolean).join('-')+'.csv'
    link.click()
    setTimeout(()=>URL.revokeObjectURL(url),1000)
    close()
  }

  return <div className="csv-export">
    <div className="csv-range">
      <SlidingTabs label={t('Khoảng thời gian')}>
        {periods.map(n=><button key={n} aria-pressed={days===n} onClick={()=>setDays(n)}>{n>365?'MAX':n===1?t('1 ngày'):n+' '+t('ngày')}</button>)}
      </SlidingTabs>
      <small>{days>1?dates[0]+' – ':''}{data.release} UTC</small>
    </div>
    <section>
      <div className="csv-heading">
        <h3>{t('Tài sản')} <small>{selected.length}/{symbols.length}</small></h3>
        <input aria-label={t('Tìm mã')} placeholder={t('Tìm mã hoặc tên…')} value={search} onChange={e=>setSearch(e.target.value)}/>
        <div>
          <button disabled={!tracked.length} onClick={()=>pickGroup(tracked)}>{t('Đang theo dõi')}</button>
          <button onClick={()=>pickGroup(symbols)}>{t('Tất cả mã')}</button>
          <button onClick={()=>pickGroup([])}>{t('Bỏ chọn')}</button>
        </div>
      </div>
      <div className="csv-assets" role="group" aria-label={t('Tài sản')}>
        {!visible.length && <small>{t('Không có mã')}</small>}
        {visible.map(s=><label key={s}>
          <input type="checkbox" checked={selected.includes(s)} onChange={()=>setPicked(toggle(picked,s))}/>
          <Coin symbol={s} size={17}/>{s}
        </label>)}
      </div>
    </section>
    <section>
      <div className="csv-heading">
        <h3>{t('Cột dữ liệu')} <small>{fields.length}/{columns.length}</small></h3>
        <button onClick={()=>setFields(allColumns?[]:columns)}>{t(allColumns?'Bỏ chọn các cột':'Chọn tất cả cột')}</button>
      </div>
      <div className="csv-fields" role="group" aria-label={t('Cột dữ liệu')}>
        {columns.map(key=><label key={key} title={csvColumns[key][0]}>
          <input type="checkbox" checked={fields.includes(key)} onChange={()=>setFields(toggle(fields,key))}/>
          {t(csvColumns[key][1])}
        </label>)}
      </div>
      <small>{t('Luôn kèm ngày UTC và mã. Giá và giá trị giao dịch tính bằng USDT. Tỷ lệ ở dạng thập phân, ô thiếu để trống.')}</small>
    </section>
    <div className="csv-actions">
      <div role="status"><FileSpreadsheet size={18}/>{!selected.length?t('Chọn ít nhất một mã'):
        !fields.length?t('Chọn ít nhất một cột'):<span>{rowCount} {rowCount===1 && document.documentElement.lang==='en'?'row':t('dòng')} · {fields.length+2} {t('cột')}</span>}</div>
      <button className="btn" onClick={close}>{t('Hủy')}</button>
      <button className="btn primary" onClick={download} disabled={!selected.length||!fields.length}>
        <Download size={16}/>{t('Tải CSV')}
      </button>
    </div>
  </div>
}
