import { useState } from 'react'
import catalog from './catalog'
import { t } from './i18n'
import type { Snapshot } from './types'
import './release-lineage.css'

interface ColumnMeta {
  name:string
  unit:string
  glossary:string
  source:string
}
interface View {
  scope:string
  owner:string
  grain:string
  timezone:string
  sla_hours:number
  schema_version:string
  schema_hash:string
  keys:string[]
  model:string
  columns:ColumnMeta[]
  downstream_impact:string[]
  inputs?:string[]
  outputs:string[]
}
const views:Record<string,View> = catalog.views
const parents:Record<string,string[]> = catalog.parents

export function dependencies(name:string) {
  const result = new Map<string,string[]>()
  function visit(node:string) {
    if(result.has(node))return
    result.set(node,parents[node] ?? [])
    for(const input of result.get(node)!)visit(input)
  }
  const view=views[name]
  visit(view.model)
  view.inputs?.forEach(visit)
  return result
}

export function ReleaseLineage({data}:{data:Pick<Snapshot,'preview'|'lineage'|'options'|'cutoffs'>}) {
  const [table,select]=useState('screener_score')
  const [showColumns,setShowColumns]=useState(false)
  const view=views[table]
  const evidence=data.preview?undefined:data.lineage?.[view.scope]
  const slot=evidence?.slot
  const count=slot?data.options?.length:evidence?.row_counts?.[table]
  const cutoff=slot??data.cutoffs?.[view.scope]
  const graph=dependencies(table)
  return <section className="panel release-trace">
    <header><h3>{t('Truy vết dữ liệu')}</h3>
      <select aria-label={t('Bảng Serving')} value={table} onChange={e=>select(e.target.value)}>
        {Object.keys(views).map(id=><option key={id}>{id}</option>)}
      </select>
    </header>
    <div aria-live="polite">
      <p>{view.scope.toUpperCase()} · {view.model} → serving.{table}
        {view.outputs.length>0 && ' → '+view.outputs.join(' · ')}</p>
      <dl>
        <div><dt>{t('Khóa dữ liệu')}</dt><dd>{view.keys.join(' · ')||'1 / release'}</dd></div>
        <div><dt>{t('Mốc dữ liệu')}</dt><dd>{cutoff??'—'}</dd></div>
        <div><dt>{t('Số dòng công bố')}</dt><dd>{count??'—'}</dd></div>
        {slot?<div><dt>Deribit</dt><dd>{t('Bản chụp độc lập')}</dd></div>:
          <div><dt>{t('Xuất bản lúc')}</dt><dd>{evidence?.published_at??'—'}</dd></div>}
        <div><dt>{t('Chủ sở hữu · SLA')}</dt><dd>{view.owner} · ≤ {view.sla_hours}h · {view.timezone}</dd></div>
        <div><dt>{t('Hạt dữ liệu · Schema')}</dt><dd>{view.grain} · {view.schema_version} (<code>{view.schema_hash}</code>)</dd></div>
      </dl>
      {!slot && !evidence?.release_id && <p>{t(data.preview?'Chỉ có sơ đồ thiết kế':'Chưa có bằng chứng')}</p>}
    </div>
    <details><summary>{t('Đường đi dữ liệu')} · {graph.size}</summary>
      {evidence?.release_id && <p>{t('Mã bản phát hành')} · <code>{evidence.release_id}</code></p>}
      {evidence?.source_hourly_release_id && <p>{t('Bản Hourly khi xuất bản Daily')} · <code>{evidence.source_hourly_release_id}</code></p>}
      {evidence?.checksum_sha256 && <p>SHA-256 · <code>{evidence.checksum_sha256}</code></p>}
      <p>{t('Đầu vào trực tiếp')} → serving.{table} · {[view.model,...(view.inputs??[])].join(' + ')}</p>
      {view.downstream_impact.length>0 && <p>{t('Phân tích tác động')} → {view.downstream_impact.join(' · ')}</p>}
      {[...graph].map(([node,inputs])=>inputs.length>0 &&
        <div className="trace-edge" key={node}><code>{inputs.join(' + ')}</code><code>→ {node}</code></div>)}
    </details>
    <div className="trace-columns">
      <button type="button" className="btn" aria-expanded={showColumns} onClick={()=>setShowColumns(v=>!v)}>
        {t('Danh mục cột & Glossary')} · {view.columns.length}
      </button>
      {showColumns && view.columns.map(col=><div className="trace-edge" key={col.name}>
        <code>{col.name} ({col.unit})</code>
        <code>{col.source} — {col.glossary}</code>
      </div>)}
    </div>
  </section>
}
