type Metric = number | null
export interface Bar {
  symbol: string
  day: string
  open: number
  high: number
  low: number
  close: number
  volume: Metric
  change_1d: Metric
  buy: Metric
  okx: Metric
}
export interface Asset {
  symbol: string
  sector: string
  day: string
  ret_7d: Metric
  ret_30d: Metric
  vol_30d_ann: Metric
  beta: Metric
  snapshot: string | null
  freshness: string
  status: string
  score: Metric
  factors: number
  position: Metric
}
export type ChartPeriod = number | '4H' | '1D'
export type Candle = Pick<Bar,'symbol'|'open'|'high'|'low'|'close'|'volume'>
export interface Snapshot {
  price_start?: string
  market_hour?: string|null
  hourly_bars?: (Candle & {bar_ts:string})[]
  cutoffs?: Record<string,string>
  lineage?: Record<string, {
    release_id?: string; published_seq?: number; published_at?: string; slot?: string
    source_hourly_release_id?: string | null; checksum_sha256?: string; row_counts?: Record<string,number>
    publish_health?: 'HEALTHY' | 'DEGRADED' | 'FAILED'
    coverage?: {healthy_symbols?: number; total_symbols?: number; coverage_pct?: number; degraded_symbols?: string[]}
  }>
  preview: boolean
  release: string
  bars: Bar[]
  assets: Asset[]
  sectors: {sector:string; day:string; asset_count:number; avg_ret_7d:Metric; avg_ret_30d:Metric; avg_taker_buy_7d:Metric}[]
  matrix: {sector_a:string; sector_b:string; day:string; corr:Metric; pairs:number}[]
  defi: {symbol:string; sector:string; day:string; tvl:Metric; fees:Metric; revenue:Metric; tvl_status:string; fees_30d_status:string; revenue_30d_status:string}[]
  snapshot_days: {day:string}[]
  baseline: {symbol:string; last_hour:string; bars:number; status:string; buy:Metric}[]
  quality: {first_day:string; last_day:string; candles:number; compared:number; anomalies:number}[]
  exceptions: {symbol:string; day:string; close:number; okx_close:number; spread:number}[]
  flow?: {symbol:string; bar_ts:string; session_name:string; is_missing:boolean; volume:Metric; sell:Metric; net:Metric; trades:Metric; z:Metric}[]
  hourly_days?: {symbol:string; day:string; hours:number; net_by_hour?:Metric[]; net:Metric; volume:Metric; trades:Metric}[]
  defi_history?: {symbol:string; day:string; tvl:Metric; fees:Metric; revenue:Metric; fees_30d:Metric; revenue_30d:Metric;
    tvl_status:string; fees_status:string; revenue_status:string}[]
  options?: {currency:string; expiry:string; strike:number; side:string; as_of:string; oi:Metric; iv:Metric; underlying:Metric}[]
  ops?: {dataset:string; symbol:string; watermark_utc:string|null; run_status:string; published_at:string|null}[]
}
export interface PageProps {
  data: Snapshot
  symbol: string
  onSymbol: (symbol:string)=>void
  watchlist: string[]
  toggleWatch: (symbol:string)=>void
}
