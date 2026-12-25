// Streamlit owns the snapshot. Filters and chart inspection stay in the browser.
export default function ({parentElement, data: d}) {
  const root = parentElement.querySelector("#market")
  const $ = s => root.querySelector(s)
  const esc = x => String(x).replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;").replaceAll('"',"&quot;")
  const fmt = (x,n=2) => !Number.isFinite(x) ? "—" : x.toLocaleString("vi-VN",{maximumFractionDigits:n,minimumFractionDigits:n})
  const price = x => fmt(x,x>=1?2:x>=.01?4:8)
  const usd = x => x==null?"—": x>=1e9?fmt(x/1e9)+" tỷ":x>=1e6?fmt(x/1e6)+" tr":x>=1e3?fmt(x/1e3)+" nghìn":fmt(x)
  const pct = x => x==null?"—":fmt(x*100)+"%"
  const delta = x => x==null?"—":`<span class="${x<0?'down':x>0?'up':''}">${x>0?'+':''}${pct(x)}</span>`
  const day = x => x?esc(x.slice(0,10).split("-").reverse().join("/")):"—"
  const stamp = x => x?day(x)+" "+esc(x.slice(11,16)):"—"
  const q=d.quality[0], end=q.last_day, lastDefi=d.snapshot_days[0]?.day
  const diff=(a,b)=>Math.round((Date.parse(a)-Date.parse(b))/86400000)
  const active = new Map(d.assets.map(a=>[a.symbol,a]))
  const history = new Map(d.assets.map(a=>[a.symbol,[]]))
  for(const row of d.bars) history.get(row.symbol)?.push(row)
  const today = d.bars.filter(b=>b.day===end && active.has(b.symbol))
  const symbols = [...active.keys()]
  const sectors = [...new Set(d.assets.map(a=>a.sector))].sort()
  const pages=["Thị trường","Tài sản","Screener","Ngành","DeFi","Radar 5 phút","Chất lượng","Orderflow","Options","So sánh"]
  let dark=matchMedia("(prefers-color-scheme: dark)").matches
  try {
    const theme=localStorage.getItem("quantamental.theme")
    if(theme)dark=theme==="dark"
  } catch { /* A blocked storage API still allows session theme changes. */ }
  let compare="", sort="sector", reverse=false, mapWindow="1", defiSector="", defiMetric="tvl"
  let page=0, symbol=active.has("BTC")?"BTC":symbols[0], period=30, candles=false
  let sector="", status="", snapshot=lastDefi, order="volume", search="", observer
  const options=(items,selected)=>items.map(x=>`<option ${x===selected?"selected":""}>${esc(x)}</option>`).join("")
  const select=(key,label,items,value,all="")=>`<select data-control="${key}" aria-label="${label}">${all?`<option value="">${all}</option>`:""}${options(items,value)}</select>`
  const badge=(text,kind="")=>`<span class="badge ${kind}">${esc(text)}</span>`
  const card=(name,value,detail)=>`<article class="metric"><label>${name}</label><strong>${value}</strong><small>${detail}</small></article>`
  const metrics=(...items)=>`<div class="metrics">${items.join("")}</div>`
  const note=text=>`<p class="note">${text}</p>`
  const table=(headers,rows)=>rows.length?`<div class="scroll"><table><thead><tr>${headers.map(h=>typeof h==="string"?`<th scope="col">${h}</th>`:h.markup).join("")}</tr></thead><tbody>${rows.map(r=>`<tr>${r.map(c=>`<td>${c}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`:note("Không có dữ liệu phù hợp với lựa chọn này.")
  const colors={BTC:"#ed9110",ETH:"#6476cc",SOL:"#7951d3",BNB:"#c08600",XRP:"#21354e",DOGE:"#ae8121",AAVE:"#238b97",LINK:"#2a56d8"}
  const icon=s=>`<span class="coin" style="background:${colors[s]||'#456091'}" aria-hidden="true">${esc(({BTC:"₿",ETH:"Ξ",SOL:"≋",BNB:"◇"})[s]||s[0])}</span>`
  const asset=s=>!active.has(s)?esc(s): `<button class="asset" data-asset="${esc(s)}">${icon(s)}${esc(s)}</button>`
  // Use exact UTC calendar offsets. Never bridge a missing close with the nearest observation.
  const offsets=new Map([...history].map(([s,rows])=>[s,new Map(rows.map(b=>[diff(end,b.day),b]))]))
  const bar=(s,n)=>offsets.get(s)?.get(n)
  const ret=(s,n)=>{
    const now=bar(s,0)?.close, prior=bar(s,n)?.close
    return now>0&&prior>0?now/prior-1:null
  }
  const mark=(name,text)=>`<span class="key ${name}">${text}</span>`
  const by=key=>(a,b)=>(b[key]??-Infinity)-(a[key]??-Infinity)
  const sectorFilter=()=>select("sector","Lọc theo ngành",sectors,sector,"Tất cả ngành")
  const inSector=r=>!sector||sector===r.sector

  function spark(values,style=""){
    const clean=values.filter(Number.isFinite)
    if(clean.length<2)return ""
    const low=Math.min(...clean), high=Math.max(...clean)
    const points=values.map((n,i)=>Number.isFinite(n)?
      (i&&Number.isFinite(values[i-1])?"L":"M")+(i*96/(values.length-1)).toFixed(1)+" "+(high===low?16:29-(n-low)*26/(high-low)).toFixed(1):"").join(" ")
    return `<svg class="spark ${style}" aria-hidden="true" viewBox="0 0 96 32"><path d="${points}" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="2"/></svg>`
  }

  function heatmap(){
    const moves=new Map(symbols.map(s=>[s,ret(s,+mapWindow)]))
    const cap={"1":5,"7":15,"30":30}[mapWindow]
    const groups=sectors.map(name=>{
      const group=d.assets.filter(a=>a.sector===name).map(a=>a.symbol)
      group.sort((a,b)=>(moves.get(b)??-Infinity)-(moves.get(a)??-Infinity))
      const tiles=group.map(s=>{
        const value=moves.get(s)
        const intensity=value==null?0:Math.min(1,Math.abs(value)*100/cap)
        return `<button data-asset="${esc(s)}" class="tile" style="--tone:var(${value<0?'--red':value>0?'--green':'--mute'});--strength:${Math.round(6+intensity*33)}%">
            <b>${esc(s)}</b><span>${value>0?"+":""}${pct(value)}</span></button>`
      }).join("")
      return `<div class="group"><button class="group-name" data-sector="${esc(name)}">${esc(name)} ↗</button><div class="tiles">${tiles}</div></div>`
    }).join("")
    return `<section class="map"><div class="row"><h2>Bản đồ biến động</h2>
      <div class="period">${["1","7","30"].map(n=>`<button data-window="${n}" aria-pressed="${mapWindow===n}">${n}N</button>`).join("")}</div></div>
      <div class="row caption"><small>Chọn mã để xem chi tiết hoặc tên ngành để lọc Screener.</small>
      <small class="line">−${cap}%<i class="gradient"></i>+${cap}%</small></div>${groups}</section>`
  }

  function overview(){
    const returns=today.filter(t=>t.change_1d!=null)
    const ups=returns.filter(t=>t.change_1d>0).length,downs=returns.filter(t=>t.change_1d<0).length
    const volume=rows=>rows.length && rows.every(t=>t.volume!=null)?rows.reduce((a,b)=>a+b.volume,0):null
    const total=volume(today), prev=d.bars.filter(b=>diff(end,b.day)===1 && active.has(b.symbol))
    const prior=volume(prev), ratio=prior&&total!=null&&prev.length===symbols.length&&today.length===symbols.length?total/prior-1:null
    const buys=today.filter(b=>b.buy!=null)
    const weeks=Array.from({length:14},(_,i)=>symbols.map(s=>bar(s,13-i)))
    const trend=(label,fn)=>`<span class="metric-name">${label}<span title="Xu hướng 14 ngày">${spark(weeks.map(rows=>rows.every(Boolean)?fn(rows):null))}</span></span>`
    const meanBuy=rows=>rows.every(b=>b.buy!=null)?rows.reduce((s,b)=>s+b.buy,0)/rows.length:null
    return metrics(
      card(trend("Độ rộng thị trường",rows=>rows.every(b=>b.change_1d!=null)?rows.filter(b=>b.change_1d>0).length:null),`${ups}<em> / ${returns.length} mã tăng</em>`,`<span class="breadth"><i style="width:${100*ups/symbols.length}%"></i><i style="width:${100*downs/symbols.length}%"></i></span>${downs} mã giảm${returns.length===symbols.length?"":` · ${symbols.length-returns.length} thiếu lợi suất`}`),
      card(trend("Giá trị giao dịch",volume),`${usd(total)} <em>USDT</em>`,delta(ratio)+" so với ngày trước"),
      card(trend("Mua chủ động",meanBuy),pct(buys.length?buys.reduce((s,b)=>s+b.buy,0)/buys.length:null),`Trung bình ${buys.length}/${symbols.length} mã · Binance`))
  }

  let basket=[...new Set(["BTC","ETH",...symbols].filter(s=>active.has(s)))].slice(0,2)
  const inks=["var(--accent)","var(--peer)","var(--green)","var(--red)","var(--violet)"]
  const periods=()=>`<div class="period">${[7,30,90].map(n=>`<button data-period="${n}" aria-pressed="${n===period}">${n}N</button>`).join("")}</div>`
  const dateBack=i=>new Date(Date.parse(end)-i*86400000).toISOString().slice(0,10)
  const closeAt=(s,i)=>bar(s,i)?.close>0?bar(s,i).close:null

  function comparison(){
    if(symbols.length<2)return note("Cần ít nhất hai mã đang hoạt động để so sánh.")
    const remaining=symbols.filter(s=>!basket.includes(s))
    const stats=basket.map(s=>priceStats(Array.from({length:period+1},(_,i)=>closeAt(s,period-i))))
    const controls=basket.map((s,i)=>`<div class="pick" style="--series:${inks[i]}">
      ${select("pick"+i,"Tài sản "+(i+1),[s,...remaining],s)}
      ${basket.length>2?`<button data-remove="${i}" aria-label="Bỏ ${esc(s)}">×</button>`:""}</div>`)
    const pairs=[]
    const matrix=stats.map((a,i)=>[esc(basket[i]),...stats.map((b,j)=>{
      const {n,r}=correlate(a.returns,b.returns)
      if(i<j&&r!=null&&n===period)pairs.push({r,label:basket[i]+" / "+basket[j]+" · "+fmt(r,3)})
      const tone=r<0?"--peer":"--accent"
      return `<span class="heat" style="background:color-mix(in srgb,var(${tone}) ${Math.round(Math.abs(r??0)*35)}%,transparent)">${fmt(r)}<small>${n} ngày</small></span>`
    })])
    pairs.sort((a,b)=>b.r-a.r)
    return `<section class="chart comparison-panel">
      <div class="row"><div class="line">${controls.join("")}
        ${basket.length<5&&remaining.length?select("add","Thêm tài sản",remaining,"","+ Thêm mã"):badge(basket.length+" mã")}
      </div>${periods()}</div>
      <div class="row"><h2>Lợi suất từ đầu kỳ</h2><small>${day(dateBack(period))} – ${day(end)} UTC · Binance Spot</small></div>
      <div class="plot" aria-label="Lợi suất từng mã. Dùng mũi tên trái và phải để đọc theo ngày." tabindex="0"></div>
      <div class="line">${basket.map((s,i)=>`<span class="series-key" style="--series:${inks[i]}">${esc(s)} ${delta(ret(s,period))}</span>`).join("")}</div>
      </section>
      <div class="halves analytics"><section class="correlations"><h2>Tương quan lợi suất ngày</h2>
        ${note("Pearson từ −1 đến +1. Số ngày ghi dưới mỗi hệ số là số lợi suất hợp lệ chung của cặp.")}
        ${pairs.length>1&&pairs[0].r>pairs.at(-1).r?`<div class="line">${badge("Cao nhất "+pairs[0].label)}${badge("Thấp nhất "+pairs.at(-1).label)}<small>Chỉ xét cặp đủ ${period} ngày.</small></div>`:""}
        ${table(["Mã",...basket.map(esc)],matrix)}
        <div class="row scale"><small>−1 · Ngược chiều</small><i></i><small>+1 · Cùng chiều</small></div>
      </section><section><h2>Hiệu suất và rủi ro</h2>
        ${note("Biến động là độ lệch chuẩn mẫu của lợi suất ngày. Sụt giảm lớn nhất tính từ đỉnh đến đáy sau đó trong kỳ.")}
        ${table(["Mã","Lợi suất","Biến động","Sụt giảm","Ngày đủ"],stats.map((a,i)=>[
          asset(basket[i]),delta(ret(basket[i],period)),pct(a.volatility),pct(a.drawdown),a.n+"/"+period]))}
        ${note("Ngày trống không được nối qua. Thiếu giá trong kỳ sẽ ẩn mức sụt giảm. Tương quan cần ít nhất 3 ngày chung và cả hai chuỗi có biến động.")}
      </section></div>`
  }

  function market(){
    const all=history.get(symbol)
    const rows=all.filter(r=>diff(end,r.day)<period)
    const last=bar(symbol,0), change=ret(symbol,period)
    const watch=today.filter(b=>order==="volume"?b.volume!=null:b.change_1d!=null)
      .sort(order==="drop"?((a,b)=>a.change_1d-b.change_1d):by(order)).slice(0,6)
    const a=active.get(symbol)
    const panel=`<section class="chart"><div class="row">
      <div class="line">${icon(symbol)}${select("symbol","Tài sản",symbols,symbol)}<small>/ USDT</small></div>
      <div class="line chart-controls">${select("compare","So sánh với",symbols.filter(s=>s!==symbol),compare,"+ So sánh")}<button class="toggle" data-switch aria-pressed="${candles}">${candles||compare?"Đường giá":"Nến"}</button>
      ${periods()}</div>
    </div><div class="line quote"><strong>${price(last?.close)}</strong>${delta(change)}<small>${period} ngày</small></div>
    <div class="plot" aria-label="Biểu đồ ${esc(symbol)}, dùng phím trái và phải để đọc từng ngày" tabindex="0"></div>
    ${compare?`<div class="row foot">${mark("main",esc(symbol)+" "+delta(change))}${mark("peer",esc(compare)+" "+delta(ret(compare,period)))}<button class="deeper" data-pair>So sánh định lượng ↗</button></div>`:`<div class="row foot"><span>Thấp nhất <b>${rows.length?price(Math.min(...rows.map(r=>r.low))):"—"}</b></span><span>Cao nhất <b>${rows.length?price(Math.max(...rows.map(r=>r.high))):"—"}</b></span></div>`}</section>`
    const sidebar=`<section class="watch"><div class="row"><h2>Top 6</h2><select data-control="order" aria-label="Xếp theo"><option value="volume">Giá trị giao dịch</option><option value="change_1d" ${order==="change_1d"?"selected":""}>Tăng mạnh</option><option value="drop" ${order==="drop"?"selected":""}>Giảm mạnh</option></select></div>
    <div class="ticker labels"><span>Tài sản</span><span class="mini">7 ngày</span><span>Giá USDT</span><span>1 ngày</span></div>
    ${watch.map(b=>`<button data-symbol="${esc(b.symbol)}" class="ticker" aria-pressed="${symbol===b.symbol}"><span class="line">${icon(b.symbol)}${esc(b.symbol)}</span><span class="mini">${spark(Array.from({length:8},(_,i)=>bar(b.symbol,7-i)?.close),ret(b.symbol,7)<0?"down":"up")}</span><span>${price(b.close)}</span>${delta(b.change_1d)}</button>`).join("")}</section>`
    const days=d.snapshot_days.map(s=>s.day)
    const coverage=`<section class="row source"><h2>Dữ liệu nguồn</h2><span>Binance · ${today.length}/${symbols.length} mã</span><span>OKX · ${today.filter(b=>b.okx!=null).length}/${symbols.length} mã</span><span>DeFi · ${day(days[0])}</span><button data-page="6">Chi tiết →</button></section>`
    return (page===0?overview():metrics(
      card("Lợi suất 7 ngày",delta(a.ret_7d),esc(a.sector)),
      card("Biến động năm hóa",pct(a.vol_30d_ann),"Cửa sổ 30 ngày"),
      card("Beta so với BTC",fmt(a.beta),"30 ngày · Đang đối soát"))) +
      `<div class="grid">${panel}${sidebar}</div>`+
      (page===0?coverage+heatmap():`<section><h2>Nến ngày · ${esc(symbol)} / USDT</h2>${table(["Ngày UTC","Mở","Cao","Thấp","Đóng","Giao dịch · USDT","Mua chủ động"],rows.slice(-period).reverse().map(b=>[day(b.day),price(b.open),price(b.high),price(b.low),price(b.close),usd(b.volume),pct(b.buy)]))}</section>`)
  }

  function screener(){
    const cmp=(a,b)=>{
      if(a[sort]==null||b[sort]==null)return Number(a[sort]==null)-Number(b[sort]==null)
      if(sort==="sector")return a.sector.localeCompare(b.sector)||(a.position??999)-(b.position??999)
      return sort==="symbol"?a.symbol.localeCompare(b.symbol):b[sort]-a[sort]
    }
    const rows=d.assets.filter(a=>inSector(a)&&(!status||a.status===status)&&a.symbol.includes(search.trim().toUpperCase()))
      .sort((a,b)=>reverse&&a[sort]!=null&&b[sort]!=null?cmp(b,a):cmp(a,b))
    function column(key,label){
      const up=["sector","symbol"].includes(key)!==reverse
      const current=sort===key
      return {markup:`<th scope="col" ${current?`aria-sort="${up?'ascending':'descending'}"`:""}><button data-sort="${key}">${label} ${current?up?"↑":"↓":"↕"}</button></th>`}
    }
    const ranked=rows.filter(a=>a.status==="RANKED").length
    const partial=rows.filter(a=>a.status==="PARTIAL").length
    return `<section><div class="row"><h2>${rows.length} tài sản</h2><div class="line">
      <input type="search" maxlength="16" aria-label="Tìm mã" placeholder="Tìm mã…" value="${esc(search)}">
      ${sectorFilter()}${select("status","Xếp hạng",["RANKED","PARTIAL","NOT_RANKABLE"],status,"Mọi trạng thái")}
      <button class="toggle" data-reset>Đặt lại</button></div></div>
      <div class="line summary">${badge(ranked+" đủ 6 yếu tố","ok")}${badge(partial+" tạm tính","warn")}${badge((rows.length-ranked-partial)+" chưa xếp hạng")}</div>
      <details><summary>Cách hiểu điểm và thứ hạng</summary>
        ${note("Mỗi mã được so với các mã cùng ngành. Động lượng và lực mua chiếm 20% mỗi yếu tố. Thanh khoản, biến động thấp, phí và phí/TVL chiếm 15% mỗi yếu tố.")}
        ${note("Gold chỉ chia cho tổng trọng số có dữ liệu. PARTIAL cần ít nhất 3 yếu tố thị trường. STALE nghĩa là snapshot quá hạn, NOT_APPLICABLE là không áp dụng. Chọn tên cột để đổi thứ tự, chọn mã để mở biểu đồ.")}
      </details>
      ${table([column("symbol","Tài sản"),column("sector","Ngành"),"Hạng",column("score","Điểm / 100"),column("factors","Yếu tố"),column("ret_7d","7 ngày"),column("ret_30d","30 ngày"),"Trạng thái","Snapshot DeFi","Độ mới"],rows.map(a=>[
        asset(a.symbol),esc(a.sector),fmt(a.position,0),a.score==null?"—":`<span class="score" style="--score:${Math.round(a.score*100)}%">${fmt(a.score*100,1)}</span>`,fmt(a.factors,0)+"/6",delta(a.ret_7d),delta(a.ret_30d),badge(a.status,a.status==="RANKED"?"ok":"warn"),day(a.snapshot),esc(a.freshness)]))}</section>`
  }

  function industries(){
    const names=d.sectors.map(r=>r.sector)
    const scale=Math.max(0.01,...d.sectors.flatMap(s=>[Math.abs(s.avg_ret_7d),Math.abs(s.avg_ret_30d)]))
    const barChart=(name,key)=>`<section><h2>${name}</h2>${[...d.sectors].sort(by(key)).map(s=>{
      const v=s[key], width=Math.abs(v)*50/scale
      return `<button class="hbar" data-sector="${esc(s.sector)}"><b>${esc(s.sector)}</b>
        <span class="track"><i style="left:${v<0?50-width:50}%;width:${width}%;background:var(${v<0?"--red":"--green"})"></i></span>${delta(v)}</button>`
    }).join("")}</section>`
    return `<div class="halves">${barChart("Lợi suất 7 ngày","avg_ret_7d")}${barChart("Lợi suất 30 ngày","avg_ret_30d")}</div>
      <section><h2>Hiệu suất theo ngành</h2>${note("Hai biểu đồ dùng cùng thang đo. Chọn một ngành để xem các mã trong Screener.")}
      ${table(["Ngành","Số mã","7 ngày","30 ngày","Mua chủ động · 7N"],d.sectors.map(r=>[esc(r.sector),fmt(r.asset_count,0),delta(r.avg_ret_7d),delta(r.avg_ret_30d),pct(r.avg_taker_buy_7d)]))}</section>
      <section><h2>Tương quan lợi suất · 30 ngày</h2>${note("Giá trị gần +1 biểu thị hai ngành thường biến động cùng chiều. Dấu — là thiếu dữ liệu.")}
      ${table(["Ngành",...names.map(esc)],names.map(a=>[esc(a),...names.map(b=>{
        const cell=d.matrix.find(c=>c.sector_a===a&&c.sector_b===b)
        const v=cell?.corr
        return v==null?"—":`<span class="heat" title="${fmt(cell.pairs,0)} cặp ngày" style="background:color-mix(in srgb,var(${v<0?'--red':'--accent'}) ${Math.round(Math.abs(v)*33)}%,transparent)">${fmt(v)}</span>`
      })]))}</section>`
  }

  function fundamentals(){
    if(!snapshot)return note("Chưa có snapshot DefiLlama.")
    const rows=d.defi.filter(r=>r.day===snapshot&&(!defiSector||r.sector===defiSector)).sort(by(defiMetric))
    const keys={tvl:"TVL",fees:"Phí 30N",revenue:"Doanh thu 30N"}
    const leaders=rows.filter(r=>r[defiMetric]!=null).slice(0,5)
    const max=Math.max(1,...leaders.map(r=>Math.abs(r[defiMetric])))
    const dist=leaders.map(r=>`<div class="hbar defi-bar">${asset(r.symbol)}
      <span class="track"><i style="width:${100*Math.abs(r[defiMetric])/max}%"></i></span>${usd(r[defiMetric])}</div>`).join("")
    const metric=(key,title)=>{
      const values=rows.filter(r=>r[key]!=null)
      return card(title,values.length?usd(values.reduce((a,b)=>a+b[key],0)):"—",`USD · ${values.length}/${rows.length} mã có số liệu`)
    }
    return `<div class="row"><b>DefiLlama · USD</b><div class="line">${select("defiSector","Ngành",sectors,defiSector,"Tất cả ngành")}${select("snapshot","Ngày snapshot",[...new Set(d.defi.map(r=>r.day))],snapshot)}</div></div>`+
      metrics(metric("tvl","TVL theo mã"),metric("fees","Phí 30 ngày"),metric("revenue","Doanh thu 30 ngày"))+
      `<section><div class="row"><h2>Nhóm dẫn đầu · USD</h2>
      <select data-control="defiMetric" aria-label="Chỉ số DeFi">${Object.entries(keys).map(([k,name])=>`<option value="${k}" ${defiMetric===k?"selected":""}>${name}</option>`).join("")}</select></div>
      ${dist||note("Chưa có số liệu cho chỉ số này.")}</section>
      <section><h2>Chỉ số giao thức</h2>${note("Snapshot độc lập với ngày tính điểm. Tổng theo mã có thể chồng lấn giao thức. Dấu — là thiếu dữ liệu, không quy về 0.")}
      ${table(["Mã","Ngành","TVL","Phí 30N","Doanh thu 30N","Trạng thái TVL"],rows.map(r=>[asset(r.symbol),esc(r.sector),usd(r.tvl),usd(r.fees),usd(r.revenue),esc(r.tvl_status)]))}</section>`
  }

  function radar(){
    return `<section><div class="row"><h2>Cảnh báo nến 5 phút</h2>${badge(d.alerts?"Serving · tải lại để cập nhật":"Chưa kết nối luồng 5 phút","warn")}</div>
      ${d.alerts?.length?table(["Mã","Nến UTC","Tín hiệu","Mức độ","Giá","RVOL"],d.alerts.map(r=>[esc(r.symbol),stamp(r.bar_ts),esc(r.alert_type),esc(r.severity),price(r.close_price),fmt(r.rvol_vs_7d)])):
        note(d.alerts?"Chưa ghi nhận cảnh báo.":"Chỉ có đường cơ sở từ dữ liệu giờ. Chưa thể kết luận về bất thường 5 phút.")}</section>
      <section><h2>Đường cơ sở 7 ngày · ${d.baseline.filter(r=>r.status==="READY").length} mã sẵn sàng</h2>
      ${table(["Mã","Nến giờ cuối UTC","Số nến / 168","Mua chủ động","Trạng thái"],d.baseline.map(r=>[asset(r.symbol),stamp(r.last_hour),fmt(r.bars,0),pct(r.buy),badge(r.status,r.status==="READY"?"ok":"warn")]))}</section>`
  }

  function timeline(dates){
    if(!dates.length)return note("Chưa có ngày nhận snapshot.")
    const days=Math.min(31,diff(dates[0],dates.at(-1))+1)
    const present=new Set(dates)
    const labels=Array.from({length:days},(_,i)=>new Date(Date.parse(dates[0])-(days-i-1)*86400000).toISOString().slice(0,10))
    const cells=labels.map(x=>present.has(x)?
      `<button data-day="${x}" aria-label="Xem DeFi ngày ${day(x)}" title="${day(x)}">${x.slice(-2)}</button>`:
      `<span title="Thiếu ngày ${day(x)}">${x.slice(-2)}</span>`)
    return `<div class="row"><h2>Lịch nhận snapshot DeFi</h2>
      ${badge(labels.filter(x=>present.has(x)).length+" / "+days+" ngày có dữ liệu")}</div>
      <p class="note">${day(labels[0])} – ${day(dates[0])} UTC · Chọn ô xanh để xem dữ liệu của ngày đó. Ô gạch nối là ngày thiếu.</p>
      <div class="calendar">${cells.join("")}</div>`
  }

  let qualityFilter="Tất cả", qualitySymbol=""
  function coverage(){
    const latest=new Map(d.defi.filter(f=>f.day===lastDefi).map(f=>[f.symbol,f]))
    const flow=d.flow||[], lastHour=Math.max(...flow.map(b=>Date.parse(b.bar_ts)))
    const hourly=new Map(symbols.map(s=>[s,0]))
    for(const r of flow){
      if(hourly.has(r.symbol)&&!r.is_missing&&r.net!=null&&Date.parse(r.bar_ts)>lastHour-168*3600000)
        hourly.set(r.symbol,hourly.get(r.symbol)+1)
    }
    const now=new Date(), utc=now.toISOString().slice(0,10)
    const lag=(n,unit)=>n>0?badge("Chậm "+n+" "+unit,"warn"):n<0?badge("Kiểm tra mốc UTC","warn"):badge("Đủ mốc")
    const checks=symbols.map(s=>{
      const rows=Array.from({length:period},(_,i)=>bar(s,i))
      const a=active.get(s), f=latest.get(s)
      const statuses=[f?.tvl_status,f?.fees_30d_status,f?.revenue_30d_status]
      const gaps=flow.length?168-hourly.get(s):null
      const issues=checkBars(rows)
      const flags=[]
      if(issues.invalid||issues.missing)flags.push("Nến ngày")
      if(gaps>0)flags.push("Thiếu giờ")
      if(issues.unpaired)flags.push("Thiếu OKX")
      if(issues.spreads)flags.push("Lệch > 1%")
      if(statuses.some(v=>v!=="ok"&&v!=="not_configured"))flags.push("DeFi thiếu")
      if(statuses.includes("not_configured"))flags.push("Chưa cấu hình")
      if(a.freshness==="STALE")flags.push("DeFi cũ")
      return {s,a,statuses,gaps,flags,...issues}
    })
    const filters=["Tất cả",...new Set(checks.flatMap(c=>c.flags))]
    const visible=checks.filter(c=>(qualityFilter==="Tất cả"||c.flags.includes(qualityFilter))&&(!qualitySymbol||c.s===qualitySymbol))
      .sort((a,b)=>b.spreads-a.spreads||b.invalid-a.invalid||b.missing-a.missing||b.unpaired-a.unpaired||a.s.localeCompare(b.s))
    const expected=symbols.length*period
    const valid=expected-total(checks,"missing")-total(checks,"invalid")
    const paired=total(checks,"paired")
    const count=n=>n==null?"—":n?badge(n,"warn"):"0"
    const reason=v=>v==="ok"?"Đủ":v==="not_configured"?"Chưa cấu hình":badge(({partial:"Một phần",source_unavailable:"Lỗi nguồn",unavailable:"Thiếu"})[v]||v||"Không có dòng","warn")
    return `<section><div class="row"><h2>Mốc dữ liệu gần nhất</h2><small>Kiểm tra lúc ${stamp(now.toISOString())} UTC</small></div>
      ${table(["Nguồn","Mốc UTC","So với kỳ đã đóng"],[
        ["Binance · ngày",day(end),lag(diff(utc,end)-1,"ngày")],
        ["Orderflow · giờ mở nến",flow.length?stamp(new Date(lastHour).toISOString()):"—",flow.length?lag(Math.floor(now.getTime()/3600000)-1-lastHour/3600000,"giờ"):"Chưa kết nối"],
        ["DeFi · snapshot",day(lastDefi),lastDefi?lag(Math.max(0,diff(utc,lastDefi)-1),"ngày"):"Chưa có snapshot"]
      ])}
      ${note("Mốc chung có thể vẫn đủ khi một mã bị thiếu. DeFi cần tối thiểu snapshot hôm qua. Mốc nến không thay thế watermark.")}
      </section>
      <section class="audit"><div class="row"><h2>Độ phủ theo mã</h2>${periods()}</div>
      ${note(`${symbols.length} mã hiện tại · ${day(dateBack(period-1))} – ${day(end)} UTC. Độ phủ tính cả ngày trước khi mã mới niêm yết, nếu có.`)}
      ${metrics(card("Nến ngày hợp lệ",pct(valid/expected),fmt(valid,0)+" / "+fmt(expected,0)+" nến"),
        card("Có giá đối chiếu OKX",fmt(paired,0),fmt(total(checks,"unpaired"),0)+" giá Binance thiếu đối chiếu"),
        card("Lệch trên 1%",fmt(total(checks,"spreads"),0),"Trong "+fmt(paired,0)+" cặp cùng ngày"))}
      <div class="row"><div class="line">${select("qualityFilter","Nhóm cần kiểm tra",filters,qualityFilter)}
        ${select("qualitySymbol","Lọc theo mã",symbols,qualitySymbol,"Tất cả mã")}</div>
        <small>${visible.length} / ${symbols.length} mã · Bộ lọc áp dụng cho bảng</small></div>
      ${table(["Mã","Thiếu ngày","Lỗi OHLCV","Thiếu OKX","Lệch > 1%","Thiếu giờ / 168","DeFi cho điểm","TVL","Phí 30N","Doanh thu 30N"],visible.map(c=>[
        asset(c.s),count(c.missing),count(c.invalid),count(c.unpaired),count(c.spreads),count(c.gaps),
        c.a.freshness==="NOT_APPLICABLE"?"Không áp dụng":badge(day(c.a.snapshot)+(c.a.freshness==="STALE"?" · Cũ":""),c.a.freshness==="STALE"?"warn":""),
        ...c.statuses.map(reason)]))}
      ${note(`Thiếu giờ tính trên 168 giờ gần nhất của Orderflow. TVL, phí và doanh thu theo snapshot ${day(lastDefi)}. Cột DeFi cho điểm chỉ dùng dữ liệu khả dụng khi chốt Screener.`)}
      </section>`
  }

  function health(){
    const dates=d.snapshot_days.map(r=>r.day)
    const gaps=dates.slice(1).map((day,i)=>[day,dates[i],diff(dates[i],day)-1]).filter(r=>r[2]>0)
    return coverage()+'<h2 class="history-title">Toàn bộ lịch sử</h2>'+metrics(card("Đối soát OKX",fmt(q.compared,0),`Trên ${fmt(q.candles,0)} nến Binance`),
      card("Chênh giá trên 1%",fmt(q.anomalies,0),day(q.first_day)+" – "+day(end)),
      card("Ngày thiếu snapshot",dates.length?gaps.reduce((s,r)=>s+r[2],0):"—",dates.length?day(dates.at(-1))+" – "+day(lastDefi):"Chưa có dữ liệu"))+
      `<section><h2>Watermark và trạng thái pipeline</h2>
      ${d.ops?.length?table(["Dataset","Mã","Watermark UTC","Run","Công bố UTC"],d.ops.map(r=>[esc(r.dataset),esc(r.symbol),stamp(r.watermark_utc),esc(r.run_status),stamp(r.published_at)])):
        note("Chưa có view Serving cho trạng thái vận hành. Ngày nến cuối không thay thế watermark.")}
      </section><section>${timeline(dates)}${gaps.length?table(["Snapshot trước","Snapshot sau","Số ngày thiếu"],gaps.map(([a,b,n])=>[day(a),day(b),n])):""}</section>
      <section><h2>Binance và OKX · tối đa 100 chênh lệch gần nhất</h2>
      ${table(["Tài sản","Ngày UTC","Binance · USDT","OKX · USDT","Lệch tuyệt đối"],d.exceptions.map(r=>[esc(r.symbol),day(r.day),price(r.close),price(r.okx_close),pct(r.spread)]))}</section>`
  }

  function chart(box,peers){
    const width=box.clientWidth
    if(width<120)return
    const span=peers?period+1:period
    if(peers?.some(s=>closeAt(s,period)==null||closeAt(s,0)==null)){
      box.textContent="Thiếu giá đóng cửa ở đầu hoặc cuối kỳ. Hãy chọn kỳ ngắn hơn hoặc đổi mã."
      return
    }
    const series=[]
    for(let i=span-1;i>=0;i--){
      if(peers){
        const values=peers.map(s=>closeAt(s,i)==null?null:closeAt(s,i)/closeAt(s,period)-1)
        if(values.every(Number.isFinite))series.push({day:dateBack(i),value:values[0],values})
      }else{
        const b=bar(symbol,i)
        if(b?.close!=null)series.push({...b,value:b.close})
      }
    }
    if(!series.length){box.textContent="Chưa có nến."; return}
    const min=Math.min(...series.map(b=>peers?Math.min(...b.values):candles?b.low:b.close))
    const max=Math.max(...series.map(b=>peers?Math.max(...b.values):candles?b.high:b.close))
    const peak=peers?1:Math.max(...series.map(b=>b.volume),1)
    const right=width-(!peers&&max<.01?84:67)
    const step=right/span, x=b=>right-step*(diff(end,b.day)+.5)
    const y=n=>max===min?113:15+(max-n)/(max-min)*(peers?246:195)
    const line=idx=>series.map((b,i)=>(i&&diff(b.day,series[i-1].day)===1?"L":"M")+x(b)+" "+y(peers?b.values[idx]:b.value)).join(" ")
    const path=line(0)
    const ticks=right<240?2:right<340?3:4
    const grid=Array.from({length:max===min?1:5},(_,i)=>{
      const v=max-(max-min)*i/4
      return `<path d="M0 ${y(v)}H${right}" stroke="var(--border)" stroke-dasharray="3 4"/><text x="${width}" y="${y(v)+4}" text-anchor="end">${peers?pct(v):price(v)}</text>`
    }).join("")
    const dates=Array.from({length:ticks+1},(_,i)=>{
      const t=Math.round((span-1)*i/ticks)
      const mark=new Date(Date.parse(end)-(span-1-t)*86400000).toISOString()
      return `<text x="${step*(t+.5)}" y="299" text-anchor="${!i?'start':i===ticks?'end':'middle'}">${day(mark).slice(0,5)}</text>`
    }).join("")
    const bars=peers?"":series.map(b=>{
      const color=b.close>=b.open?"var(--green)":"var(--red)"
      const w=Math.max(1,Math.min(21,step*.68))
      return `<g stroke="${color}"><path d="M${x(b)} 275V${275-b.volume/peak*43}" opacity=".53" stroke-width="${w}"/>
      ${candles?`<path d="M${x(b)} ${y(b.high)}V${y(b.low)}"/><path stroke-width="${w}" d="M${x(b)} ${y(b.open)}V${b.open===b.close?y(b.open)+1:y(b.close)}"/>`:""}</g>`
    }).join("")
    const final=series.at(-1)
    box.innerHTML=`<svg width="100%" height="306" aria-hidden="true">
      <defs><linearGradient id="fill" x2="0" y2="1"><stop stop-color="var(--accent)" stop-opacity=".23"/><stop offset="1" stop-color="var(--accent)" stop-opacity=".01"/></linearGradient></defs>
      ${grid}${dates}${bars}
      ${peers?`<path d="M0 ${y(0)}H${right}" stroke="var(--mute)" stroke-dasharray="3 4"/>
        ${peers.slice(1).map((_,i)=>`<path class="comparison" d="${line(i+1)}" fill="none" stroke="${inks[i+1]}" stroke-width="2.2" stroke-linejoin="round" stroke-dasharray="${["6 3","2 2","10 3 2 3","12 4"][i]}"/>
        <circle cx="${x(final)}" cy="${y(final.values[i+1])}" r="4" fill="${inks[i+1]}"/>`).join("")}`:
        `<text x="${width}" text-anchor="end" y="270">GD USDT</text>`}
      ${candles&&!peers?"":`${!peers&&series.length===period?`<path d="${path} L${x(final)} 223H${x(series[0])}Z" fill="url(#fill)"/>`:""}
      <path d="${path}" fill="none" stroke="var(--accent)" stroke-width="2.6" stroke-linejoin="round"/>
      <circle cx="${x(final)}" cy="${y(final.value)}" r="4" fill="var(--accent)"/>`}
      <g class="cursor" visibility="hidden"><path d="M0 0V275" stroke="var(--mute)" stroke-dasharray="3 3"/><circle r="4" fill="var(--accent)"/></g></svg>
      <div class="tip" role="status" hidden></div>`
    const tip=box.querySelector(".tip"), guide=box.querySelector(".cursor")
    let index=series.length-1
    function inspect(i){
      index=i
      const b=series[i]
      guide.setAttribute("transform","translate("+x(b)+",0)")
      guide.setAttribute("visibility","visible")
      guide.lastChild.setAttribute("cy",y(b.value))
      tip.hidden=false
      tip.innerHTML=peers?`<b>${day(b.day)} · UTC</b><br>${peers.map((s,j)=>esc(s)+" "+delta(b.values[j])).join("<br>")}`:`<b>${day(b.day)} · UTC</b><br>Mở ${price(b.open)}<br>Cao ${price(b.high)}<br>Thấp ${price(b.low)}<br>Đóng ${price(b.close)}<br>GD ${usd(b.volume)} USDT`
      tip.style.left=Math.max(0,Math.min(width-tip.offsetWidth,x(b)<width/2?x(b)+12:x(b)-tip.offsetWidth-12))+"px"
    }
    box.onpointermove=box.onpointerdown=e=>{
      const pos=e.clientX-box.getBoundingClientRect().left
      inspect(series.reduce((best,b,i)=>Math.abs(x(b)-pos)<Math.abs(x(series[best])-pos)?i:best,0))
    }
    box.onpointerleave=box.onblur=()=>{tip.hidden=true;guide.setAttribute("visibility","hidden")}
    box.onkeydown=e=>{
      if(e.key==="Escape")box.onblur()
      if(e.key==="ArrowRight"||e.key==="ArrowLeft"){
        e.preventDefault()
        inspect(Math.max(0,Math.min(index+(e.key==="ArrowLeft"?-1:1),series.length-1)))
      }
    }
  }

  let hours=24, currency="BTC", expiry=""
  const total=(rows,key)=>rows.length && rows.every(r=>Number.isFinite(r?.[key]))
    ? rows.reduce((n,r)=>n+r[key],0) : null
  const compact=n=>n==null?"—":(n<0?"−":"")+usd(Math.abs(n))
  const splitBar=(a,b,max)=>a==null||b==null?"—":`<span class="splitbar" aria-hidden="true"><i style="width:${100*a/(max||1)}%"></i><i style="width:${100*b/(max||1)}%"></i></span>`

  let hourLabels
  function orderflow(){
    const flow=d.flow||[]
    if(!flow.length)return note("Chưa có feature_orderflow_1h trong bản dữ liệu này.")
    const latest=Math.max(...flow.map(r=>Date.parse(r.bar_ts)))
    const index=new Map(flow.filter(r=>r.symbol===symbol&&!r.is_missing).map(r=>[Date.parse(r.bar_ts),r]))
    const slots=Array.from({length:hours},(_,i)=>latest-(hours-i-1)*3600000)
    const rows=slots.map(t=>index.get(t))
    const volume=total(rows,"volume"), sell=total(rows,"sell"), net=total(rows,"net"), trades=total(rows,"trades")
    const missing=rows.filter(r=>r?.net==null).length
    const peak=Math.max(...rows.map(r=>Math.abs(r?.net??0)))
    const time=i=>stamp(new Date(slots[i]).toISOString())
    hourLabels=rows.map((r,i)=>`${time(i)} UTC · Ròng ${fmt(r?.net)} USDT · Z-score ${fmt(r?.z)}`)
    const bars=rows.map(r=>{
      const v=r?.net, height=50*Math.abs(v??0)/(peak||1)
      return `<span><i style="bottom:${50-(v<0?height:0)}%;height:${height}%;background:var(--${v<0?"red":"green"})"></i>${v==null?"×":""}</span>`
    }).join("")
    const sessions=["Asia","Europe","US"].map(name=>{
      const group=rows.filter(r=>r?.session_name===name)
      const v=total(group,"volume"), s=total(group,"sell"), buy=v!=null&&s!=null?v-s:null
      return [name,fmt(group.length,0),splitBar(buy,s,v),compact(buy),compact(s),pct(v>0&&buy!=null?buy/v:null),compact(total(group,"net"))]
    })
    return `<div class="row"><div class="line">${select("symbol","Tài sản",symbols,symbol)}<small>${time(0)} – ${time(hours-1)} UTC · giờ mở nến</small></div>
      <div class="period">${[24,72,168].map(n=>`<button data-hours="${n}" aria-pressed="${n===hours}">${n===168?"7 ngày":n+" giờ"}</button>`).join("")}</div></div>
      ${missing?note(`Thiếu dòng tiền của ${missing} giờ (×). Tổng kỳ cần đủ số liệu. Bảng phiên chỉ tính các giờ có dữ liệu.`):""}
      ${metrics(card("Dòng tiền ròng",compact(net),"Taker mua − bán · USDT"),
        card("Tỷ trọng mua chủ động",pct(volume>0&&sell!=null?1-sell/volume:null),"Theo giá trị giao dịch"),
        card("Giá trị TB / giao dịch",fmt(trades>0&&volume!=null?volume/trades:null),fmt(trades,0)+" giao dịch · USDT"))}
      <section class="flow"><div class="row"><h2>${esc(symbol)} / USDT · Dòng tiền theo giờ</h2><div class="line"><b class="up">▲ Mua ròng</b><b class="down">▼ Bán ròng</b></div></div>
      <output class="reading"></output>
      <div class="flow-chart"><small>${compact(peak)}</small><small>0</small><small>${compact(-peak)}</small>
      <div class="hourly" tabindex="0" role="slider" aria-label="Xem dòng tiền theo giờ UTC" aria-valuemin="1" aria-valuemax="${hours}" aria-valuenow="${hours}">${bars}</div></div>
      <div class="row"><small>${time(0)}</small><small>${time(hours-1)}</small></div>
      </section>
      <section class="flow"><div class="row"><h2>Phân bổ theo phiên</h2><small>Giá trị theo USDT · giờ UTC có dữ liệu</small></div>
      ${table(["Phiên","Số giờ","Tỷ trọng mua / bán","Mua","Bán","% mua","Ròng"],sessions)}
      <details><summary>Chi tiết từng nến 1 giờ</summary>${table(["Giờ UTC","Ròng (USDT)","Giá trị (USDT)","Giao dịch","Z-score 24h"],rows.map((r,i)=>[time(i),fmt(r?.net),fmt(r?.volume),fmt(r?.trades,0),fmt(r?.z)]).reverse())}</details></section>`
  }

  function inspectFlow(box){
    let i=hours-1
    function show(next){
      box.children[i].classList.remove("picked")
      i=Math.max(0,Math.min(hours-1,next))
      box.children[i].classList.add("picked")
      const label=hourLabels[i]
      $(".reading").textContent=label
      box.setAttribute("aria-valuenow",i+1)
      box.setAttribute("aria-valuetext",label)
    }
    box.onpointermove=box.onpointerdown=e=>{
      const rect=box.getBoundingClientRect()
      show(Math.floor((e.clientX-rect.left)*hours/rect.width))
    }
    box.onkeydown=e=>{
      const next={ArrowLeft:i-1,ArrowRight:i+1,Home:0,End:hours-1}[e.key]
      if(next!=null){e.preventDefault();show(next)}
    }
    show(i)
  }

  function optionsPage(){
    const chain=(d.options||[]).filter(r=>r.currency===currency)
    const picker=select("currency","Tài sản quyền chọn",["BTC","ETH"],currency)
    if(!chain.length)return picker+note(d.preview?"Chưa chụp quyền chọn. Tạo bản xem thử bằng python -m dashboard.preview --options.":"Chưa có chuỗi quyền chọn trong Serving.")
    const oi=(rows,side)=>total(rows.filter(r=>r.side===side),"oi")
    const ratio=(put,call)=>put!=null&&call>0?put/call:null
    const dates=[...new Set(chain.map(r=>r.expiry))].sort()
    if(!dates.includes(expiry))expiry=dates[0]
    const terms=dates.map(date=>{
      const rows=chain.filter(r=>r.expiry===date)
      const call=oi(rows,"C"), put=oi(rows,"P")
      const ref=rows.find(r=>r.underlying>0)?.underlying
      const strikes=[...new Set(rows.map(r=>r.strike))].sort((a,b)=>a-b)
      const atm=ref?strikes.reduce((a,b)=>Math.abs(a-ref)<=Math.abs(b-ref)?a:b):null
      const ivs=rows.filter(r=>r.strike===atm)
      const sum=total(ivs,"iv")
      return {date,rows,call,put,ref,atm,strikes,pc:ratio(put,call),iv:ivs.length===2&&sum!=null?sum/2:null}
    })
    const selected=terms.find(t=>t.date===expiry)
    const call=oi(chain,"C"),put=oi(chain,"P"),pc=ratio(put,call)
    const largest=Math.max(...terms.map(t=>total(t.rows,"oi")??0))
    const maxPC=Math.max(1,...terms.map(t=>t.pc??0)), maxIV=Math.max(1,...terms.map(t=>t.iv??0))
    const meter=(v,max,unit)=>v==null?"—":`<span class="reading-bar"><span class="track"><i style="width:${100*v/max}%"></i>${unit==="×"?`<b style="left:${100/max}%"></b>`:""}</span>${fmt(v)}${unit}</span>`
    const legs=selected.strikes.map(strike=>{
      const pair=selected.rows.filter(r=>r.strike===strike)
      return {strike,c:pair.find(r=>r.side==="C"),p:pair.find(r=>r.side==="P"),sum:total(pair,"oi")}
    })
    const maxStrike=Math.max(...legs.map(l=>l.sum??0))
    const when=new Date(Math.max(...chain.map(r=>Date.parse(r.as_of)))).toISOString()
    return `<div class="row"><div class="line">${picker}${badge("OI trễ 8 giờ","warn")}<small>Ảnh chụp · ${stamp(when)} UTC</small></div>
      <small>${fmt(chain.length,0)} hợp đồng niêm yết · ${dates.length} kỳ hạn</small></div>
      ${metrics(card("Tổng vị thế mở · "+currency,fmt(total(chain,"oi")),"Tất cả kỳ hạn"),
        card("Put / Call theo OI",pc==null?"—":fmt(pc)+"×",`${fmt(put)} Put / ${fmt(call)} Call`),
        card("IV ATM · "+day(expiry),selected.iv==null?"—":fmt(selected.iv)+"%","Strike "+fmt(selected.atm,0)+" USD"))}
      <section class="chain"><div class="row"><h2>Cấu trúc theo ngày đáo hạn</h2><div class="line">${mark("","Call")}${mark("puts","Put")}<small>OI theo ${currency}</small></div></div>
      ${note("Chọn ngày để xem từng strike bên dưới. Vạch trên thanh Put / Call đánh dấu 1×. IV tại giá thực hiện gần giá cơ sở nhất là trung bình mark IV của Call và Put.")}
      ${table(["Đáo hạn","Phân bổ OI","Call","Put","Put / Call","IV ATM"],terms.map(t=>[
        `<button data-expiry="${esc(t.date)}" aria-pressed="${t===selected}">${day(t.date)}</button>`,
        splitBar(t.call,t.put,largest),fmt(t.call),fmt(t.put),meter(t.pc,maxPC,"×"),meter(t.iv,maxIV,"%")]))}</section>
      <section class="chain strikes"><div class="row"><h2>Chuỗi quyền chọn · ${currency}</h2><div class="line"><small>Giá cơ sở ${fmt(selected.ref)} USD</small>${select("expiry","Ngày đáo hạn",dates,expiry)}</div></div>
      ${table(["Strike (USD)","Phân bổ OI","Call OI","Put OI","Call IV (%)","Put IV (%)"],legs.map(({strike,c,p})=>[
        fmt(strike,Number.isInteger(strike)?0:2)+(strike===selected.atm?" "+badge("ATM"):""),splitBar(c?.oi,p?.oi,maxStrike),fmt(c?.oi),fmt(p?.oi),fmt(c?.iv),fmt(p?.iv)]))}
      </section>`
  }

  function render(){
    const hint=$("details")?.open
    observer?.disconnect()
    root.style.colorScheme=dark?"dark":"light"
    const body=[market,market,screener,industries,fundamentals,radar,health,orderflow,optionsPage,comparison][page]()
    const lag=diff(new Date().toISOString().slice(0,10),end)
    root.innerHTML=`<header class="row"><div class="line brand"><svg width="34" height="34" viewBox="0 0 34 34" aria-hidden="true"><rect width="34" height="34" rx="10" fill="#265deb"/><path d="M6 23 11 12H15L10 23ZM13 23 20 8H24L17 23Z" fill="white"/><path d="M20 23 24 14H28L24 23Z" fill="#8affd3"/></svg>Quantamental</div>
      <div class="line">${badge(d.preview?(page===8?"Bản xem thử · Deribit":"Bản xem thử · Gold local"):"PostgreSQL · Serving")}<small>${symbols.length} mã · ${sectors.length} ngành</small>
        <button class="toggle" data-theme aria-label="Đổi giao diện" aria-pressed="${dark}">${dark?"Nền sáng":"Nền tối"}</button></div></header>
      <nav aria-label="Phân tích">${[0,1,9,2,3,4,7,8,5,6].map(i=>`<button data-page="${i}" aria-pressed="${i===page}">${pages[i]}</button>`).join("")}</nav>
      <div class="row heading"><h1>${["Tổng quan thị trường","Chi tiết tài sản","Bộ lọc định lượng","Phân tích ngành","Chỉ số DeFi","Radar 5 phút","Chất lượng dữ liệu","Orderflow · Binance Spot","Quyền chọn · Deribit","So sánh định lượng"][page]}</h1>
      ${page===7?"<small>Nến 1 giờ · Đơn vị USDT</small>":page===8?"<small>Quyền chọn BTC & ETH · Giá thực hiện theo USD</small>":`<small>Giá đóng cửa · ${day(end)} UTC ${lag>1?badge("Dữ liệu cũ","warn"):""}</small>`}</div>${body}`
    if(hint&&$("details"))$("details").open=true
    if($(".hourly"))inspectFlow($(".hourly"))
    const atmRow=$(".strikes .badge")?.closest("tr")
    if(atmRow){
      const scroller=$(".strikes .scroll")
      scroller.scrollTop=atmRow.getBoundingClientRect().top-scroller.getBoundingClientRect().top-scroller.clientHeight/2
    }
    const box=$(".plot")
    if(box){
      let width=box.clientWidth
      const peers=page===9?basket:compare?[symbol,compare]:null
      chart(box,peers)
      observer=new ResizeObserver(()=>{
        if(box.clientWidth!==width){width=box.clientWidth;chart(box,peers)}
      })
      observer.observe(box)
    }
  }
  root.onclick=e=>{
    const btn=e.target.closest("button")
    if(!btn)return
    const a=btn.dataset
    if(a.page!=null)page=Number(a.page)
    if(a.pair!=null){basket=[symbol,compare];page=9}
    if(a.remove!=null&&basket.length>2)basket.splice(Number(a.remove),1)
    if(a.sector){page=2;sector=a.sector;search=status=""}
    if(a.reset!=null){sector=status=search="";sort="sector";reverse=false}
    if(a.sort){reverse=sort===a.sort?!reverse:false;sort=a.sort}
    if(a.window)mapWindow=a.window
    if(a.day){page=4;snapshot=a.day;defiSector=""}
    if(a.period){period=Number(a.period);qualityFilter="Tất cả"}
    if(a.hours)hours=Number(a.hours)
    if(a.expiry)expiry=a.expiry
    if(a.symbol)symbol=a.symbol
    if(a.asset&&active.has(a.asset)){symbol=a.asset;page=1;candles=true;compare=""}
    if(symbol===compare)compare=""
    if(a.switch!=null){candles=!candles&&compare==="";compare=""}
    if(a.theme!=null){
      dark=!dark
      try{localStorage.setItem("quantamental.theme",dark?"dark":"light")}catch{/* Session only. */}
    }
    render()
    if(a.remove!=null)$('[data-control="add"]')?.focus({preventScroll:true})
    else if(a.pair!=null||a.asset||a.sector||a.day||btn.closest(".source"))root.scrollIntoView({block:"start"})
    else if(a.window)$(".map [aria-pressed=true]")?.focus({preventScroll:true})
    else if(a.sort)$("[aria-sort] button")?.focus({preventScroll:true})
    else if(a.page!=null)$("nav [aria-pressed=true]")?.focus({preventScroll:true})
    else if(a.expiry){$(".strikes").scrollIntoView({block:"start"});$('[data-control="expiry"]').focus({preventScroll:true})}
    else if(a.period||a.hours)$(".period [aria-pressed=true]")?.focus({preventScroll:true})
    else if(a.switch!=null)$("[data-switch]")?.focus({preventScroll:true})
    else if(a.theme!=null)$("[data-theme]")?.focus({preventScroll:true})
    else if(a.symbol)$(".ticker[aria-pressed=true]")?.focus({preventScroll:true})
  }
  root.onchange=e=>{
    const key=e.target.dataset.control,v=e.target.value
    if(!key)return
    if(key==="add"&&basket.length<5&&active.has(v)&&!basket.includes(v))basket.push(v)
    if(/^pick[0-4]$/.test(key)&&active.has(v)&&!basket.includes(v))basket[Number(key.at(-1))]=v
    if(key==="symbol"){symbol=v;if(compare===v)compare=""}
    if(key==="qualityFilter")qualityFilter=v
    if(key==="qualitySymbol")qualitySymbol=v
    if(key==="currency")currency=v
    if(key==="expiry")expiry=v
    if(key==="compare"){compare=v;candles=false}
    if(key==="defiSector")defiSector=v
    if(key==="defiMetric")defiMetric=v
    if(key==="order")order=v
    if(key==="status")status=v
    if(key==="sector")sector=v
    if(key==="snapshot")snapshot=v
    render()
    const focus=key==="add"?"pick"+(basket.length-1):key
    $('[data-control="'+focus+'"]')?.focus({preventScroll:true})
  }
  root.oninput=e=>{
    if(e.target.type!=="search")return
    search=e.target.value
    const caret=e.target.selectionStart
    render()
    $("input").focus({preventScroll:true})
    $("input").setSelectionRange(caret,caret)
  }
  render()
  return ()=>{observer?.disconnect();root.onclick=root.onchange=root.oninput=null}
}

// Daily Binance Spot closes in UTC order. A missing close breaks both adjacent returns.
export function priceStats(closes){
  const returns=closes.slice(1).map((v,i)=>v>0&&closes[i]>0?v/closes[i]-1:null)
  const samples=returns.filter(Number.isFinite)
  const n=samples.length
  const mean=n?samples.reduce((a,b)=>a+b,0)/n:0
  const volatility=n>1?Math.sqrt(samples.reduce((s,v)=>s+(v-mean)**2,0)/(n-1)):null
  let high=0, drawdown=0
  for(const close of closes){
    if(!(close>0))return {returns,n,volatility,drawdown:null}
    high=Math.max(high,close)
    drawdown=Math.min(drawdown,close/high-1)
  }
  return {returns,n,volatility,drawdown}
}

export function correlate(a,b){
  const pairs=a.map((x,i)=>[x,b[i]]).filter(([x,y])=>Number.isFinite(x)&&Number.isFinite(y))
  const n=pairs.length
  if(n<3)return {n,r:null}
  const mx=pairs.reduce((s,[x])=>s+x,0)/n, my=pairs.reduce((s,[,y])=>s+y,0)/n
  let xx=0, yy=0, xy=0
  for(const [x,y] of pairs){
    xx+=(x-mx)**2
    yy+=(y-my)**2
    xy+=(x-mx)*(y-my)
  }
  const r=Math.min(xx,yy)>n*Number.EPSILON**2?Math.max(-1,Math.min(1,xy/Math.sqrt(xx*yy))):null
  return {n,r}
}

export function checkBars(rows){
  const result={missing:0,invalid:0,paired:0,unpaired:0,spreads:0}
  for(const b of rows){
    if(!b){result.missing++;continue}
    const {open,high,low,close,volume,okx}=b
    if(![open,high,low,close].every(v=>Number.isFinite(v)&&v>0)||
       low>Math.min(open,close)||high<Math.max(open,close)||!Number.isFinite(volume)||volume<0)
      result.invalid++
    if(!(close>0))continue
    if(!(okx>0)){result.unpaired++;continue}
    result.paired++
    if(Math.abs(close-okx)/close>0.01+Number.EPSILON)result.spreads++
  }
  return result
}
