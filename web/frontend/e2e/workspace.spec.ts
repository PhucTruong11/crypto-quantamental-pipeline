import {test,expect} from '@playwright/test'

test('hover navigation switches and dismisses menus, touch still uses taps',async({page},info)=>{
  await page.goto('/#health')
  const nav=page.getByRole('navigation',{name:'Điều hướng chính'})
  const menu=page.getByRole('menu')
  if(info.project.name==='mobile'){
    await expect(menu).toBeHidden()
    await page.getByRole('button',{name:'Mở điều hướng'}).tap()
    await menu.getByText('Luồng dữ liệu').tap()
    await expect(page).toHaveURL(/#pipeline$/)
    await expect(menu).toBeHidden()
    return
  }
  for(const [name,item] of [['Thị trường','Bộ lọc tài sản'],['Phân tích','Phân tích ngành'],['Quant','Động lượng thị trường'],['Hệ thống','Luồng dữ liệu']]){
    await nav.getByRole('button',{name,exact:true}).hover()
    const choice=menu.getByRole('menuitem',{name:item})
    await expect(choice).toBeVisible({timeout:1500})
    await choice.hover()
  }
  await page.getByRole('heading',{level:1}).hover()
  await expect(menu).toBeHidden()
  const system=nav.getByRole('button',{name:'Hệ thống'})
  await system.focus()
  await system.press('ArrowDown')
  await expect(menu).toBeVisible()
  await page.keyboard.press('Escape')
  await expect(system).toBeFocused()
  await system.hover()
  await menu.getByText('Luồng dữ liệu').click()
  await expect(page).toHaveURL(/#pipeline$/)
})

test('dbt lineage can pivot from a price fact to shared downstream models',async({page},info)=>{
  await page.goto('/#pipeline')
  const map=page.locator('.pipe-map')
  await expect(map).toContainText('stg_okx_ohlcv_1d',{timeout:1500})
  await map.getByText('feature_technical_daily',{exact:true}).click()
  await expect(map).toContainText('fact_price_daily')
  await map.getByText('screener_score',{exact:true}).click()
  await expect(map).toContainText('fact_protocol_fundamental')
  await expect(map).toContainText('feature_orderflow_1h')
  await expect(map).toContainText('insight_sector')
  await expect(map).toContainText('composite_score_weighted')
  if(process.env.WEB_SHOTS)await page.screenshot({path:info.outputPath('screener-graph.png'),fullPage:true})
  await map.getByText('feature_orderflow_1h',{exact:true}).click()
  await expect(map).toContainText('dim_time_spine_1h')
  await page.locator('.pipe-track').getByText('Bronze').click()
  await map.getByText('audit',{exact:true}).click()
  await expect(map).toContainText('Watermark')
  await page.locator('.pipe-track').getByText('Kiểm tra').click()
  await expect(map).toContainText('Quarantine')
  await expect(map).not.toContainText('brz_okx_ohlcv_1d')
})

test('system navigation, reduced motion, API errors and optional watermark data',async({page},info)=>{
  await page.goto('/#health')
  await expect(page.locator('.lineage')).toHaveCount(0)
  await expect(page.locator('.system-tabs [aria-current]')).toHaveText('Chất lượng dữ liệu')
  await page.getByRole('button',{name:info.project.name==='desktop'?'Hệ thống':'Mở điều hướng',exact:true}).click()
  await page.getByRole('menuitem',{name:'Hệ thống vận hành'}).click()
  const probe=page.locator('.kpis').getByRole('status')
  await expect(probe).toContainText('Đã kết nối')
  await expect(page.locator('.operations')).toContainText('Gold preview không chứa watermark')
  await page.route('**/api/health',route=>route.fulfill({status:503,json:{status:'fail'}}))
  await page.getByRole('button',{name:'Kiểm tra API'}).click()
  await expect(probe).toContainText('Lỗi phản hồi')
  await page.route('**/api/dashboard*',async route=>{
    const body=await (await route.fetch()).json()
    const base={symbol:'BTC',published_at:null,run_status:'OK',watermark_utc:null}
    await route.fulfill({json:{...body,preview:false,baseline:[],ops:[
      {...base,dataset:'hourly',watermark_utc:'2026-12-23T12:00:00Z'},
      {...base,dataset:'daily',run_status:'FAILED'},
    ]}})
  })
  await page.reload()
  await expect(page.locator('.feed').filter({hasText:'Radar'})).toContainText('Trống')
  await expect(page.locator('.operations tbody')).toContainText('23/12/2026 12:00')
  await page.getByRole('combobox',{name:'Tập dữ liệu'}).selectOption('daily')
  await expect(page.locator('.operations tbody')).toContainText('FAILED')
  await expect(page.locator('.operations tbody')).not.toContainText('23/12/2026 12:00')
  await page.locator('.system-tabs').getByText('Luồng dữ liệu').click()
  await expect(page.locator('.pipe-pause')).toBeHidden()
  await expect(page.locator('.packet').first()).toHaveCSS('animation-name','none')
})

test('system layouts stay within the viewport around desktop and mobile breakpoints',async({page},info)=>{
  for(const width of info.project.name==='mobile'?[320,540,768]:[1024,1162,1351]){
    await page.setViewportSize({width,height:900})
    for(const id of ['operations','pipeline','health']){
      await page.goto('/#'+id)
      await expect(page.locator('.system-tabs a[aria-current]')).toHaveAttribute('href','#'+id)
      await page.evaluate(()=>document.fonts.ready)
      expect.soft(await page.evaluate(()=>document.documentElement.scrollWidth-innerWidth),id+' '+width).toBeLessThanOrEqual(1)
      if(width>1160)expect(await page.locator('nav').boundingBox()).toBeTruthy()
    }
  }
})

test('pipeline animation follows preferences and can be paused without disabling inspection', async({page},info)=>{
  await page.emulateMedia({reducedMotion:'no-preference'})
  await page.goto('/#pipeline')
  const wire=page.locator('.packet').first()
  const state=()=>wire.evaluate(node=>getComputedStyle(node).animationPlayState)
  await expect.poll(state).toBe('running')
  await page.getByRole('button',{name:'Tạm dừng hiệu ứng'}).click()
  await expect.poll(state).toBe('paused')
  await page.getByRole('button',{name:'Phát lại Raw'}).click()
  await expect(page.locator('.pipe-detail')).toContainText('context.json')
  await page.getByRole('button',{name:'OKX · 1D'}).click()
  await page.locator('.pipe-track').getByText('Kiểm tra').click()
  await expect(page.locator('.pipe-detail')).toContainText('confirm = 1')
  await page.getByRole('button',{name:'Tiếp tục hiệu ứng'}).click()
  await expect.poll(state).toBe('running')
  await page.getByRole('button',{name:'Nạp từ API'}).click()
  await expect(page.locator('.pipe-detail')).toContainText('Lookback · 5d')
  if(process.env.WEB_SHOTS)await page.screenshot({path:info.outputPath('animated.png'),fullPage:true})
})

test('source lineage separates preview, stages and missing flow',async({page})=>{
  await page.goto('/#pipeline')
  const diagram=page.locator('.lineage')
  await expect(diagram).toContainText('Preview')
  await diagram.getByRole('button',{name:'DefiLlama',exact:true}).click()
  await expect(diagram.locator('code')).toHaveText('fact_protocol_fundamental')
  await diagram.locator('.pipe-track').getByText('Silver').click()
  await expect(diagram.locator('code')).toHaveText('stg_protocol_fundamental')
  await diagram.getByRole('button',{name:'OKX · 1D',exact:true}).click()
  await expect(diagram.locator('code')).toHaveText('stg_okx_ohlcv_1d')
  await page.route('**/api/dashboard*',async route=>{
    const body=await (await route.fetch()).json()
    delete body.flow
    body.preview=false
    await route.fulfill({json:body})
  })
  await page.reload()
  await expect(diagram).toContainText('Serving')
  await diagram.getByRole('button',{name:'Binance · 1H',exact:true}).click()
  await expect(diagram).toContainText('Thiếu nguồn')
  await page.goto('/#sessions')
  await expect(page.locator('.page')).toContainText('Chưa có dữ liệu dòng lệnh')
})

test('material and shader persist independently of theme, reflection and scrollbars',async({page},info)=>{
  await page.goto('/')
  await page.getByRole('button',{name:'Cài đặt'}).click()
  await page.getByRole('button',{name:'Kính mờ',exact:true}).click()
  await page.getByRole('button',{name:'Mesh Drift'}).click()
  await expect(page.locator('.shader')).toBeVisible()
  await page.getByRole('button',{name:'Kính sọc'}).click()
  await page.getByRole('group',{name:'Phản chiếu'}).getByText('Tắt').click()
  await page.getByRole('group',{name:'Thanh cuộn'}).getByText('Hiện').click()
  await page.keyboard.press('Escape')
  await page.reload()
  await expect(page.locator('html')).toHaveAttribute('data-material','frost')
  await expect(page.locator('html')).toHaveAttribute('data-shader','fluted')
  await expect(page.locator('html')).toHaveAttribute('data-mirror','off')
  await expect(page.locator('html')).toHaveAttribute('data-scrollbars','visible')
  await expect(page.locator('.page .panel').first()).toBeVisible()
  await expect(page.locator('.shader')).toBeVisible()
  const shaderStatus=await page.locator('.shader').evaluate(element=>{
    const gl=(element as HTMLCanvasElement).getContext('webgl')
    return gl ? (gl.getParameter(gl.CURRENT_PROGRAM)?'rendered':'failed') : 'fallback'
  })
  expect(shaderStatus).not.toBe('failed')
  if(process.env.WEB_SHOTS){
    console.log('Shader',info.project.name,shaderStatus)
    await page.screenshot({path:info.outputPath('fluted.png')})
  }
  await page.getByRole('button',{name:'Cài đặt'}).click()
  await page.getByText('Đặt lại giao diện').click()
  await expect(page.locator('html')).toHaveAttribute('data-shader','mesh')
  await expect(page.locator('html')).toHaveAttribute('data-scrollbars','hidden')
  await expect(page.locator('html')).toHaveAttribute('data-mirror','on')
  await expect(page.locator('html')).toHaveAttribute('data-material','glass')
  if(process.env.WEB_SHOTS)await page.getByRole('dialog').screenshot({path:info.outputPath('effects.png')})
})

test('reorder by grip, reload, keyboard and reset',async({page},info)=>{
  await page.goto('/')
  const grips=page.locator('.grip')
  const first=page.locator('.tile').first()
  await expect(first).toHaveAttribute('data-slot','0')
  if(info.project.name==='desktop'){
    const a=(await grips.nth(0).boundingBox())!,b=(await grips.nth(1).boundingBox())!
    await page.mouse.move(a.x+a.width/2,a.y+a.height/2)
    await page.mouse.down()
    await page.mouse.move(b.x+b.width/2,b.y+48,{steps:10})
    await page.mouse.up()
  }else{
    await grips.first().tap()
    await page.getByRole('button',{name:'Đưa ra sau'}).tap()
  }
  await expect(first).toHaveAttribute('data-slot','1')
  await page.reload()
  await expect(first).toHaveAttribute('data-slot','1')
  await grips.first().press('ArrowRight')
  await expect(first).toHaveAttribute('data-slot','0')
  await grips.first().press('ArrowDown')
  await grips.first().click()
  await page.getByRole('button',{name:'Đặt lại bố cục'}).click()
  await expect(first).toHaveAttribute('data-slot','0')
})

test('sector filter, paired return fit and hourly clock react to input',async({page})=>{
  await page.goto('/#breadth')
  await page.getByRole('button',{name:'Layer2',exact:true}).click()
  await expect(page.locator('.lab-list')).toContainText('STRK')
  await page.getByRole('button',{name:'30N',exact:true}).click()
  await expect(page.locator('.quant-toolbar')).toContainText('31')
  await page.goto('/#exposure')
  await page.getByLabel('Chọn tài sản').selectOption('ETH')
  await page.getByLabel('Mốc so sánh').selectOption('BTC')
  await expect(page.locator('.kpis')).toContainText('Beta · BTC')
  await expect(page.locator('.kpis')).toContainText('60 / 60')
  if(process.env.WEB_SHOTS)await page.locator('.kpis').screenshot({path:test.info().outputPath('paired.png')})
  await page.goto('/#sessions')
  await page.getByText('Việt Nam · UTC+7').click()
  await expect(page.locator('.session-clock')).toContainText('UTC+7')
  await expect(page.locator('.hour-map tbody tr')).toHaveCount(24)
  await page.locator('.hour-map button').first().click()
  await expect(page.locator('.session-clock')).toContainText('00:00 · UTC+7')
})

test('desktop pointer pans a wide table without changing row selections',async({page})=>{
  await page.setViewportSize({width:540,height:800})
  await page.goto('/#breadth')
  const area=page.locator('.table-wrap')
  const cell=area.locator('tbody tr:first-child td:nth-child(3)')
  await cell.scrollIntoViewIfNeeded()
  const box=(await cell.boundingBox())!
  await page.mouse.move(box.x+10,box.y+10)
  await page.mouse.down()
  await page.mouse.move(box.x-100,box.y+10,{steps:5})
  await page.mouse.up()
  expect(await area.evaluate(node=>node.scrollLeft)).toBeGreaterThan(0)
})
