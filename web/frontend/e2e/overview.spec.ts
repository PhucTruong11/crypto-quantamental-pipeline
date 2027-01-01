import { expect, test } from '@playwright/test'

test('4H and 1D show hourly prices and keep missing hours visible',async({page})=>{
  await page.route('**/api/dashboard*',async route=>{
    const data=await (await route.fetch()).json()
    data.flow=[]
    data.market_hour=null
    data.hourly_bars=Array.from({length:53},(_,i)=>({
      symbol:i===30?'ETH':'BTC',bar_ts:new Date(Date.UTC(2026,0,2,1+i-52)).toISOString(),
      open:100+i,high:102+i,low:98+i,close:101+i,volume:10,
    }))
    await route.fulfill({json:data})
  })
  await page.goto('/')
  const panel=page.locator('.price-panel')
  await panel.getByRole('button',{name:'4H',exact:true}).click()
  await expect(panel.locator('.change')).toContainText('+2.68%')
  await expect(panel.locator('.ohlc')).toContainText('40 USDT')
  await expect(panel.locator('.chart-meta')).toContainText('2026-01-01 22:00 – 2026-01-02 02:00 UTC')
  await expect(panel.locator('.window-return')).toContainText('4/4')
  await panel.getByLabel('Mở biểu đồ').click()
  await expect(panel.getByRole('button',{name:'4H',exact:true})).toHaveAttribute('aria-pressed','true')
  await panel.getByRole('button',{name:'1D',exact:true}).click()
  await expect(panel.locator('.window-return')).toContainText('23/24')
  await expect(panel.locator('.change')).toContainText('—')
  await page.reload()
  await expect(panel.getByRole('button',{name:'1D',exact:true})).toHaveAttribute('aria-pressed','true')
  await panel.getByRole('button',{name:'7N',exact:true}).click()
  await expect(panel.locator('.window-return')).toContainText('7N')
})

test('the chart remembers its window and instrument and handles missing closes',async({page})=>{
  await page.route('**/api/dashboard*', async route=>{
    const data = await (await route.fetch()).json()
    const missing = new Date(Date.parse(data.release)-86400000).toISOString().slice(0,10)
    data.bars = data.bars.filter((b:{symbol:string;day:string})=>b.symbol!=='ETH'||b.day!==missing)
    await route.fulfill({json:data})
  })
  await page.goto('/')
  const panel=page.locator('.price-panel')
  await panel.getByLabel('Chọn tài sản').selectOption('ETH')
  await panel.getByText('30N',{exact:true}).click()
  await expect(panel.locator('.window-return')).toContainText('30N')
  await expect(panel.locator('.chart-meta')).toContainText('30 / 31')
  await expect(panel.getByRole('button',{name:/SMA 7/})).toContainText('—')
  await panel.getByRole('button',{name:/SMA 30/}).click()
  await panel.getByRole('img').press('ArrowLeft')
  await expect(panel.locator('[aria-live]')).toContainText('SMA 30')
  await panel.getByLabel('Mở biểu đồ').click()
  await expect(panel.getByRole('button',{name:'30N'})).toHaveAttribute('aria-pressed','true')
  await expect(panel.getByRole('button',{name:/SMA 30/})).toHaveAttribute('aria-pressed','true')
  await page.reload()
  await expect(panel.getByLabel('Chọn tài sản')).toHaveValue('ETH')
  await expect(panel.getByRole('button',{name:'30N'})).toHaveAttribute('aria-pressed','true')
  await expect(panel.getByRole('button',{name:/SMA 30/})).toHaveAttribute('aria-pressed','true')
})

test('market map ranks only available returns and opens the chosen asset',async({page})=>{
  await page.goto('/')
  const map=page.locator('.market-map')
  await map.getByRole('button',{name:'7N'}).click()
  await map.getByRole('button',{name:'Xếp hạng'}).click()
  const winners=map.locator('.map-rank .map-leader')
  await expect(winners.first()).toBeVisible()
  const selected=await winners.first().locator('b').innerText()
  await winners.first().click()
  await expect(page).toHaveURL(/#asset$/)
  await expect(page.getByLabel('Chọn tài sản')).toHaveValue(selected)
})
