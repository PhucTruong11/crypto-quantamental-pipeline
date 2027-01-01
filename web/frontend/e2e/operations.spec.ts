import {expect,test} from '@playwright/test'

test('operations separates observed candle hours, preview files and publication times', async ({page})=>{
  await page.route('**/api/dashboard*',async route=>{
    const body=await (await route.fetch()).json()
    const hour={symbol:'BTC',bar_ts:'2026-12-23T12:00:00Z',is_missing:false}
    const flow=[hour,{...hour,bar_ts:'2026-12-23T13:00:00Z',is_missing:true}]
    await route.fulfill({json:{...body,preview:true,flow}})
  })
  await page.goto('/#operations')
  const detail=page.locator('.ops-info')
  await page.getByRole('button',{name:/Binance · 1H/}).click()
  await expect(detail).toContainText('flow.parquet')
  await expect(detail).toContainText('23/12/2026 12:00')
  await expect(detail).not.toContainText('23/12/2026 13:00')
  await expect(detail.getByRole('link')).toHaveAttribute('href','#flow')
  await page.getByRole('button',{name:/Radar · 1H/}).click()
  await expect(detail).toContainText('baseline.parquet')
  await page.route('**/api/dashboard*',async route=>{
    const body=await (await route.fetch()).json()
    const base={symbol:'BTC',watermark_utc:null,published_at:null,run_status:'FAILED'}
    const ops=[{...base,dataset:'daily'},{...base,dataset:'hourly',run_status:'OK',
      watermark_utc:'2026-12-23T08:00:00Z',published_at:'2026-12-23T09:15:00Z'}]
    await route.fulfill({json:{...body,preview:false,ops}})
  })
  await page.reload()
  await page.getByRole('button',{name:/Pipeline health/}).click()
  await expect(detail).toContainText('serving.pipeline_health')
  await expect(detail).toContainText('23/12/2026 09:15')
  await expect(detail).not.toContainText('23/12/2026 08:00')
  await page.getByLabel('Tập dữ liệu',{exact:true}).selectOption('hourly')
  await expect(page.locator('.ops-summary')).toContainText('1 / 1')
  await page.getByLabel('Tập dữ liệu',{exact:true}).selectOption('daily')
  await expect(page.locator('.ops-summary')).toContainText('0 / 1')
  await expect(page.locator('.gov-panel')).toContainText('Quản trị dữ liệu & Catalog')
  await expect(page.locator('.gov-panel')).toContainText('dbt manifest')
})
