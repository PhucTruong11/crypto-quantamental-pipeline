import { expect, test } from '@playwright/test'

test('palette filters pages without Vietnamese accents and navigates by keyboard', async ({page})=>{
  await page.goto('/')
  await page.getByRole('button',{name:'Tìm tài sản'}).click()
  const input = page.getByLabel('Tìm mã hoặc tên')
  await input.fill('du lieu')
  const results = page.locator('.dialog .result')
  await expect(results.first()).toContainText('Chất lượng dữ liệu')
  await input.press('ArrowDown')
  await expect(results.nth(1)).toHaveAttribute('aria-selected','true')
  await input.press('Enter')
  await expect(page).toHaveURL(/#pipeline$/)
  await expect(page.getByRole('dialog')).toHaveCount(0)
})

test('watch editor pins watched assets and updates its counter after a toggle', async ({page})=>{
  await page.goto('/')
  await page.getByRole('button',{name:'Danh sách theo dõi'}).click()
  const dialog = page.getByRole('dialog')
  const counter = dialog.locator('.watch-count')
  await expect(counter).toContainText('6 /')
  await expect(dialog.locator('.result').first().locator('.star')).toHaveAttribute('aria-pressed','true')
  const input = page.getByLabel('Tìm mã hoặc tên')
  await input.fill('eth')
  await input.press('Enter')
  await expect(dialog.getByRole('button',{name:'Theo dõi ETH',exact:true})).toHaveAttribute('aria-pressed','false')
  await expect(counter).toContainText('5 /')
})
