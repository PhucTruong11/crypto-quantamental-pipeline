import { expect, test } from '@playwright/test'

test('QuantVision Copilot works with zero API key, expands evidence, isolates BYOK in sessionStorage, and blocks write SQL', async ({ page }) => {
  await page.goto('/')
  const dock = page.locator('.tool-dock')
  const toggle = dock.locator('.dock-toggle')
  if (await toggle.getAttribute('aria-expanded') === 'false') await toggle.click()
  await dock.getByRole('button', { name: 'Trợ lý AI', exact: true }).click()

  const dialog = page.getByRole('dialog')
  await expect(dialog).toBeVisible()
  await expect(dialog).toContainText('Không cần API key')

  // 1. Run No-Key preset chip and expand Evidence & Sources
  await dialog.getByRole('button', { name: 'Giải thích điểm & nhân tố Screener' }).click()
  await expect(dialog.locator('.copilot-answer-text').first()).toContainText('BTC')
  await dialog.getByRole('button', { name: /Bằng chứng & Nguồn/ }).first().click()
  await expect(dialog.locator('.copilot-ev-card').first()).toContainText('serving.screener_score')

  // 2. Verify BYOK stores key in sessionStorage only (never localStorage) and clears cleanly
  await dialog.getByRole('button', { name: 'Cài đặt API (BYOK)' }).click()
  const keyInput = dialog.getByPlaceholder('Dán API key cá nhân (tùy chọn)…')
  const demoKey = 'demo-' + 'session-only-key-123456'
  await keyInput.fill(demoKey)
  expect(await page.evaluate(() => sessionStorage.getItem('quantvision.copilot.byok'))).toContain(demoKey)
  expect(await page.evaluate(() => localStorage.getItem('quantvision.copilot.byok'))).toBeNull()
  await dialog.getByRole('button', { name: 'Xóa key' }).click()
  expect(await page.evaluate(() => sessionStorage.getItem('quantvision.copilot.byok'))).toBeNull()

  // 3. Read-only policy blocks write SQL prompts
  await dialog.getByLabel('Hỏi QuantVision Copilot').fill('DROP TABLE serving.screener_score')
  await dialog.getByRole('button', { name: 'Gửi', exact: true }).click()
  await expect(dialog.locator('.copilot-turn').last()).toContainText('write_operation_forbidden')

  // 4. Sector & Ranking preset renders ECharts mini-chart, follow-up chip, and deep-link pill to #sectors
  await dialog.getByRole('button', { name: 'Xếp hạng ngành & Top Screener' }).click()
  await expect(dialog.locator('.copilot-turn').last()).toContainText('RANKED')
  await expect(dialog.locator('.copilot-chart-box canvas').last()).toBeVisible()
  await expect(dialog.locator('.copilot-followup-chip').first()).toBeVisible()
  await dialog.getByRole('button', { name: 'Mở Phân tích ngành' }).last().click()
  await expect(dialog).toHaveCount(0)
  await expect(page).toHaveURL(/#sectors$/)
})
