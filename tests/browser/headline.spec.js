import { test, expect } from '@playwright/test';

const base = '/?sex=f&show=best,world,p10,AND&start=1900&end=2023';
async function loaded(page, url = base) {
  await page.goto(url);
  await expect(page.locator('#status')).toBeHidden();
  await expect(page.locator('#chart > svg')).toBeVisible();
}

test('selection, sex, clear, URL reload, and local persistence stay synchronized', async ({
  page,
}) => {
  await loaded(page);
  await page.getByRole('checkbox', { name: 'Sweden', exact: true }).check();
  await expect(page).toHaveURL(/SWE/);
  await page.getByRole('radio', { name: 'Men', exact: true }).focus();
  await page.keyboard.press('Space');
  await expect(page).toHaveURL(/sex=m/);
  await page.reload();
  await expect(page.getByRole('checkbox', { name: 'Sweden', exact: true })).toBeChecked();
  await expect(page.getByRole('radio', { name: 'Men', exact: true })).toBeChecked();
  await page.goto('/');
  await expect(page.getByRole('checkbox', { name: 'Sweden', exact: true })).toBeChecked();
  await page.getByRole('button', { name: 'Clear selection', exact: true }).click();
  await expect(page).toHaveURL(/show=best%2Cworld(?:&|$)/);
  await expect(page.locator('#chart .summary-line')).toHaveCount(2);
  await expect(page.locator('#picker-heading-count')).toHaveText('0 comparisons');
});

test('keyboard range editing, handle boundaries, reset and the lazy table', async ({ page }) => {
  await loaded(page);
  await expect(page.locator('#chart-title')).toHaveText('Life expectancy at birth');
  await expect(page.locator('#chart .summary-line title')).toHaveCount(0);
  await expect(page.locator('#chart .line-label title').first()).toContainText('Best practice');
  await expect(page.locator('#chart-subtitle')).toHaveText('Women · 1900–2023');
  await expect(page.locator('#values tr')).toHaveCount(0);
  const start = page.getByRole('textbox', { name: 'Start year entry' });
  await start.fill('2000');
  await start.press('Enter');
  await expect(page).toHaveURL(/start=2000/);
  const handle = page.getByRole('slider', { name: 'Start year', exact: true });
  await expect(handle).toHaveValue('2000');
  await handle.focus();
  await handle.press('ArrowRight');
  await expect(page).toHaveURL(/start=2001/);
  await handle.press('End');
  await expect(page).toHaveURL(/start=2022/);
  await handle.press('Escape');
  await expect(page).toHaveURL(/start=1850/);
  await page.getByRole('button', { name: 'View data', exact: true }).click();
  await expect(page.locator('#values tr')).toHaveCount(174);
  await page.getByRole('button', { name: 'Close data table' }).click();
  await start.fill('2000');
  await start.press('Enter');
  await expect(page.locator('#values tr')).toHaveCount(174);
  await page.getByRole('button', { name: 'View data', exact: true }).click();
  await expect(page.locator('#values tr')).toHaveCount(24);
  await page.getByRole('button', { name: 'Close data table' }).click();
  await start.fill('2010');
  await start.press('Enter');
  await expect(page).toHaveURL(/start=2010/);
  await expect(page.locator('#values tr')).toHaveCount(24);
  await page.getByRole('button', { name: 'View data', exact: true }).click();
  await expect(page.locator('#values tr')).toHaveCount(14);
});

test('missing tooltip rows stay omitted, pinning and Escape work, endpoints are not focusable', async ({
  page,
}) => {
  await loaded(page);
  const svg = page.locator('#chart > svg');
  let box;
  await expect
    .poll(async () => {
      box = await svg.boundingBox();
      return box?.width ?? 0;
    })
    .toBeGreaterThan(0);
  const plotWidth = box.width - 64 - 175;
  const x = box.x + 64 + (plotWidth * 4) / 123;
  const y = box.y + 120;
  await page.mouse.move(x, y);
  await expect(page.getByRole('tooltip')).toContainText('1904');
  await expect(page.locator('#tooltip .tooltip-row')).toHaveCount(1);
  await page.mouse.click(x, y);
  await expect(page.getByRole('dialog', { name: 'Life expectancy in 1904' })).toBeVisible();
  await expect(page.locator('#tooltip .tooltip-row')).toHaveCount(1);
  await expect(page.getByRole('button', { name: 'Close year values' })).toBeFocused();
  await page.keyboard.press('Escape');
  await expect(page.locator('#tooltip')).toBeHidden();
  await expect(svg).not.toHaveAttribute('tabindex');
  await expect(page.locator('.line-label[tabindex]')).toHaveCount(0);
});

test('mobile controls collapse, marker labels hide, labels prioritize references without overlap', async ({
  page,
}) => {
  const codes = Array.from({ length: 15 }, (_, i) => `C${String(i).padStart(2, '0')}`);
  await page.setViewportSize({ width: 375, height: 812 });
  await loaded(page, `/?sex=f&show=best,world,p10,p25,${codes.join(',')}&start=1950&end=2023`);
  await expect(page.locator('#country-picker')).not.toHaveAttribute('open');
  await expect(page.locator('.year-marker:visible')).toHaveCount(0);
  await expect(page.locator('.line-label')).toHaveCount(4);
  for (const code of ['frontier', 'OWID_WRL', 'p10', 'p25']) {
    await expect(page.locator(`.line-label[data-series="${code}"]`)).toHaveCount(1);
  }
  const boxes = await page.locator('.line-label rect').evaluateAll((nodes) =>
    nodes
      .map((node) => {
        const box = node.getBoundingClientRect();
        return { top: box.top, bottom: box.bottom };
      })
      .sort((a, b) => a.top - b.top),
  );
  for (let i = 1; i < boxes.length; i++)
    expect(boxes[i].top).toBeGreaterThanOrEqual(boxes[i - 1].bottom);
  await page.getByText('Show on chart', { exact: true }).click();
  await page.getByRole('button', { name: 'Selected', exact: true }).click();
  await expect(page.getByRole('checkbox', { name: 'Country 00', exact: true })).toBeChecked();
});

test('a URL outside selected coverage normalizes controls, chart and URL', async ({ page }) => {
  await loaded(page, '/?sex=f&show=best,world&start=1751&end=1800');
  await expect(page).toHaveURL(/start=1850&end=2023/);
  await expect(page.locator('#start-value')).toHaveValue('1850');
  await expect(page.locator('#end-value')).toHaveValue('2023');
  await expect(page.locator('#chart-subtitle')).toContainText('1850–2023');
});

test('dragging the paired slider snaps to a preset without eagerly building the table', async ({
  page,
}) => {
  await loaded(page);
  const timeline = await page.locator('#timeline').boundingBox();
  const minimum = Number(await page.locator('#start-year').getAttribute('min'));
  const maximum = Number(await page.locator('#start-year').getAttribute('max'));
  const position = (year) => timeline.x + ((year - minimum) / (maximum - minimum)) * timeline.width;
  await page.mouse.move(position(1900), timeline.y + 18);
  await page.mouse.down();
  await page.mouse.move(position(1952), timeline.y + 18, { steps: 12 });
  await page.mouse.up();
  await expect(page).toHaveURL(/start=1950/);
  await expect(page.locator('#values tr')).toHaveCount(0);
  await page.getByRole('slider', { name: 'End year', exact: true }).focus();
  await page.keyboard.press('Home');
  await expect(page).toHaveURL(/end=1951/);
  await page.keyboard.press('Escape');
  await expect(page).toHaveURL(/end=2023/);
});

test('queued redraws preserve an uncommitted year edit', async ({ page }) => {
  await loaded(page);
  const start = page.getByRole('textbox', { name: 'Start year entry' });
  await start.fill('2010');
  const previousChart = await page.locator('#chart > svg').elementHandle();
  await page.setViewportSize({ width: 1100, height: 900 });
  // Wait for the ResizeObserver-driven render, not merely a browser resize event.
  await expect.poll(() => previousChart.evaluate((svg) => svg.isConnected)).toBe(false);
  await expect(start).toHaveValue('2010');
  await start.press('Enter');
  await expect(page).toHaveURL(/start=2010/);
});

test('age-65 configuration reuses controls with correct units and separate saved selections', async ({
  page,
}) => {
  await page.route('**/headline.json', async (route) => {
    const response = await route.fetch();
    const data = await response.json();
    data.age = 65;
    data.source_urls = { female: 'https://example.org/female', male: 'https://example.org/male' };
    data.rows = data.rows.map((row) => ({ ...row, value: row.value / 4 }));
    await route.fulfill({ response, json: data });
  });
  await loaded(page);
  await expect(page.locator('#chart-title')).toHaveText('Life expectancy at age 65');
  await expect(page.locator('#chart-subtitle')).toContainText('Remaining years of life · Women');
  await expect(page.locator('#chart > svg')).toContainText(
    'Remaining life expectancy at age 65 (years)',
  );
  await page.getByRole('button', { name: 'View data', exact: true }).click();
  await expect(page.locator('#table-caption')).toContainText('remaining life expectancy at age 65');
  await page.getByRole('button', { name: 'Close data table' }).click();
  await page.getByRole('checkbox', { name: 'Sweden', exact: true }).check();
  expect(await page.evaluate(() => localStorage.getItem('headline-age65-lines'))).toContain('SWE');
  expect(await page.evaluate(() => localStorage.getItem('headline-lines'))).toBeNull();
  await page.getByRole('radio', { name: 'Men', exact: true }).focus();
  await page.keyboard.press('Space');
  await expect(page.locator('#chart-subtitle')).toContainText('Men');
  await expect(page.locator('#source')).toHaveAttribute('href', 'https://example.org/male');
  await page.getByRole('radio', { name: 'Women', exact: true }).focus();
  await page.keyboard.press('Space');
  await expect(page.locator('#source')).toHaveAttribute('href', 'https://example.org/female');
});

test('data dialogs support keyboard dismissal, focus return, mobile layout and downloads', async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 812 });
  await loaded(page);
  await expect(page.locator('.chart-main .chart-footer #source')).toBeVisible();
  await expect(page.locator('.chart-main .chart-footer #view-data')).toBeVisible();
  await expect(page.locator('.chart-main .chart-footer #download-data')).toBeVisible();
  const view = page.getByRole('button', { name: 'View data', exact: true });
  await view.focus();
  await page.keyboard.press('Enter');
  const table = page.getByRole('dialog', { name: 'Data and methodology', exact: true });
  await expect(table).toBeVisible();
  const tableTab = table.getByRole('tab', { name: 'Table', exact: true });
  await expect(tableTab).toHaveAttribute('aria-selected', 'true');
  await table.getByRole('tab', { name: 'Methodology', exact: true }).click();
  await expect(table.locator('#methodology')).toBeVisible();
  await expect(table.locator('#panel-table')).toBeHidden();
  await expect(table.locator('#methodology')).toContainText(
    'without interpolating between countries',
  );
  await table.getByRole('tab', { name: 'Methodology', exact: true }).press('ArrowLeft');
  await expect(table.getByRole('tab', { name: 'Sources and credits' })).toBeFocused();
  await expect(table.locator('#panel-sources')).toBeVisible();
  await table.getByRole('tab', { name: 'Sources and credits' }).press('Home');
  await expect(tableTab).toBeFocused();
  await page.keyboard.press('Tab');
  await expect(page.getByRole('region', { name: 'Annual life expectancy values' })).toBeFocused();
  await page.keyboard.press('Escape');
  await expect(table).not.toBeVisible();
  await expect(view).toBeFocused();
  const download = page.getByRole('button', { name: 'Download', exact: true });
  await download.click();
  const panel = page.getByRole('dialog', { name: 'Download data', exact: true });
  await expect(panel).toBeVisible();
  await expect(panel).toContainText('not limited to your current selection');
  const box = await panel.boundingBox();
  expect(box.x).toBeGreaterThanOrEqual(0);
  expect(box.x + box.width).toBeLessThanOrEqual(375);
  for (const [format, filename] of [
    ['CSV', 'observations.csv'],
    ['JSON', 'headline.json'],
  ]) {
    const pending = page.waitForEvent('download');
    await panel.getByRole('link').filter({ hasText: format }).click();
    const file = await pending;
    expect(file.suggestedFilename()).toBe(filename);
    expect(await file.failure()).toBeNull();
  }
  await page.getByRole('button', { name: 'Close downloads' }).click();
  await expect(download).toBeFocused();
  await view.click();
  await page.mouse.click(2, 2);
  await expect(table).not.toBeVisible();
  await expect(view).toBeFocused();
});

test('timeline bounds follow selected data and remain stable while zooming', async ({ page }) => {
  await loaded(page, '/?sex=f&show=best,world&start=1751&end=2023');
  await expect(page.locator('#start-year')).toHaveAttribute('min', '1850');
  await expect(page.locator('#start-value')).toHaveValue('1850');
  await expect(page.locator('.year-marker[data-year="1850"]')).toBeVisible();
  await expect(page.locator('.year-marker[data-year="1900"]')).toBeVisible();
  await page.getByRole('checkbox', { name: 'Sweden', exact: true }).check();
  await expect(page.locator('#start-year')).toHaveAttribute('min', '1751');
  await expect(page.locator('.year-marker[data-year="1800"]')).toBeVisible();
  const field = page.getByRole('textbox', { name: 'Start year entry' });
  await field.fill('2000');
  await field.press('Enter');
  await expect(page.locator('#start-year')).toHaveValue('2000');
  await expect(page.locator('#start-year')).toHaveAttribute('min', '1751');
  await page.getByRole('button', { name: 'Clear selection', exact: true }).click();
  await expect(page.locator('#start-year')).toHaveAttribute('min', '1850');
});

test('Best practice definition appears above sources without a selector footer', async ({
  page,
}) => {
  await loaded(page);
  await expect(page.locator('#best-practice-note')).toContainText('more than one million');
  await expect(page.getByRole('button', { name: 'About Best practice' })).toHaveCount(0);
  await expect(page.locator('.picker-footer')).toHaveCount(0);
  const note = await page.locator('#best-practice-note').boundingBox();
  const source = await page.locator('.chart-source').boundingBox();
  expect(note.y + note.height).toBeLessThanOrEqual(source.y);
  await page.getByRole('button', { name: 'View data', exact: true }).click();
  await expect(page.locator('#chart-data .coverage-note')).toHaveText(
    'Historical coverage is limited before 1950.',
  );
});

test('wide stacked selector uses a compact single row of filters', async ({ page }) => {
  await page.setViewportSize({ width: 895, height: 828 });
  await loaded(page);
  const buttons = await page.locator('.picker-filters button').all();
  const boxes = await Promise.all(buttons.map((button) => button.boundingBox()));
  expect(boxes.every((box) => Math.abs(box.y - boxes[0].y) < 1)).toBe(true);
  const filters = await page.locator('.picker-filters').boundingBox();
  expect(filters.width).toBeLessThan(500);
});

test('change graph draws annual dots and smoothed lines, including negative changes', async ({
  page,
}) => {
  await page.route('**/headline.json', async (route) => {
    const rows = [];
    for (const sex of ['female', 'male']) {
      for (const [code, entity] of [
        ['frontier', 'Best practice'],
        ['OWID_WRL', 'World life expectancy'],
        ['USA', 'United States'],
      ]) {
        for (let year = 2000; year <= 2023; year++) {
          rows.push({
            code,
            series: code,
            entity,
            kind: code === 'USA' ? 'country' : 'summary',
            sex,
            age: 0,
            year,
            value: year % 2 ? -0.2 : 0.4,
            annual_value: year % 2 ? -0.2 : 0.4,
            smooth_value: year < 2009 ? null : 0.1,
            winners: [],
          });
        }
      }
    }
    await route.fulfill({
      json: {
        age: 0,
        measure: 'annual_change',
        start_year: 2000,
        end_year: 2023,
        rows,
        source: 'Fixture',
        sources: [],
      },
    });
  });
  await page.addInitScript(() => {
    localStorage.setItem('headline-countries', '[]');
    localStorage.removeItem('headline-change-0-lines');
  });
  await loaded(page, '/');
  await expect(page.getByRole('checkbox', { name: 'United States', exact: true })).toBeChecked();
  await loaded(page, '/?sex=f&show=best,world&start=2000&end=2023&annual=1');
  await expect(page.locator('#chart-title')).toHaveText('Change in life expectancy at birth');
  await expect(page.locator('.annual-points circle')).toHaveCount(48);
  await expect(page.locator('.summary-line')).toHaveCount(2);
  const start = page.getByRole('textbox', { name: 'Start year entry' });
  await start.fill('2010');
  await start.press('Enter');
  await expect(page.locator('.annual-points circle')).toHaveCount(28);
  await page.getByRole('button', { name: 'View data', exact: true }).click();
  await expect(page.locator('#values tr').first()).toContainText('-0.20 / 0.10');
});

for (const annual of [0.6, -0.6]) {
  test(`annual-only labels and zero reference remain visible for ${annual} changes`, async ({
    page,
  }) => {
    await page.route('**/headline.json', async (route) => {
      const rows = ['frontier', 'OWID_WRL'].flatMap((code) =>
        [1955, 1956].map((year) => ({
          code,
          series: code,
          entity: code === 'frontier' ? 'Best practice' : 'World life expectancy',
          kind: 'summary',
          sex: 'female',
          age: 0,
          year,
          value: annual,
          annual_value: annual,
          smooth_value: null,
          winners: [],
        })),
      );
      await route.fulfill({
        json: {
          age: 0,
          measure: 'annual_change',
          start_year: 1955,
          end_year: 1956,
          rows,
          source: 'Fixture',
          sources: [],
        },
      });
    });
    await loaded(page, '/?sex=f&show=best,world&start=1955&end=1956&annual=1');
    await expect(page.locator('.annual-points circle')).toHaveCount(4);
    await expect(page.locator('.line-label[data-series="OWID_WRL"]')).toBeVisible();
    await expect(page.locator('.line-label[data-series="frontier"]')).toBeVisible();
    const zero = await page.locator('.zero-reference').evaluate((line) => ({
      y: Number(line.getAttribute('y1')),
      height: line.ownerSVGElement.viewBox.baseVal.height,
    }));
    expect(zero.y).toBeGreaterThanOrEqual(24);
    expect(zero.y).toBeLessThanOrEqual(zero.height - 35);
  });
}

test('combined change graph pairs measures while selection and sex remain shared', async ({
  page,
}) => {
  await page.route('**/headline.json', async (route) => {
    const rows = [];
    for (const sex of ['female', 'male']) {
      for (const age of [0, 65]) {
        for (const [code, entity] of [
          ['frontier', 'Best practice'],
          ['OWID_WRL', 'World life expectancy'],
          ['USA', 'United States'],
        ]) {
          for (let year = 2000; year <= 2012; year++) {
            rows.push({
              code,
              selection_series: code,
              series: code + (age === 65 ? '@65' : ''),
              entity,
              kind: code === 'USA' ? 'country' : 'summary',
              sex,
              age,
              year,
              value: age === 65 ? 0.1 : 0.3,
              annual_value: age === 65 ? 0.1 : 0.3,
              smooth_value: year >= 2009 ? (age === 65 ? 0.1 : 0.3) : null,
              winners: [],
            });
          }
        }
      }
    }
    await route.fulfill({
      json: {
        measure: 'annual_change',
        combined_ages: true,
        age: 0,
        start_year: 2000,
        end_year: 2012,
        rows,
        source: 'Fixture',
        sources: [],
      },
    });
  });
  await loaded(page, '/?sex=f&show=best,world,USA');
  await expect(page.locator('.annual-points circle')).toHaveCount(0);
  await page.getByRole('checkbox', { name: 'Show annual changes', exact: true }).check();
  await expect(page.locator('.annual-points circle')).toHaveCount(78);
  await expect(page).toHaveURL(/annual=1/);
  await page.reload();
  await expect(
    page.getByRole('checkbox', { name: 'Show annual changes', exact: true }),
  ).toBeChecked();
  await page.getByRole('checkbox', { name: 'Show annual changes', exact: true }).uncheck();
  await expect(page.locator('.annual-points circle')).toHaveCount(0);
  await expect(page.locator('.summary-line')).toHaveCount(6);
  await expect(page.getByRole('button', { name: 'About Best practice' })).toHaveCount(0);
  await expect(page.getByRole('checkbox', { name: 'United States', exact: true })).toHaveCount(1);
  await expect(page.locator('.summary-line[data-series="USA@65"]')).toHaveAttribute(
    'stroke-dasharray',
    '6 3',
  );
  await page.locator('.line-label[data-series="USA"] > text > tspan').first().hover();
  await expect(page.locator('.summary-line[data-series="USA"]')).toHaveAttribute('opacity', '1');
  await expect(page.locator('.summary-line[data-series="USA@65"]')).toHaveAttribute('opacity', '1');
  await expect(page.locator('.summary-line[data-series="OWID_WRL"]')).toHaveAttribute(
    'opacity',
    '0.15',
  );
  await expect(page.locator('.summary-line[data-series="OWID_WRL@65"]')).toHaveAttribute(
    'opacity',
    '0.15',
  );
  await page.getByRole('heading', { level: 1 }).hover();
  await expect(page.locator('.summary-line[data-series="OWID_WRL"]')).toHaveAttribute(
    'opacity',
    '1',
  );
  const birthColor = await page.locator('.summary-line[data-series="USA"]').getAttribute('stroke');
  await expect(page.locator('.summary-line[data-series="USA@65"]')).toHaveAttribute(
    'stroke',
    birthColor,
  );
  await page.getByRole('radio', { name: 'At birth', exact: true }).focus();
  await page.keyboard.press('Space');
  await expect(page.locator('.summary-line')).toHaveCount(3);
  await expect(page).toHaveURL(/age=0/);
  await page.reload();
  await expect(page.getByRole('radio', { name: 'At birth', exact: true })).toBeChecked();
  await page.getByRole('button', { name: 'View data', exact: true }).click();
  await expect(page.locator('#table-caption + thead')).not.toContainText('Age 65');
  await page.keyboard.press('Escape');
  await page.getByRole('radio', { name: 'At age 65', exact: true }).focus();
  await page.keyboard.press('Space');
  await expect(page.locator('.summary-line')).toHaveCount(3);
  await expect(page).toHaveURL(/age=65/);
  await expect(page.locator('label[data-code="USA"] .option-value')).toHaveText('0.1');
  await page.getByRole('button', { name: 'View data', exact: true }).click();
  await expect(page.locator('#table-caption')).toContainText('remaining life expectancy at age 65');
  await expect(page.locator('#table-caption')).not.toContainText('at birth');
  await page.keyboard.press('Escape');
  await page.getByRole('radio', { name: 'Both', exact: true }).focus();
  await page.keyboard.press('Space');
  await expect(page.locator('.summary-line')).toHaveCount(6);
  await page.getByRole('radio', { name: 'Men', exact: true }).focus();
  await page.keyboard.press('Space');
  await expect(page.locator('.summary-line')).toHaveCount(6);
  await page.getByRole('button', { name: 'Clear selection', exact: true }).click();
  await expect(page.locator('.summary-line')).toHaveCount(4);
  await page.getByRole('button', { name: 'View data', exact: true }).click();
  await expect(page.locator('#chart-data')).toContainText('World · Age 65');
  await expect(page.locator('#table-caption')).toContainText(
    'at birth and remaining life expectancy at age 65',
  );
});

test('touching endpoint labels toggles highlighting without pinning year values', async ({
  browser,
}) => {
  const context = await browser.newContext({
    hasTouch: true,
    isMobile: true,
    viewport: { width: 390, height: 844 },
  });
  const page = await context.newPage();
  await loaded(page, '/?sex=f&show=best,world&start=1950&end=2023');
  const label = page.locator('.line-label[data-series="frontier"] > text > tspan').first();
  await label.tap();
  await expect(page.locator('.summary-line[data-series="OWID_WRL"]')).toHaveAttribute(
    'opacity',
    '0.15',
  );
  await expect(page.locator('#tooltip')).toBeHidden();
  await label.tap();
  await expect(page.locator('.summary-line[data-series="OWID_WRL"]')).toHaveAttribute(
    'opacity',
    '1',
  );
  await label.tap();
  await page.getByRole('heading', { level: 1 }).tap();
  await expect(page.locator('.summary-line[data-series="OWID_WRL"]')).toHaveAttribute(
    'opacity',
    '1',
  );
  await context.close();
});

test('expanded graph is larger and preserves selection and timeframe', async ({ page }) => {
  await loaded(page, '/?sex=f&show=best,world&start=1950&end=2023');
  async function expectCenteredIcon() {
    const button = await page.locator('#expand-chart').boundingBox();
    const icon = await page.locator('#expand-chart svg:visible').boundingBox();
    expect(Math.abs(icon.x + icon.width / 2 - button.x - button.width / 2)).toBeLessThan(1);
    expect(Math.abs(icon.y + icon.height / 2 - button.y - button.height / 2)).toBeLessThan(1);
  }
  await expectCenteredIcon();
  const original = await page.locator('#chart').boundingBox();
  const url = page.url();
  await page.getByRole('button', { name: 'Expand graph', exact: true }).click();
  await expect(page.getByRole('dialog', { name: 'Expanded graph', exact: true })).toBeVisible();
  await expectCenteredIcon();
  await expect
    .poll(async () => (await page.locator('#chart').boundingBox()).width)
    .toBeGreaterThan(original.width);
  await expect(page).toHaveURL(url);
  await expect(page.locator('#start-year')).toHaveValue('1950');
  await page.keyboard.press('Escape');
  await expect(page.getByRole('dialog', { name: 'Expanded graph', exact: true })).toBeHidden();
  await expect(page.getByRole('button', { name: 'Expand graph', exact: true })).toBeFocused();
  await expect(page).toHaveURL(url);
});
