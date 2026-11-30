import test from 'node:test';
import assert from 'node:assert/strict';
import { chartConfig, tableMeasure } from '../../src/charts/headline-config.js';

test('change graphs have distinct labels and persistence for each age', () => {
  for (const age of [0, 65]) {
    const level = chartConfig({ age });
    const change = chartConfig({ age, measure: 'annual_change' });
    assert.equal(change.change, true);
    assert.match(change.title, /^Change in life expectancy|^Change in remaining life expectancy/);
    assert.match(change.axisLabel, /years per year/);
    assert.notEqual(level.storageKey, change.storageKey);
    assert.equal(level.change, false);
  }
});

import { plottedValue, tooltipEntries } from '../../src/charts/headline-state.js';

test('combined table captions follow the displayed age', () => {
  const config = chartConfig({ age: 0, measure: 'annual_change', combined_ages: true });
  assert.equal(tableMeasure(config, '65'), 'Annual change in remaining life expectancy at age 65');
  assert.equal(tableMeasure(config, '0'), 'Annual change in life expectancy at birth');
  assert.match(tableMeasure(config, 'both'), /at birth and remaining life expectancy at age 65/);
});

test('crowded previews rank the visible measure and omit missing smoothed points', () => {
  const entries = Array.from({ length: 12 }, (_, i) => ({
    id: `country${i}`,
    row: { value: i, smooth_value: 11 - i },
  }));
  entries.push({ id: 'missing', row: { value: 0, smooth_value: null } });
  const select = (showAnnual) =>
    tooltipEntries(entries, {
      pinned: false,
      pointerY: 0,
      valueY: (value) => value,
      limit: 1,
      getValue: (row) => plottedValue(row, true, showAnnual),
    });
  assert.equal(select(false)[0].id, 'country11');
  assert.equal(select(true)[0].id, 'country0');
  assert.equal(plottedValue({ value: 0 }, false, false), 0);
});
