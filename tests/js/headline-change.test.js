import test from 'node:test';
import assert from 'node:assert/strict';
import { chartConfig } from '../../src/charts/headline-config.js';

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
