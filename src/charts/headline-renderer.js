/*!
Tooltip positioning adapted from the MIT-licensed OWID Grapher revision
a139fcfde4ffdd658019cf48962d23a985414a95.
Sources:
https://github.com/owid/owid-grapher/blob/a139fcfde4ffdd658019cf48962d23a985414a95/packages/@ourworldindata/grapher/src/tooltip/TooltipCard.tsx
https://github.com/owid/owid-grapher/blob/a139fcfde4ffdd658019cf48962d23a985414a95/packages/@ourworldindata/grapher/src/lineCharts/LineChartTooltip.tsx

The MIT License (MIT)
Copyright (c) 2024 Our World in Data

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
*/
import { chartConfig, tableMeasure } from './headline-config.js';
import { isReference, plottedValue, tooltipEntries } from './headline-state.js';

const format = (value) => (value == null ? '—' : value.toFixed(2));

export function createRenderer({ d3, container, model, config = chartConfig(model.data) }) {
  const { names, countryCodes, options } = model;
  const referenceSeries = [
    // Primary blue from the Longevity Initiative website theme.
    { id: 'frontier', name: 'Best practice', color: '#2e5ea8' },
    { id: 'OWID_WRL', name: 'World life expectancy', color: '#2680ff' },
  ];
  function lineStyle(code) {
    if (model.data.combined_ages) {
      const age65 = code.endsWith('@65');
      const base = age65 ? code.slice(0, -3) : code;
      const style = baseStyle(base);
      return {
        ...style,
        id: code,
        name: `${style.name.replace('World life expectancy', 'World')} · ${age65 ? 'Age 65' : 'Birth'}`,
        dash: age65 ? '6 3' : null,
      };
    }
    return baseStyle(code);
  }
  function baseStyle(code) {
    const reference = referenceSeries.find((item) => item.id === code);
    if (reference) return reference;
    const percentileColors = { p10: '#65a65b', p25: '#468d40', p75: '#2c6d2f', p90: '#194d23' };
    if (Object.hasOwn(percentileColors, code)) {
      return {
        id: code,
        name: names.get(code),
        color: percentileColors[code],
        dash: '6 3',
      };
    }
    const position = (0.42 + options.findIndex(([id]) => id === code) * 0.618034) % 1;
    const color = d3.hsl(d3.interpolateRainbow(position));
    // Keep the original hue variety, darkening only pale yellow/green shades.
    if (color.h >= 55 && color.h <= 115) color.l = Math.min(color.l, 0.38);
    return {
      id: code,
      name: names.get(code),
      color: color.formatHex(),
      dash: /^p\d+$/.test(code) ? '6 3' : null,
    };
  }
  const lineWidth = (code, emphasized = false) =>
    countryCodes.has(code) ? (emphasized ? 3 : 1.8) : emphasized ? 4 : 2.7;

  function draw({ view, series, grouped, summary }) {
    const { available, plotStart, plotEnd } = view;
    const years = d3.range(plotStart, plotEnd + 1);
    const interaction = { hoveredSeries: null, tappedSeries: null, labelPointer: null };
    const width = Math.max(280, container.clientWidth),
      height = container.closest('#expanded-chart[open]')
        ? Math.max(350, window.innerHeight - 260)
        : width < 600
          ? 350
          : 480;
    const mobile = width < 600;
    const margin = { left: 64, right: mobile ? 128 : 175, top: 24, bottom: 35 };
    const rangeEditor = document.querySelector('.range-editor');
    const displayScale = container.clientWidth / width;
    rangeEditor.style.setProperty('--plot-left', `${margin.left * displayScale}px`);
    rangeEditor.style.setProperty('--plot-right', `${margin.right * displayScale}px`);
    const x = d3
      .scaleLinear()
      .domain([plotStart, plotEnd])
      .range([margin.left, width - margin.right]);
    const [lowestValue, highestValue] = d3.extent(
      available.flatMap((row) =>
        config.change
          ? (view.showAnnual ? [row.value, row.smooth_value] : [row.smooth_value]).filter(
              (v) => v != null,
            )
          : [row.value],
      ),
    );
    const valuePadding = Math.max(config.change ? 0.1 : 2, (highestValue - lowestValue) * 0.05);
    const y = d3
      .scaleLinear()
      .domain([
        config.change
          ? Math.min(0, lowestValue) - valuePadding
          : Math.max(0, Math.floor((lowestValue - valuePadding) / 5) * 5),
        config.change
          ? Math.max(0, highestValue) + valuePadding
          : Math.ceil((highestValue + valuePadding) / 5) * 5,
      ])
      .range([height - margin.bottom, margin.top]);
    container.replaceChildren();
    const svg = d3
      .select(container)
      .append('svg')
      .attr('viewBox', `0 0 ${width} ${height}`)
      .attr('role', 'group')
      .attr('aria-labelledby', 'chart-subtitle')
      .attr('aria-details', 'chart-data');
    svg
      .append('g')
      .attr('transform', `translate(${margin.left},0)`)
      .call(
        d3
          .axisLeft(y)
          .ticks(6)
          .tickFormat((value) =>
            value === 0 && !config.change ? '' : d3.format(config.change ? '~g' : 'd')(value),
          )
          .tickSize(-(width - margin.left - margin.right)),
      )
      .call((g) => g.select('.domain').remove())
      .call((g) =>
        g.selectAll('.tick line').attr('stroke', 'var(--chart-grid)').attr('stroke-width', 1),
      );
    // Leave at least 40px between four-digit year labels, using whole decades.
    const plotWidth = width - margin.left - margin.right;
    const minimumStep = ((plotEnd - plotStart) * 40) / plotWidth;
    const yearStep = [1, 2, 5, 10, 20, 25, 50, 100].find((step) => step >= minimumStep) || 100;
    svg
      .append('g')
      .attr('transform', `translate(0,${height - margin.bottom})`)
      .call(
        d3
          .axisBottom(x)
          .tickValues(d3.range(Math.ceil(plotStart / yearStep) * yearStep, plotEnd + 1, yearStep))
          .tickFormat(d3.format('d')),
      );
    svg
      .append('text')
      .attr('transform', `translate(16,${(margin.top + height - margin.bottom) / 2}) rotate(-90)`)
      .attr('text-anchor', 'middle')
      .attr('font-size', 12)
      .attr('fill', '#536372')
      .text(config.axisLabel);
    if (plotStart <= 1950 && plotEnd >= 1950)
      svg
        .append('line')
        .attr('x1', x(1950))
        .attr('x2', x(1950))
        .attr('y1', margin.top)
        .attr('y2', height - margin.bottom)
        .attr('stroke', '#65727d')
        .attr('stroke-width', 1.5)
        .attr('stroke-dasharray', '1 5')
        .attr('stroke-linecap', 'round')
        .attr('aria-label', '1950: broader country coverage begins');
    if (config.change) {
      svg
        .append('line')
        .attr('class', 'zero-reference')
        .attr('x1', margin.left)
        .attr('x2', width - margin.right)
        .attr('y1', y(0))
        .attr('y2', y(0))
        .attr('stroke', '#75808a');
    }
    const line = d3
      .line()
      .defined((r) => (config.change ? r.smooth_value : r.value) != null)
      .x((r) => x(r.year))
      .y((r) => y(config.change ? r.smooth_value : r.value));
    function points(values) {
      const byYear = new Map(values.map((r) => [r.year, r]));
      return years.map((year) => byYear.get(year) || { year, value: null });
    }
    for (const item of series) {
      if (config.change && view.showAnnual) {
        svg
          .append('g')
          .attr('data-series', item.id)
          .attr('class', 'annual-points')
          .selectAll('circle')
          .data(
            (grouped.get(item.id) || []).filter(
              (r) => r.annual_value != null && r.year >= plotStart && r.year <= plotEnd,
            ),
          )
          .join('circle')
          .attr('cx', (r) => x(r.year))
          .attr('cy', (r) => y(r.annual_value))
          .attr('r', 2.2)
          .attr('fill', item.color)
          .attr('opacity', 0.45);
      }
      svg
        .append('path')
        .attr('class', 'summary-line')
        .attr('aria-label', item.name)
        .attr('data-series', item.id)
        .datum(points(grouped.get(item.id) || []))
        .attr('d', line)
        .attr('fill', 'none')
        .attr('stroke', item.color)
        .attr('stroke-width', lineWidth(item.id))
        .attr('stroke-dasharray', item.dash || null)
        .on('pointerenter', (event) => {
          if (event.pointerType !== 'touch') {
            interaction.hoveredSeries = item.id;
            updateHighlight();
          }
        })
        .on('pointerleave', () => {
          interaction.hoveredSeries = null;
          updateHighlight();
        });
    }
    const labels = createLabels({
      showAnnual: view.showAnnual,
      svg,
      series,
      grouped,
      summary,
      x,
      y,
      width,
      height,
      margin,
      mobile,
      plotStart,
      plotEnd,
      lineWidth,
      interaction,
    });
    const { drawEndpointLabels, updateHighlight } = labels;
    updateHighlight();
    d3.select(window).on('pointerdown.headlineHighlight', (event) => {
      if (!container.contains(event.target) && interaction.tappedSeries) {
        interaction.tappedSeries = null;
        updateHighlight();
      }
    });
    createTooltip({
      showAnnual: view.showAnnual,
      svg,
      series,
      summary,
      x,
      y,
      width,
      height,
      margin,
      plotStart,
      plotEnd,
      interaction,
      drawEndpointLabels,
    });
  }

  function createTooltip({
    showAnnual,
    svg,
    series,
    summary,
    x,
    y,
    width,
    height,
    margin,
    plotStart,
    plotEnd,
    interaction,
    drawEndpointLabels,
  }) {
    const getValue = (row) => plottedValue(row, config.change, showAnnual);
    const tooltip = d3.select(container).append('div').attr('id', 'tooltip').attr('hidden', true);
    const guide = svg
      .append('line')
      .attr('y1', margin.top)
      .attr('y2', height - margin.bottom)
      .attr('stroke', '#536372')
      .attr('stroke-dasharray', '3 3')
      .attr('visibility', 'hidden');
    let pinned = false;
    let lastHover = [margin.left, margin.top];
    const popupLimit = Math.min(320, height - margin.top - margin.bottom, window.innerHeight * 0.5);
    tooltip.style('--tooltip-limit', `${popupLimit}px`);
    function closeTooltip() {
      pinned = false;
      tooltip.attr('hidden', true).classed('is-pinned', false);
      guide.attr('visibility', 'hidden');
      interaction.labelPointer = null;
      drawEndpointLabels(interaction.tappedSeries || interaction.hoveredSeries);
    }
    function showTooltip(event, pin = false) {
      if (pinned && !pin) return;
      const [px, py] = event ? d3.pointer(event, svg.node()) : lastHover;
      if (
        px > width - margin.right ||
        px < margin.left ||
        py < margin.top ||
        py > height - margin.bottom
      ) {
        if (!pinned) closeTooltip();
        return;
      }
      lastHover = [px, py];
      pinned = pin;
      const year = Math.max(plotStart, Math.min(plotEnd, Math.round(x.invert(px))));
      guide.attr('x1', x(year)).attr('x2', x(year)).attr('visibility', 'visible');
      interaction.labelPointer = { year, y: py };
      drawEndpointLabels(interaction.tappedSeries || interaction.hoveredSeries);
      tooltip
        .attr('hidden', null)
        .classed('is-pinned', pin)
        .attr('role', pin ? 'dialog' : 'tooltip')
        .attr('aria-label', `${config.tooltipLabel} in ${year}`);
      tooltip.selectAll('*').remove();
      const heading = tooltip.append('div').attr('class', 'tooltip-heading');
      heading.append('span').text(year);
      if (pin)
        heading
          .append('button')
          .attr('type', 'button')
          .attr('aria-label', 'Close year values')
          .text('×')
          .on('click', () => {
            closeTooltip();
          });
      const contents = tooltip.append('div').attr('class', 'tooltip-contents');
      const entries = series
        .map((item) => ({ ...item, row: summary.get(item.id).get(year) }))
        .sort((a, b) => (b.row?.value ?? -Infinity) - (a.row?.value ?? -Infinity));
      function addRows(items) {
        contents.selectAll('*').remove();
        for (const item of items) {
          const entry = contents.append('div').attr('class', 'tooltip-row');
          entry.append('span').attr('class', 'tooltip-swatch').style('background', item.color);
          const label = entry
            .append('span')
            .attr('class', 'tooltip-name')
            .text(item.name.replace(' (population-weighted)', ''));
          if (item.row?.winners?.length)
            label
              .append('small')
              .text(item.row.winners.map((id) => names.get(id) || id).join(', '));
          entry
            .append('strong')
            .text(
              config.change
                ? `${item.row.annual_value.toFixed(2)} / year; 10-year mean: ${format(item.row.smooth_value)}`
                : `${item.row.value.toFixed(1)} years`,
            );
        }
      }
      const availableEntries = entries.filter((item) => getValue(item.row) != null);
      const visibleEntries = tooltipEntries(entries, {
        pinned: pin,
        pointerY: py,
        valueY: y,
        getValue,
      });
      addRows(visibleEntries);
      if (visibleEntries.length < availableEntries.length) {
        tooltip
          .append('div')
          .attr('class', 'tooltip-hint')
          .text(
            `+${availableEntries.length - visibleEntries.length} more · Click or tap for all selected values`,
          );
      }
      if (pin) {
        tooltip
          .style('left', `${Math.max(0, width - margin.right - Math.min(300, width))}px`)
          .style('top', `${margin.top}px`);
        contents
          .attr('tabindex', 0)
          .attr('role', 'region')
          .attr('aria-label', 'Scrollable selected values');
        heading.select('button').node().focus({ preventScroll: true });
        return;
      }
      const [mouseX, mouseY] = event ? d3.pointer(event, container) : lastHover;
      const box = tooltip.node().getBoundingClientRect();
      let left = mouseX - box.width - 20;
      if (left < 0) left = mouseX + 20;
      let top = mouseY - 16;
      if (top + box.height > container.clientHeight) top = mouseY - box.height - 16;
      tooltip
        .style('left', `${Math.max(0, Math.min(container.clientWidth - box.width, left))}px`)
        .style('top', `${Math.max(0, Math.min(container.clientHeight - box.height, top))}px`);
    }
    svg
      .on('pointermove', (event) => showTooltip(event))
      .on('pointerleave', () => {
        if (!pinned) closeTooltip();
      })
      .on('click', (event) => showTooltip(event, true));
    d3.select(window).on('keydown.headlineTooltip', (event) => {
      if (event.key === 'Escape' && pinned) {
        closeTooltip();
      }
    });
  }

  function createLabels({
    showAnnual,
    svg,
    series,
    grouped,
    summary,
    x,
    y,
    width,
    height,
    margin,
    mobile,
    plotStart,
    plotEnd,
    lineWidth,
    interaction,
  }) {
    const endpointCandidates = series.flatMap((item) => {
      const visible = (grouped.get(item.id) || [])
        .filter((r) => r.year >= plotStart && r.year <= plotEnd)
        .sort((a, b) => a.year - b.year);
      const smoothed = config.change
        ? visible
            .filter((r) => r.smooth_value != null)
            .map((r) => ({ ...r, value: r.smooth_value }))
        : [];
      const last = (
        config.change && !showAnnual
          ? smoothed
          : smoothed.length
            ? smoothed
            : visible.filter((r) => r.value != null)
      ).at(-1);
      if (!last) return [];
      const words = item.name.replace(' (population-weighted)', '').split(' ');
      const lines = [];
      for (const word of words) {
        if (!lines.length || (lines.at(-1) + ' ' + word).length > (mobile ? 16 : 23))
          lines.push(word);
        else lines[lines.length - 1] += ' ' + word;
      }
      return [
        {
          ...item,
          last,
          lines,
          anchorY: y(last.value),
          labelHeight: Math.max(18, lines.length * 14),
        },
      ];
    });
    const endpointLayer = svg.append('g');

    const sameLocation = (a, b) =>
      Boolean(a && b) &&
      (model.data.combined_ages ? a.replace(/@65$/, '') === b.replace(/@65$/, '') : a === b);
    function visibleEndpointLabels(active) {
      const available = endpointCandidates.filter(
        (item) =>
          !interaction.labelPointer ||
          plottedValue(
            summary.get(item.id).get(interaction.labelPointer.year),
            config.change,
            showAnnual,
          ) != null ||
          sameLocation(item.id, active),
      );
      const priority = (item) => isReference(item) || sameLocation(item.id, active);
      const distance = (item) =>
        interaction.labelPointer
          ? Math.abs(
              y(
                plottedValue(
                  summary.get(item.id).get(interaction.labelPointer.year),
                  config.change,
                  showAnnual,
                ) ?? item.last.value,
              ) - interaction.labelPointer.y,
            )
          : -item.last.value;
      const references = available.filter(priority);
      const nearby = available
        .filter((item) => !priority(item))
        .sort((a, b) => distance(a) - distance(b));
      const limit = Math.max(mobile ? 4 : 10, references.length);
      const chosen = [...references, ...nearby.slice(0, Math.max(0, limit - references.length))]
        .map((item) => ({ ...item }))
        .sort((a, b) => a.anchorY - b.anchorY);
      let bottom = margin.top;
      for (const item of chosen) {
        item.labelY = Math.max(item.anchorY, bottom + item.labelHeight / 2);
        bottom = item.labelY + item.labelHeight / 2 + 6;
      }
      let top = height - margin.bottom;
      for (const item of [...chosen].reverse()) {
        item.labelY = Math.min(item.labelY, top - item.labelHeight / 2);
        top = item.labelY - item.labelHeight / 2 - 6;
      }
      return chosen;
    }
    function drawEndpointLabels(active) {
      const labelX = width - margin.right + 18;
      const labels = endpointLayer
        .selectAll('.line-label')
        .data(visibleEndpointLabels(active), (item) => item.id)
        .join((enter) => {
          const group = enter.append('g').attr('class', 'line-label');
          group
            .append('path')
            .attr('class', 'label-connector')
            .attr('fill', 'none')
            .attr('stroke-width', 1)
            .attr('stroke-opacity', 0.5);
          group.append('rect').attr('fill', 'transparent');
          group
            .append('text')
            .attr('font-size', 12)
            .attr('font-weight', 400)
            .attr('dominant-baseline', 'middle');
          group
            .on('pointerenter', (event, item) => {
              if (event.pointerType !== 'touch') {
                interaction.hoveredSeries = item.id;
                updateHighlight();
              }
            })
            .on('pointerleave', () => {
              interaction.hoveredSeries = null;
              updateHighlight();
            })
            .on('pointerup', (event, item) => {
              if (event.pointerType === 'touch') {
                event.stopPropagation();
                interaction.tappedSeries = sameLocation(interaction.tappedSeries, item.id)
                  ? null
                  : item.id;
                interaction.hoveredSeries = null;
                updateHighlight();
              }
            })
            .on('click', (event) => event.stopPropagation());
          return group;
        });
      labels.attr('data-series', (item) => item.id).attr('aria-label', (item) => item.name);
      labels
        .select('path')
        .attr('data-series', (item) => item.id)
        .attr('stroke', (item) => item.color)
        .attr(
          'd',
          (item) => `M${x(item.last.year)},${y(item.last.value)}L${labelX - 5},${item.labelY}`,
        );
      labels
        .select('rect')
        .attr('x', labelX - 4)
        .attr('y', (item) => item.labelY - item.labelHeight / 2)
        .attr('width', margin.right - 16)
        .attr('height', (item) => item.labelHeight);
      labels
        .select('text')
        .attr('x', labelX)
        .attr('y', (item) => item.labelY)
        .attr('fill', (item) => item.color)
        .each(function (item) {
          const text = d3.select(this);
          // Keep hovered SVG nodes attached so WebKit can deliver pointerleave.
          const content = JSON.stringify([item.lines, item.name, item.last.value, item.last.year]);
          if (text.attr('data-content') === content) return;
          text.attr('data-content', content);
          text.selectAll('*').remove();
          item.lines.forEach((line, i) =>
            text
              .append('tspan')
              .attr('x', labelX)
              .attr('dy', i ? '1.1em' : `${-(item.lines.length - 1) * 0.55}em`)
              .text(line),
          );
          text.append('title').text(`${item.name}: ${format(item.last.value)} (${item.last.year})`);
        });
    }
    function updateHighlight() {
      const selectedSeries = interaction.tappedSeries || interaction.hoveredSeries;
      drawEndpointLabels(selectedSeries);
      svg.selectAll('.summary-line, .line-label, .annual-points').attr('opacity', function () {
        return !selectedSeries || sameLocation(this.getAttribute('data-series'), selectedSeries)
          ? 1
          : 0.15;
      });
      svg.selectAll('.summary-line').attr('stroke-width', function () {
        return lineWidth(
          this.getAttribute('data-series'),
          sameLocation(this.getAttribute('data-series'), selectedSeries),
        );
      });
    }
    return { drawEndpointLabels, updateHighlight };
  }

  return {
    draw,
    lineStyle,
    clear() {
      container.replaceChildren();
      d3.select(window)
        .on('keydown.headlineTooltip', null)
        .on('pointerdown.headlineHighlight', null);
    },
  };
}

// The hidden table has no rows until requested. Resizing the plot never invalidates it.
export function createTableView(names, config = chartConfig({})) {
  let current;
  let version;
  let renderedVersion;
  function renderIfVisible() {
    if (!current || !document.getElementById('chart-data').open || version === renderedVersion)
      return;
    const { state, view, series, summary } = current;
    const head = document.querySelector('#table-caption + thead tr');
    head.replaceChildren();
    for (const name of ['Year', ...series.map((item) => item.name)]) {
      const th = document.createElement('th');
      th.scope = 'col';
      th.textContent = name;
      head.append(th);
    }
    const fragment = document.createDocumentFragment();
    if (view.available.length) {
      for (let year = view.plotEnd; year >= view.plotStart; year--) {
        const tr = document.createElement('tr');
        const th = document.createElement('th');
        th.scope = 'row';
        th.textContent = year;
        tr.append(th);
        for (const item of series) {
          const row = summary.get(item.id).get(year);
          const td = document.createElement('td');
          td.textContent =
            (config.change
              ? `${format(row?.annual_value)} / ${format(row?.smooth_value)}`
              : format(row?.value)) +
            (row?.winners?.length
              ? ` (${row.winners.map((code) => names.get(code) || code).join(', ')})`
              : '');
          tr.append(td);
        }
        fragment.append(tr);
      }
    }
    document.getElementById('values').replaceChildren(fragment);
    document.getElementById('table-caption').textContent =
      `${state.sex === 'female' ? 'Female' : 'Male'} ${tableMeasure(config, state.ageView).toLowerCase()}, ${config.change ? 'annual / trailing ten-year mean (years per year)' : 'in years'}`;
    renderedVersion = version;
  }
  return {
    update(context) {
      current = context;
      const { state, view } = context;
      version = JSON.stringify([
        state.sex,
        state.ageView,
        [...state.selectedSeries],
        view.plotStart,
        view.plotEnd,
      ]);
      renderIfVisible();
    },
    renderIfVisible,
  };
}
