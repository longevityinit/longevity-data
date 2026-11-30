"""Build annual life-expectancy changes from validated headline indicators."""
import argparse
import csv
import json
import math
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'src/pipeline'))
from charts.headline import source_assets, render_assets
from charts.life_expectancy import ensure_vendor_assets, D3_FILENAME
from utils.publication import validate_manifest, write_manifest, write_json


def changes(rows):
    """Difference adjacent years; average ten complete changes ending at each year."""
    lookup = {}
    for row in rows:
        key = row['series'], row['sex'], row['age'], row['year']
        if key in lookup:
            raise ValueError(f'Duplicate observation: {key}')
        if row['value'] is not None and not math.isfinite(row['value']):
            raise ValueError(f'Non-finite observation: {key}')
        lookup[key] = row['value']
    result = []
    for row in rows:
        prefix = row['series'], row['sex'], row['age']
        def delta(year):
            current = lookup.get((*prefix, year))
            previous = lookup.get((*prefix, year - 1))
            return None if current is None or previous is None else current - previous
        annual = delta(row['year'])
        window = [delta(year) for year in range(row['year'] - 9, row['year'] + 1)]
        average = sum(window) / 10 if all(v is not None for v in window) else None
        result.append({**row, 'annual_value': annual, 'value': annual, 'smooth_value': average,
                       'unit': 'years per year', 'winners': []})
    return result


def render_change_assets(sources: dict[str, bytes]) -> dict[str, bytes]:
    assets = render_assets(sources, 0)
    html = assets['index.html'].decode('utf-8')
    start = html.index('<section', html.index('id="methodology"') - 40)
    end = html.index('</section>', start) + len('</section>')
    html = html[:start] + '''<section id="methodology" role="tabpanel" aria-labelledby="tab-methodology" hidden tabindex="0">
    <p>You can compare both measures or show one age at a time: solid lines for life expectancy at birth, dashed lines for remaining life expectancy at age 65. Each location has the same color for both measures.</p>
    <p>Optional dots show the change from the previous calendar year. Lines show the trailing mean of ten consecutive annual changes, ending in the plotted year. Both are measured in years of life expectancy gained or lost per year.</p>
    <p>A missing observation breaks the annual comparison. The ten-year mean requires all eleven annual life-expectancy observations; no gaps are interpolated. A decade mean of 0.2 means an average gain of 0.2 years per year, or two years over that decade.</p>
    <p>Percentile changes track changes in the population-weighted life-expectancy threshold, not a fixed group of people or countries. Countries determining the threshold and population weights can change each year. Birth percentiles use sex-specific total population; age-65 percentiles use the selected sex’s population aged 65 and over.</p>
    <p>Best practice is calculated first for each year, then differenced. Its leading country can change. It uses the same eligibility rules as the level chart: total population over one million, at least two eligible locations, and years from 1850. World and regions use source aggregates. Percentiles use the country threshold without interpolation between countries. Historical coverage is limited before 1950. Historical population estimates use present-day borders, which may differ from the territories covered by mortality records.</p>
    </section>''' + html[end:]
    html = re.sub(r'<div class="picker-footer">.*?</div>', '', html, flags=re.S)
    html = re.sub(r'<div id="best-practice-info" popover>.*?</div>', '', html, flags=re.S)
    html = re.sub(r'<p class="chart-note" id="best-practice-note">.*?</p>', '', html, flags=re.S)
    html = html.replace('<footer class="chart-footer">', """<p class="chart-note change-reading-note">Optional dots: annual change. Lines: ten-year mean — solid at birth, dashed at age 65. Best practice and World are always shown.</p>
    <p class="chart-note">Best practice: highest life expectancy among countries and territories with more than one million people. Calculated from 1850 when at least two eligible locations have data; the leading country may change between years.</p>
    <footer class="chart-footer">""")
    html = html.replace('The Longevity\n              Initiative calculates the Best practice and population-weighted percentile lines.', 'The Longevity Initiative calculates Best practice and the changes shown here.')
    assets['index.html'] = html.encode('utf-8')
    return assets


def main(age=0):
    output = ROOT / 'output'
    datasets, dependencies = [], []
    for source_age, name in ((0, 'headline'), (65, 'headline_age65')):
        source = output / 'data/standardised/owid' / name
        dependency = source / 'publish.json'
        validated = {path for path, _ in validate_manifest(dependency)}
        if (source / 'headline.json').resolve() not in validated:
            raise ValueError(f'Headline JSON missing from manifest: {name}')
        dataset = json.loads((source / 'headline.json').read_text(encoding='utf-8'))
        converted = changes(dataset['rows'])
        dataset['rows'] = [
            {**r, 'selection_series': r['series'],
             'series': r['series'] + ('@65' if source_age == 65 else '')}
            for r in converted
        ]
        datasets.append(dataset)
        dependencies.append(dependency)
    data = {**datasets[0], 'measure': 'annual_change', 'age': 0, 'combined_ages': True,
            'start_year': min(d['start_year'] for d in datasets),
            'end_year': max(d['end_year'] for d in datasets),
            'rows': [r for d in datasets for r in d['rows']],
            'sources': list({s['originalChartUrl']: s for d in datasets for s in d.get('sources', [])}.values())}
    directory = output / 'charts' / ('life-expectancy-change-age-65' if age == 65 else 'life-expectancy-change')
    directory.mkdir(parents=True, exist_ok=True)
    data['id'] = directory.name
    data['title'] = 'Change in life expectancy'
    data['change_definition'] = 'Adjacent calendar-year difference; trailing mean of ten complete annual differences'
    write_json(directory / 'headline.json', data)
    with (directory / 'observations.csv').open('w', encoding='utf-8', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=['series', 'entity', 'sex', 'age', 'year', 'annual_value', 'smooth_value', 'unit'], extrasaction='ignore')
        writer.writeheader()
        writer.writerows(data['rows'])
    assets = render_change_assets({name: path.read_bytes() for name, path in source_assets(ROOT, 0).items()})
    for name, content in assets.items():
        (directory / name).write_bytes(content)
    ensure_vendor_assets(output / 'charts/vendor')
    files = [directory / name for name in [*assets, 'headline.json', 'observations.csv']]
    files.extend(output / 'charts/vendor' / name for name in (D3_FILENAME, 'd3-7.9.0.txt', 'd3-7.9.0-dependencies.txt'))
    write_manifest({p: p.relative_to(output).as_posix() for p in files}, directory / 'publish.json', kind='chart', dependencies=dependencies)
    print(f'Chart written to {directory}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--age', type=int, choices=(0, 65), default=0)
    main(parser.parse_args().age)
