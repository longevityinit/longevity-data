/* Measure-specific wording; interactions and rendering remain shared. */
export function chartConfig(data) {
  const age = data.age ?? 0;
  if (![0, 65].includes(age)) throw new Error(`Unsupported life-expectancy age: ${age}`);
  const measure = age === 65 ? 'Remaining life expectancy at age 65' : 'Life expectancy at birth';
  const change = data.measure === 'annual_change';
  return {
    change,
    combinedAges: Boolean(data.combined_ages),
    age,
    title: data.combined_ages
      ? 'Change in life expectancy'
      : change
        ? `Change in ${measure.toLowerCase()}`
        : age === 65
          ? 'Life expectancy at age 65'
          : 'Life expectancy at birth',
    subtitlePrefix: data.combined_ages
      ? 'At birth and age 65 · '
      : age === 65
        ? 'Remaining years of life · '
        : '',
    measure: change ? `Annual change in ${measure.toLowerCase()}` : measure,
    axisLabel: change ? 'Change in life expectancy (years per year)' : `${measure} (years)`,
    tooltipLabel: change
      ? 'Annual life-expectancy change'
      : age === 65
        ? 'Remaining life expectancy at age 65'
        : 'Life expectancy',
    storageKey: change
      ? `headline-change-${age}-lines`
      : age === 65
        ? 'headline-age65-lines'
        : 'headline-lines',
  };
}

export function tableMeasure(config, ageView) {
  if (!config.combinedAges) return config.measure;
  const measure =
    ageView === '65'
      ? 'remaining life expectancy at age 65'
      : ageView === '0'
        ? 'life expectancy at birth'
        : 'life expectancy at birth and remaining life expectancy at age 65';
  return `Annual change in ${measure}`;
}
