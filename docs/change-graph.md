# Change in life expectancy

The combined change chart shows birth and age-65 changes together, using the validated observations and reference
series from the corresponding headline indicators. Each selected location adds both measures in
the same color: solid lines for birth and dashed lines for age 65. It shares its sex selection,
country/region selector, URL state, timeline, table, and source credits.

Dots show life expectancy in year t minus life expectancy in year t−1. Lines show
the trailing mean of ten annual changes, dated at the final year. A complete mean
requires eleven consecutive level observations. Missing years are not interpolated.
Both measures use years gained or lost per calendar year; negative values represent
declines. Downloads contain annual changes and trailing means for all series.

Best practice is the change in the annual frontier, not the change for a fixed
country. Leaders may change between years. Its existing population and coverage
rules apply before differencing. World and regions use source aggregates. Percentiles are optional comparisons, off by default. They track changes in the
weighted life-expectancy threshold, not progress for a fixed group of countries
or people. Countries setting the threshold and their population weights can change.

The table reports annual change / ten-year mean. Endpoint labels follow the smoothed
lines when a mean is available in the displayed range; otherwise they label the
latest annual dot. The gain/loss zero reference always remains within the axis.
Hover values include both measures. Historical coverage remains limited.

The reading guide and Best practice definition sit above the source credit, below
the timeline. The change chart does not use a Best practice info button.

Annual dots are hidden by default. “Show annual changes” reveals them; `annual=1`
in the URL preserves that choice. With dots hidden, the axis uses only ten-year
means. Ranges without a complete window prompt the reader to enable annual data.

The annual-change checkbox sits beside the sex control. Hovering a plotted line
or endpoint label emphasizes both age measures for its location and dims the
other locations; leaving the line or label restores the view.

On touch screens, tapping either endpoint label highlights both measures for that
location. A second tap on either paired label, or a tap outside the plot, clears it.

The age control offers Both, At birth, and At age 65. It filters plotted measures,
hover values, and the table without changing location selections. URL parameters
`age=0` and `age=65` select a single measure; the default is both.
