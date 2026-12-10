# Analysis

Press <kbd>a</kbd> to open Analysis. Choose Describe, Distribution,
Correlation Matrix or Data Quality to examine a sample of the table.

A list of tools sits on the right. <kbd>↑</kbd> <kbd>↓</kbd> pick a tool, and
<kbd>Enter</kbd> opens it and moves into its pane. <kbd>Tab</kbd> or
<kbd>Shift+Tab</kbd> moves between the list and the result. <kbd>Esc</kbd> in the
result goes back to the list, and <kbd>Esc</kbd> there returns to the table.
Results are kept while the table shows the same rows, so <kbd>a</kbd> again
shows them as you left them.

Analysis runs on the data as you see it, after any query and filters, unless
the [sample](#sampling) is set to read the source.

## Describe

Summary statistics per column, like Polars'
[`describe`](https://docs.pola.rs/api/python/stable/reference/dataframe/api/polars.DataFrame.describe.html):
count, nulls, mean, standard deviation, min, 25th percentile, median, 75th
percentile and max. Date, datetime, time and duration columns get all of them
except the standard deviation, formatted as the table shows them. Text columns
get min and max. When the columns do not all fit, the header counts the ones
out of view (`+4 →`), and <kbd>←</kbd> <kbd>→</kbd> scroll to them. Distribution scrolls
its columns the same way.

On **NYC yellow taxis (January 2025)**, 3,475,226 trips: press <kbd>a</kbd>,
<kbd>Enter</kbd> on **Describe**, set **Random seed** to `1` in the Sample form
and press <kbd>Enter</kbd>. The header reads
`Describe · sample of 100,000 of 3,475,226 rows`. `fare_amount` has a mean of
16.92 and a median of 12.47, from −595.20 to 950.00: refunds and typos are
part of the data. `passenger_count` and four other columns have 16,000 nulls.

## Distribution

Distribution compares each numeric column with fourteen distributions
and names the one consistent with its values. It checks Normal, Log-Normal,
Uniform, Power Law, Exponential, Beta, Gamma, Chi-Squared, Student's t,
Poisson, Bernoulli, Binomial, Geometric and Weibull. It also gives the Shapiro-Francia normality
statistic and p-value, the coefficient of variation, the outlier count (values
past 1.5 IQR from the quartiles or 3 standard deviations from the mean, over
every value in the sample), skewness and kurtosis.

| What | How |
|---|---|
| Parameters | Maximum likelihood for normal, log-normal, uniform, exponential, gamma (Minka's approximation), beta, Weibull, power law (from the smallest value), Poisson, Bernoulli and geometric; moments for chi-squared, Student's t and binomial |
| P-value | Kolmogorov-Smirnov on up to 500 values, calibrated with 199 samples drawn from the fit and refitted, which accounts for the parameters being estimated from the same data. `<0.005` when none of the samples came close |
| Verdict | Among the families not rejected (p of 0.01 or more), the lowest AIC; a simpler family that holds is named instead unless the richer one is decisively better (AIC 10 or more lower). `No clear fit` when every family is rejected |
| `n/a` | The family cannot describe the values: a log-normal of negative values, a Poisson of fractions |

| Column | Says |
|---|---|
| Distribution | The family the values are consistent with; `Constant` when the column has one value, `No clear fit` when every family is rejected |
| P-value | The fit's p-value; with no clear fit, the best any family managed |
| Shapiro-Francia | The normality statistic W', from 0 to 1, higher is more normal, on up to 5,000 values |
| SF p-value | Royston's approximation: how likely a W' this low is if the values were normal |
| CV | Coefficient of variation: standard deviation over mean, spread independent of scale |
| Outliers | Values past the outlier bounds, and their share of the sample |
| Skewness | Asymmetry: positive is right-tailed, negative left-tailed |
| Kurtosis | Tail heaviness; 3.0 is normal |

| Color | When |
|---|---|
| Green or cyan | A p-value of 0.05 or more |
| Yellow | Outliers 5–20%, \|skewness\| of 1 or more, kurtosis 1 or more away from 3, CV above 1, or a p-value between 0.01 and 0.05 |
| Red | No clear fit, outliers above 20%, extreme skewness or kurtosis, or a p-value of 0.01 or less |

A p-value is how surprising the values would be if they came from the fitted
distribution, not the probability that they did. The tests assume independent
draws: a time series such as a price over years is dependent, and its
histogram need not match any family.

Press <kbd>Enter</kbd> on a column for the detail view: the verdict, then a Q-Q
plot and a histogram comparing the values with the family chosen in the list,
drawn with that family's fitted parameters. <kbd>↑</kbd> <kbd>↓</kbd> choose
another family to compare with, which does not change the verdict.
<kbd>s</kbd> toggles the histogram between linear and log scale, and
<kbd>Esc</kbd> returns to the table.

<kbd>o</kbd>, on a column in the list or in its detail, closes Analysis,
filters the table to that column's outliers and moves the column cursor to
it; <kbd>O</kbd> filters to the rest. Each adds a filter beside the filters in
effect, which the [Sort & Filter sidebar](filtering-sorting.md) edits and
removes:

| Key | Filter | One side only |
|---|---|---|
| <kbd>o</kbd> | `COLUMN outside LOW..HIGH` | `COLUMN < LOW` or `COLUMN > HIGH` |
| <kbd>O</kbd> | `COLUMN between LOW..HIGH` | `COLUMN >= LOW` or `COLUMN <= HIGH` |

A filter is one-sided when the sample found outliers on one side only. Each end
is the nearer of the IQR fence and three standard deviations, from the sample,
rounded outward to four significant digits of the range between them. The table
counts the rows past them in the whole view, so its count can differ from the
sample's. Infinities and NaN, which sorts above every number, are past the
ends; nulls are in neither filter.

Pressed again on the same column while its filter is unedited, <kbd>o</kbd> or
<kbd>O</kbd> replaces that filter, by the same ends rather than the sample of
the filtered rows: the two flip between the outliers and the rest. A filter
edited in the sidebar is an ordinary one, and a later press adds another.

| Detail | Shows |
|---|---|
| Fit | The verdict and its p-value; it stays as you choose other families |
| SF, Skew, Kurt, CV | As in the list |
| Median, Mean, Std | The middle value, the average, and the standard deviation |
| Q-Q plot | The values against the chosen family's quantiles; points on the diagonal mean a good match, and where they leave it the data differs |
| Histogram | The values in bins, with the chosen family's density drawn over them in the theme's secondary series color |
| Distributions | Each family with its p-value, highest first; choosing an `n/a` family says why |

The list's last row names the histogram's scale. Log needs positive values. If
the column has others, the histogram stays linear and the scale reads `Linear`
in the warning color.

On the same taxi sample, every column reads `No clear fit`, which is honest
for fares, distances and tips. `fare_amount` has 10,459 outliers (10.5%),
skewness 6.92 and kurtosis 279.05; its detail view shows the median, 12.47,
as Describe does.

## Correlation matrix

Pairwise correlations between every numeric column, colored by strength.
Move around with the arrow keys and press <kbd>Enter</kbd> on a cell for that
pair's detail: the coefficient with a plain reading of it, R², the p-value, and
how many row pairs it was computed from, out of the total rows.
<kbd>Enter</kbd> on a diagonal cell does nothing. Correlation is undefined for
a constant column. <kbd>r</kbd> draws a new sample from the matrix, but not
from a pair's detail.

| Key | Action |
|---|---|
| <kbd>m</kbd> | Method: Pearson r or Spearman ρ, named in the title |
| <kbd>Enter</kbd> | The selected pair |
| <kbd>c</kbd> | Chart the pair as a scatter with a [linear trend](charting.md#trend-lines), X the cell's column and Y its row; <kbd>Esc</kbd> comes back here. The chart reads its own rows (a sample of 10,000 by default), so its r can differ a little from the matrix's |

Spearman is Pearson's r computed on ranks: it finds any relation that only
rises or only falls, while Pearson finds a straight line. Both use the rows
where the two columns have a value. Both come from the same run, so
<kbd>m</kbd> switches without reading the data again. Spearman ranks at most
about 67 million values (64 Mi, rows times numeric columns). Past that, as when
every row of a large table is read, the matrix shows Pearson only; press
<kbd>s</kbd> to choose a smaller sample.

Cells show three decimal places and the pair four. A value that would round
to 1 but is not exactly 1 shows as 0.999 (0.9999 in the pair), so 1.000
always means a perfect relation.

On **Palmer penguins**, first hide `rownames`, a row number added by the
dataset's publisher, so it is not treated as a measurement: <kbd>s</kbd>, <kbd>Tab</kbd>, <kbd>↓</kbd>,
<kbd>v</kbd>, <kbd>Enter</kbd>. Then <kbd>a</kbd>, **Correlation Matrix**,
<kbd>Enter</kbd> to read all 344 rows. `flipper_length_mm` against
`body_mass_g` is r = 0.871, strong positive, from 342 of 344 rows.

## Data quality

Choose **Data Quality** to check the rows in scope and get a report: what is
likely wrong, what depends on intent, and which columns are clean. It opens on
its Setup, which starts from the same [sample](#sampling) as every other tool
and reads nothing until you run it.

See [Check data quality](data-quality.md) for the workflow and the
[reference](../reference/data-quality.md) for Setup, keys and metric
definitions.

<a id="keys-and-result-tabs"></a>
<a id="sampling-and-budgets"></a>
<a id="data-quality-metric-definitions"></a>
<a id="columns-a-file-never-had-and-columns-it-holds-in-another-type"></a>

## Sampling

Every analysis tool reads the same sample: which rows, how they are picked,
how many, and the seed. The first tool you run on a dataset shows the
**Sample** form in its pane, with the cursor in it. Change a setting, or press
<kbd>Enter</kbd> to run with the form as it is; <kbd>Esc</kbd> goes back to the
tool list. After that, every tool you pick runs at once on the same sample. A
value the data does not hold, or a choice that matches no rows, is refused, and
the form shows what the data does hold. <kbd>s</kbd> opens the form again from
any tool: <kbd>Enter</kbd> applies it and runs the tool on screen again, and
<kbd>Esc</kbd> discards the edit. The other tools' results from the old sample
are dropped, so switching tools always compares like with like. The header says what was
read: `Describe · sample of 100,000 of 36,839,175 rows · source year=2020..2022`.

| Setting | Choices |
|---|---|
| Rows from | **All rows** (the table as shown, with its count), **The source, unfiltered** (only when a filter or query changes the rows), **Partitions**, **Files**, **Row range**, **Time range**; a choice appears only when the table has it |
| Method | **Random** (default), **Equal per value**, **First rows**, **Every row** |
| Per value of | For Equal per value: the column to split by; partition columns come first |
| Sample size | Rows, or rows per value for Equal per value, typed over the one shown: `50000`, `50,000`, `50k`, `250k`, `2m`. Read on <kbd>Enter</kbd>; an invalid size says why. The default is `[analysis] sample_rows` |
| Random seed | For Random and Equal per value: any whole number, typed over the one shown; the same seed reads the same rows, so `0` or `1` is a sample anyone can repeat. <kbd>r</kbd> draws a new one |

Each **Rows from** choice adds its own settings:

| Rows from | Settings |
|---|---|
| Partitions | **Partition**: the column. **Values**: one value, a list (`2019,2021`) or an inclusive range (`2020..2022`) compared in the column's own type; the values the source holds are listed under it |
| Files | **Files**: their numbers, like `1,3`; the files are listed under it, numbered, and ticked as you type; <kbd>PgUp</kbd> <kbd>PgDn</kbd> scroll the list |
| Row range | **From row** and **To row**, inclusive and 1-based, in the order the table shows; it starts as the whole table |
| Time range | **Column**, **From** and **Before**: dates or RFC 3339 timestamps, the Before date not included |

Partitions, files and time ranges read the source, ignoring the query and filters.

| Method | What it reads |
|---|---|
| Random | A seeded random sample across all the rows chosen |
| Equal per value | Up to the sample size from each value of a column, so a small partition is represented beside a large one. At most 2,000,000 rows are kept: past that, every value keeps the same smaller number, and the header says what it was lowered to. Refused past 10,000 values |
| First rows | The first rows in order: the fastest read, and only the head |
| Every row | No sampling |

| Key | Action |
|---|---|
| <kbd>s</kbd> | Open the Sample form |
| <kbd>v</kbd> | View the sample's rows in the table: sort, filter, query, copy or export them; <kbd>Esc</kbd> returns to the tool |
| <kbd>r</kbd> | Draw another sample (a new seed) |
| <kbd>a</kbd> | Read every row, after confirming the count; sets the method to Every row |
| <kbd>Esc</kbd> | Cancel a run in progress |

How a **Random** sample is read depends on the source:

| Source | Sample | Reads |
|---|---|---|
| One Parquet or IPC file, unfiltered | 50 blocks of consecutive rows at seeded places across it | Only the row groups those blocks fall in |
| Anything else: a directory or hive table, a filter, a query, CSV | A seeded uniform sample, kept while the rows stream past | Every row once, holding only the sample |

Analysis ignores the sort, since no statistic depends on it. While a
cancelled run is still finishing, no tool starts another read: <kbd>a</kbd>,
<kbd>r</kbd>, <kbd>v</kbd> and new runs wait for it. Data Quality reads the same
sample, at the same size, as every other tool.

When the view has its own [sample](sampling.md) (<kbd>S</kbd> at the table),
every tool reads all of it. The header says `Reads the view's sample 100,000 of
3.48M`, and <kbd>s</kbd> edits the view's sample, drawing it again before the
tool runs. Choosing **Every row** there removes the view's sample.

The sample's starting size is [`analysis.sample_rows`](../reference/settings.md#analysis);
`0` starts at every row. For one run, `--sample-rows N`:

```toml
[analysis]
sample_rows = 100000
```
