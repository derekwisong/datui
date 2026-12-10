# Sort, filter and arrange columns

Press <kbd>s</kbd> to open **Sort & Filter**. Use the sidebar to sort and filter
rows or to hide, move, freeze and resize columns.

The first tab shows the active [sort and filters](#sort--filter-tab), one per
row. The [Columns tab](#columns-tab) lists every column. Move to the tab bar
in the first row and press <kbd>←</kbd> or <kbd>→</kbd> to switch tabs. The
sidebar uses the same keys as every [dialog](../reference/dialogs.md).

| Key | Does |
|---|---|
| <kbd>↓</kbd> <kbd>↑</kbd> or <kbd>Tab</kbd> <kbd>Shift</kbd>+<kbd>Tab</kbd> | Next or previous row, wrapping |
| <kbd>←</kbd> <kbd>→</kbd> | Change the row's value: the tab, a sort's direction, a filter's and/or, a column's sort |
| <kbd>Space</kbd> | Act on the row: flip a sort, edit a filter, add one, step a column's sort |

## Filter, sort and hide columns

Open **Food nutrition (fast food)** from **Example datasets**: 515 menu items
from eight chains, nutrients per item. Find the chicken dishes with at least
40 g of protein, highest in calories first:

1. Press <kbd>/</kbd> to find, then <kbd>Ctrl</kbd>+<kbd>T</kbd> for letters
   in order. Type `chicken` and press <kbd>Ctrl</kbd>+<kbd>G</kbd> to keep the
   178 of 515 that match.
2. Press <kbd>s</kbd>: the sidebar opens on `add sort…`. Press <kbd>↓</kbd>
   twice, past the find's filter, to `add filter…` and <kbd>Space</kbd>.
   Type `protein` and press <kbd>Enter</kbd>, `>=` and <kbd>Enter</kbd>, `40`
   and <kbd>Enter</kbd>.
3. Press <kbd>↑</kbd> three times to `add sort…` and <kbd>Space</kbd>. Type
   `calories` and press <kbd>Enter</kbd>, then <kbd>Space</kbd> on the new
   sort for descending.
4. Press <kbd>↑</kbd> to the tab bar, <kbd>→</kbd> for **Columns** and
   <kbd>↓</kbd> into the find field. Type `vit`, then <kbd>↓</kbd>
   <kbd>v</kbd> <kbd>↓</kbd> <kbd>v</kbd> to hide `vit_a` and `vit_c`.
5. Press <kbd>Enter</kbd> to apply.

The table shows 30 of 515, led by McDonald's 20 piece Buttermilk Crispy
Chicken Tenders at 2,430 calories. The `calories` header carries `▼`.

## Filter on a cell

At the table, <kbd>+</kbd> and <kbd>-</kbd> filter on the cell under the
cursor, where the row cursor and the [column cursor](#move-across-a-wide-table)
cross.

| Key | Does |
|---|---|
| <kbd>+</kbd> | Keep the rows whose value in this column is the cell's; on a null cell, keep the nulls |
| <kbd>-</kbd> | Drop those rows; on a null cell, drop the nulls |

Each press adds a filter to the [Sort & Filter tab](#sort--filter-tab), joined
to the others with **and**. You can edit or delete it there, and <kbd>R</kbd>
clears it. The filter compares the cell's value exactly as stored: a float to
its last digit, so `0.1 + 0.2` and `0.3` are different values even where the
table draws both as `0.3`; a date and time to its last fraction of a second, in
its time zone. A list, struct or binary cell has no value to compare, and the
footer says so.

## Apply or cancel changes

| Key | Does |
|---|---|
| <kbd>Enter</kbd> | Apply everything staged and close, from any row (in the filter editor, <kbd>Enter</kbd> takes the step) |
| <kbd>Ctrl</kbd>+<kbd>Enter</kbd> or <kbd>Ctrl</kbd>+<kbd>J</kbd> | Apply from anywhere. If you are editing a row, datui saves it first. <kbd>Ctrl</kbd>+<kbd>Enter</kbd> needs a terminal that tells it from <kbd>Enter</kbd>; <kbd>Ctrl</kbd>+<kbd>J</kbd> works on every terminal |
| <kbd>Esc</kbd> | Close an open picker or filter editor; otherwise close without changing anything |
| <kbd>C</kbd> | Clear the current tab's staged state |

Sidebar filters and sort apply to the current query or reshape result. Running
a new query clears them, so apply the query first and the sidebar settings
afterward. The footer names the filters and the sort, and shows the cursor's row and
the number of rows kept: `1 / 30`. **Info** shows the dataset's total.
Canceling the sidebar discards your staged changes; reopening it shows what is
applied.

## Columns tab

![The Sort & Filter sidebar on its Columns tab, find vit, vit_a and vit_c hidden (⊘); behind it the 30 chicken dishes with 40 g of protein or more, the footer reading has letters "chicken" · protein >= 40 · calories ▼](../demos/screenshots/sort-filter-columns.png)

Which chicken dishes have at least 40 g of protein? The
[five steps above](#filter-sort-and-hide-columns) keep 30 of 515, led by
McDonald's 20 piece Buttermilk Crispy Chicken Tenders. Then <kbd>s</kbd> again,
<kbd>↑</kbd> <kbd>→</kbd> to **Columns**, and <kbd>↓</kbd> and `vit` show the
two hidden columns.

The tab has one row per column. A row shows the column's lock, its place and
direction in the sort (`1▲`, `2▼`), any width set by hand, and `⊘` when it is
hidden. In the table, each sorted column's header carries its direction
(▲/▼), so you can see the sort, and <kbd>r</kbd> reversing it, at a glance.
<kbd>↓</kbd> from the tab bar reaches the find field; type in it to narrow the
list. <kbd>↓</kbd> again moves into the list, starting on the table's column
cursor (or the first match):

| Key | Action |
|---|---|
| <kbd>↑</kbd> <kbd>↓</kbd> <kbd>PgUp</kbd> <kbd>PgDn</kbd> <kbd>Home</kbd> <kbd>End</kbd> | Move in the list; <kbd>↓</kbd> stops at the last column, and `… 12 more` counts those out of view above and below |
| <kbd>Space</kbd> <kbd>→</kbd> | Cycle this column's sort: none, ascending, descending (<kbd>←</kbd> steps back) |
| <kbd>Del</kbd> | Remove this column from the sort |
| <kbd>1</kbd> to <kbd>9</kbd> | Put this column at that position in the sort order; <kbd>0</kbd> removes it. A digit past the end of the order says so on the status line |
| <kbd>[</kbd> <kbd>]</kbd> | Move this column earlier or later in the sort order |
| <kbd>+</kbd> <kbd>-</kbd> | Move this column left or right in the table |
| <kbd>L</kbd> | Freeze this column and every column above it on the left |
| <kbd>v</kbd> | Hide or show this column (it keeps its place in the list, dimmed) |
| <kbd>&lt;</kbd> <kbd>&gt;</kbd> (<kbd>,</kbd> <kbd>.</kbd>) | Make this column 4 cells narrower or wider |
| <kbd>f</kbd> | Fit this column to the rows on screen; the list shows `fit` until you apply |
| <kbd>w</kbd> | Back to the automatic width |

### Column widths

Each column keeps the width it was first drawn at, so paging, scrolling,
reordering, hiding and opening a sidebar move nothing. A longer value on a
later page ends in `…` (ASCII `...`).

| Column | Automatic width |
|---|---|
| Text, lists, structs and names | The first page's widest, at most two fifths of the window: 32 cells at 80 columns, 48 at 120 (16 to 64) |
| Numbers, dates, times, flags | The widest value seen so far, never cut; paging does not narrow it |

The last column on screen also takes the room left at the right edge, so a
long text there shows more of each value. A number column, which sits flush
right, and a width set by hand keep their width.

A number is cut only when it is the first scrolling column and has no room;
otherwise it stays off screen until a scroll brings it in whole.

A query, a pivot or melt, drilling down or back up, a new sort, <kbd>r</kbd>
and a new filter change the rows, so automatic widths are learned again from
the first page they show.

At the table, the [column cursor](#move-across-a-wide-table)'s column takes
<kbd>&lt;</kbd> <kbd>&gt;</kbd> (4 cells narrower or wider), <kbd>=</kbd> (fit
to the rows on screen) and <kbd>w</kbd> (automatic) at once, so you see each
change as you make it. The Columns tab stages the same keys for any column until
<kbd>Enter</kbd>.

A width set with <kbd>&lt;</kbd> <kbd>&gt;</kbd>, <kbd>=</kbd> or <kbd>f</kbd> is kept through
paging, resizing and reordering until <kbd>w</kbd>, <kbd>C</kbd> or
<kbd>R</kbd>. Text gets exactly that width; a number column is never narrower
than its numbers. Applying only width changes leaves the table on the page
you were on.

The space between columns is the `display.cell_padding` setting:
`"comfortable"` (2 cells, the default), `"compact"` (1) or a number. See the
[settings reference](../reference/settings.md#display).

### Frozen columns

Frozen columns stay at the left edge, left of a `│`, while the rest scroll.
When the window is too narrow for all of them beside a usable scrolling
column, the separator turns dashed (`┆`, ASCII `:`) and the frozen columns
that do not fit scroll after it, so every column stays reachable. The freeze
is kept: a wider window shows them all frozen again. A value or name cut
short at the edge of its column ends in `…` (ASCII `...`).

Every column carries its own direction, so `calories` can run descending while
`restaurant` runs ascending. Nulls go last in either direction.

Back in the main view, <kbd>r</kbd> reverses every direction at once and
<kbd>R</kbd> resets everything: query, filters, sort, column order, hidden
columns and widths, frozen columns, pivot/melt, drill-down and the applied view.

## Move across a wide table

The table has a column cursor as well as a row cursor: the cursor's column is
tinted from header to last row, and the cell where it crosses the current row
stands out from both. On a 16-color terminal, or with `NO_COLOR`, its header
and that cell are drawn reversed.

| Key | Moves |
|---|---|
| <kbd>←</kbd> <kbd>→</kbd> or <kbd>h</kbd> <kbd>l</kbd> | The cursor one column. The columns scroll only when it would leave the screen |
| <kbd>Shift</kbd>+<kbd>←</kbd> <kbd>→</kbd> | A page of columns; the cursor goes to its first column |
| <kbd>{</kbd> <kbd>}</kbd> | The cursor to the first column, or to the last on the last page |
| <kbd>g</kbd> | The cursor to a column you name: type to narrow the list, <kbd>Enter</kbd> goes |

- <kbd>Shift</kbd>+<kbd>→</kbd> starts the next page at the first column not shown whole, so
  a column cut off at the edge shows whole on the next page. A column wider than the
  window still moves one at a time.
- The last page is full: it ends with the last column.
- <kbd>Shift</kbd>+<kbd>←</kbd> right after <kbd>Shift</kbd>+<kbd>→</kbd> goes back to the page it left;
  otherwise it shows the previous page, ending with the column just left of
  the first one shown.
- <kbd>g</kbd> does not scroll to a column already whole on screen. Any other
  column becomes the first after the frozen ones, or shows on the last page.
- Frozen columns stay put, and the cursor walks them too: <kbd>h</kbd> from
  the first scrolling column goes to the last frozen one, and <kbd>l</kbd>
  back goes to the first scrolling column, scrolling back to it.
- At the last page, <kbd>Shift</kbd>+<kbd>→</kbd> takes the cursor to the last
  column; at the first, <kbd>Shift</kbd>+<kbd>←</kbd> takes it to the page's
  first column, then the first.
- The cursor stays on its column when columns are hidden, moved or frozen in
  the sidebar; when its own column is hidden, the column that takes its place
  takes the cursor.
- <kbd>g</kbd> lists the columns the table shows, in its order. Hidden
  columns are not listed: show them with <kbd>v</kbd> on the Columns tab. A
  frozen column is on screen already, so choosing it moves nothing.

<kbd>H</kbd> and <kbd>L</kbd> move the cursor's column one place left or
right, and the cursor moves with it. They change the same column order as
<kbd>+</kbd> <kbd>-</kbd> on the Columns tab, and <kbd>R</kbd> puts it back. A frozen column
moves among the frozen ones, and a scrolling column among the scrolling ones.

The keys that act on one column act on the cursor's:

| Key | On the cursor's column |
|---|---|
| <kbd>F</kbd> | [Value counts](value-counts.md) |
| <kbd>[</kbd> <kbd>]</kbd> | Sort by it, ascending or descending, in place of the sort in effect; again to take the sort away |
| <kbd>+</kbd> <kbd>-</kbd> | [Filter on its cell](#filter-on-a-cell) |
| <kbd>s</kbd> | The sidebar opens with its Columns cursor there, and a new filter starts on it |
| <kbd>y</kbd> | The Cell scope [copies](copying.md) its value in the current row |
| <kbd>Space</kbd> | The [inspector](inspecting-rows.md) opens on its field |
| <kbd>/</kbd> | <kbd>Ctrl</kbd>+<kbd>L</kbd> in the prompt [finds](finding.md) in it alone; a match moves the cursor to its column |

Once the column cursor moves, the footer offers those keys: `+/- Filter  [/] Sort
F Counts`. It also shows the cursor's column, `col 43/300`, before the row, while there
is room. The count covers the columns the table shows, frozen ones first;
hidden columns are not counted.

## Sort & Filter tab

This tab shows what is in effect, in two sections. **Sort** has one row per
sort key, in order (`1 ▲ restaurant`), then `add sort…`. **Filters** has one
row per filter (column, operator, value, and how it joins the row above:
**and**/**or**), then `add filter…`.

| Key | On a sort | On a filter |
|---|---|---|
| <kbd>Space</kbd> | Flip ascending and descending | Edit it: column, operator, value |
| <kbd>←</kbd> <kbd>→</kbd> | Flip ascending and descending | Toggle **and**/**or** |
| <kbd>[</kbd> <kbd>]</kbd> | Move it earlier or later in the sort | Move it up or down the list |
| <kbd>d</kbd> <kbd>Del</kbd> | Remove it | Remove it |

<kbd>Space</kbd> on `add sort…` opens a list of the columns not sorted yet, on
the table's column cursor: type to narrow, <kbd>Enter</kbd> adds the column as
the last key, ascending. <kbd>Space</kbd> on `add filter…` starts a new
filter on the column cursor's column. <kbd>C</kbd> removes every sort and
filter. While something is staged, the footer's `Apply` is in the accent.

Editing a filter takes three steps on the row: pick the column (type to
narrow, <kbd>↑</kbd> <kbd>↓</kbd> move, <kbd>Enter</kbd> chooses), pick the
operator the same way, then type the value. <kbd>Enter</kbd> saves the row;
<kbd>Esc</kbd> discards only that edit. Then <kbd>Enter</kbd> again applies.

| Operator | Meaning |
|---|---|
| `=` `!=` | equal, not equal |
| `<` `>` `<=` `>=` | less, greater, or equal |
| `outside` | below the first value or above the second, written `LOW..HIGH`: `outside -5..60` keeps `-7` and `75` |
| `between` | from the first value to the second, both included: `between -5..60` keeps `-5`, `0` and `60`, what `outside -5..60` leaves out but nulls |
| `contains` `!contains` | text contains, or does not contain, the value |
| `is null` `not null` | the value is null, or is not; these take no value |

The operator list offers what the column's type takes: a number, date or time
has no `contains`, text no `outside` or `between`, and a flag only `=`, `!=` and
the null tests. <kbd>o</kbd> and <kbd>O</kbd> in
[Analysis](analysis-features.md#distribution) add one for you.

The value is read as the column's type, so `> 1000` on a number column is a
numeric comparison and `>= 2024-01-01` on a date column compares dates:

| Column | Write the value as |
|---|---|
| Whole number, float | `1000`, `-3.5`, `1e-6`; a float compares exactly, so `= 0.3` does not hold `0.1 + 0.2` |
| Flag | `true` or `false` |
| Date | `2024-01-01` |
| Date and time | `2024-01-01` (its midnight), `2024-01-01 05:30`, `2024-01-01T05:30:00.25`; a column with a time zone reads the clock there, and an offset (`+01:00`, `Z`) names the instant instead |
| Time | `05:30`, `05:30:00`, `05:30:00.25` |
| Duration | `1d 2h 30m`, `90s`, `16.5ms`, `-1m 30s`, as the table shows them: numbers of `d` `h` `m` `s` `ms` `us` `ns`, a fraction to the nanosecond, and a sign in front for the whole |
| Decimal | `1.5`, read at the column's scale, so it is `1.50` |

If the column cannot read a value, the sidebar stays open and the line above
the keys says why, such as `day: "2024-13-01" is not a date written YYYY-MM-DD`.
A local time that the time zone skips or repeats (on the night the clocks
change) needs an offset. Filters stay in place while you chart, analyze or export, and are
saved in [views](views.md).

## From the command line

For anything more involved, a SQL `WHERE` or the `where` clause of a
[q query](../reference/query-syntax.md#where-clause) takes
expressions, `OR` groups and date arithmetic.
