# Power BI setup (Desktop)

## 1. Connect
1. **Get data -> PostgeSQL database**, server `localhost:5432`, database `stocks`.
2. Data connectivity mode: **DirectQuery** (required for automatic page refresh).
3. Credentials: *Database* tab, `stocks` / `stocks`.
4. Select view **`v_dashboard_recent`** (live page). Optionally also `v_dashboard` for a history page.
5. Rename the table to `Bars` (the measures in `measures.dax` use this name).

## 2. Automatic page refresh
Select the page canvas -> *Format page* -> **Page Refresh** -> On -> *Auto page refresh*-> **10 seconds**.
(In the Power BI Service the minimum interval depends on the capacity and admin settings; Desktop is enough for the thesis demo.)

## 3. Measures
Create a measure table (*Enter data* -> empty table `_Measures`) and paste each measure from
`measures.dax` (one *New measure* per block).

## 4. Layout (thesis Figure 4, TradingView style)
| Area | Visual | Fields |
|---|---|---|
| Header | Slicer (dropdown, single select) | `symbol` |
| Header | 3 x Card (new) | `Last Price`, `Daily Change Label` (font color -> fx -> field value `Daily Change Color`), `Last Update` |
| Main | Line chart (or candlestick, see below) | X: `ts_local`, Y: `Close Price`, `SMA 20`; visual filter `In Last Hour = 1` |
| Under main | Clustered column chart | X: `ts_local`, Y: `Volume`; Columns -> Colors -> fx -> field value `Volume Color` |
| Panel 2 | Line chart | X: `ts_local`, Y: `RSI 14`; Analytics -> Constant line 70 and 30; Y axis 0-100 |
| Panel 3 | Line and clustered column chart | X: `ts_local`, Columns: `MACD Hist` (color by `MACD Hist Color`), Lines: `MACD Line`, `MACD Signal` |

Set the X axis of every chart to **Continuous** and sync the axes so the panel line up.

## Candlestick
Power BI has no built-in candlestick cisual. Options: import a candlestick custom visual
from AppSource, or use the **Deneb** visual (Vega-Lite) and map `open/high/low/close`.
If custom visuals are blocked, keep the line chart on `Close Price` (the thesis already
describes this fallback in 3.3.3).

## 5. Timestamps
`ts_local` is Europe/Budapest time. US market hours are ~15:30-22:00 Budapest time;
use `BTC-USD` to demo outside those hours (crypto trades 24/7).