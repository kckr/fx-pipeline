"""Self-contained HTML report, built only from the mart and ops views.

Every number on the page comes from SQL. The browser only draws and formats, so the report always agrees
with the database. plotly.js is copied from the installed plotly package into the page, so the file opens
offline and can be emailed as is (--cdn makes it smaller but needs internet to view).
"""

from __future__ import annotations

import html
import importlib.resources
import json
import re
from datetime import date
from pathlib import Path
from string import Template
from typing import Any

from . import __version__, db
from .config import Config
from .db import Connection
from .errors import FxpipeError

# Diverging scale for the year-end change table: blue (gained against the reporting currency) <-> red,
# neutral gray midpoint. Light and dark steps from the same palette as the charts.
_DIVERGING = {
    "light": {"mid": "#efefef", "pos": "#2370cd", "neg": "#ec4647", "dark_ink": "#191919"},
    "dark": {"mid": "#383838", "pos": "#338ced", "neg": "#eb6263", "dark_ink": "#0b0b0b"},
}
_HEAT_CAP_PCT = 15.0  # changes beyond +/-15 % get the full color

STATUS = {  # icon + label, never color alone
    "SUCCEEDED": ("good", "✓"),
    "SKIPPED": ("neutral", "–"),
    "RUNNING": ("neutral", "…"),
    "BLOCKED": ("warning", "!"),
    "FAILED": ("critical", "✕"),
}


def build_report(cfg: Config, out_path: Path, *, inline_js: bool = True) -> Path:
    con = db.connect(cfg.db_path, read_only=True)
    try:
        data = _collect(con, cfg)
    finally:
        con.close()
    page = _render(cfg, data, inline_js)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(page, encoding="utf-8", newline="\n")
    return out_path


# --------------------------------------------------------------------------------------------- data
def _collect(con: Connection, cfg: Config) -> dict[str, Any]:
    first, last, n_days = db.one(
        con,
        "SELECT min(rate_date), max(rate_date), count(DISTINCT rate_date) FROM core.fact_fx_rate "
        "WHERE source_code = ? AND from_currency = ?",
        [cfg.source_code, cfg.pivot_currency],
    )
    if not n_days:
        raise FxpipeError("The warehouse is empty: run `python -m fxpipe run` before building the report.")

    dates = [d.isoformat() for (d,) in db.rows(con, "SELECT DISTINCT rate_date FROM mart.fx_rate_published ORDER BY 1")]
    daily = {
        pair: [_round(v) for v in values]
        for pair, values in db.rows(
            con,
            """
            WITH days AS (SELECT DISTINCT rate_date FROM mart.fx_rate_published),
                 pairs AS (SELECT DISTINCT pair FROM mart.fx_rate_published WHERE from_currency <> to_currency)
            SELECT p.pair, list(CAST(r.rate AS DOUBLE) ORDER BY d.rate_date)
            FROM pairs p CROSS JOIN days d
            LEFT JOIN mart.fx_rate_published r ON r.rate_date = d.rate_date AND r.pair = p.pair
            GROUP BY p.pair
            """,
        )
    }
    months = db.rows(
        con,
        "SELECT month_start, max(closing_rate_date) FROM mart.fx_rate_monthly GROUP BY month_start ORDER BY 1",
    )
    monthly = {
        pair: {"avg": [_round(a) for a in avgs], "close": [_round(c) for c in closes]}
        for pair, avgs, closes in db.rows(
            con,
            """
            WITH m AS (SELECT DISTINCT month_start FROM mart.fx_rate_monthly),
                 pairs AS (SELECT DISTINCT pair FROM mart.fx_rate_monthly WHERE from_currency <> to_currency)
            SELECT p.pair,
                   list(CAST(r.avg_rate AS DOUBLE) ORDER BY m.month_start),
                   list(CAST(r.closing_rate AS DOUBLE) ORDER BY m.month_start)
            FROM pairs p CROSS JOIN m
            LEFT JOIN mart.fx_rate_monthly r ON r.month_start = m.month_start AND r.pair = p.pair
            GROUP BY p.pair
            """,
        )
    }
    stats = {
        pair: {
            "latest": _round(latest),
            "latest_date": latest_date.isoformat(),
            "chg_1m": _pct(chg_1m),
            "chg_1y": _pct(chg_1y),
            "low_1y": _round(low),
            "high_1y": _round(high),
        }
        for pair, latest, latest_date, chg_1m, chg_1y, low, high in db.rows(
            con,
            """
            WITH cur AS (
                SELECT pair, rate, rate_date FROM mart.fx_rate_published
                WHERE rate_date = (SELECT max(rate_date) FROM mart.fx_rate_published) AND from_currency <> to_currency
            )
            SELECT c.pair, CAST(c.rate AS DOUBLE), c.rate_date,
                   100 * (c.rate / (SELECT p.rate FROM mart.fx_rate_published p WHERE p.pair = c.pair
                                     AND p.rate_date <= c.rate_date - INTERVAL 1 MONTH
                                     ORDER BY p.rate_date DESC LIMIT 1) - 1),
                   100 * (c.rate / (SELECT p.rate FROM mart.fx_rate_published p WHERE p.pair = c.pair
                                     AND p.rate_date <= c.rate_date - INTERVAL 1 YEAR
                                     ORDER BY p.rate_date DESC LIMIT 1) - 1),
                   (SELECT CAST(min(p.rate) AS DOUBLE) FROM mart.fx_rate_published p
                     WHERE p.pair = c.pair AND p.rate_date > c.rate_date - INTERVAL 1 YEAR),
                   (SELECT CAST(max(p.rate) AS DOUBLE) FROM mart.fx_rate_published p
                     WHERE p.pair = c.pair AND p.rate_date > c.rate_date - INTERVAL 1 YEAR)
            FROM cur c
            """,
        )
    }
    latest_matrix = {
        (f, t): float(r)
        for f, t, r in db.rows(
            con, "SELECT from_currency, to_currency, rate FROM mart.fx_rate_published WHERE rate_date = ?", [last]
        )
    }
    yearly = db.rows(
        con,
        "SELECT year, from_currency, closing_change_pct, CAST(avg_rate AS DOUBLE), CAST(closing_rate AS DOUBLE), "
        "is_complete FROM mart.fx_rate_yearly WHERE to_currency = ? AND from_currency <> ? ORDER BY year",
        [cfg.reporting_currency, cfg.reporting_currency],
    )
    runs = db.rows(
        con,
        "SELECT run_id, status, mode, window_start, window_end, rows_staged, rows_inserted, rows_restated, "
        "duration_ms, coalesce(message, '') FROM ops.load_run ORDER BY run_seq DESC LIMIT 8",
    )
    latest_checks = db.rows(
        con,
        "SELECT check_name, severity, passed, violations FROM ops.dq_result "
        "WHERE run_id = (SELECT run_id FROM ops.load_run ORDER BY run_seq DESC LIMIT 1) ORDER BY checked_at, check_name",
    )
    reconciliation = db.rows(
        con,
        "SELECT reconcile_id, count(*), count(*) FILTER (WHERE passed), max(checked_at) FROM ops.reconciliation "
        "GROUP BY reconcile_id ORDER BY max(checked_at) DESC LIMIT 1",
    )
    publishing = db.rows(
        con,
        "SELECT publish_id, count(*) FILTER (WHERE status = 'SUCCEEDED'), count(*) FILTER (WHERE status = 'SKIPPED'), "
        "count(*) FILTER (WHERE status = 'FAILED'), max(published_at) FROM ops.publish_run "
        "GROUP BY publish_id ORDER BY max(published_at) DESC LIMIT 1",
    )
    # Where the stored rates came from: the API, or a file given with --from-file (such as the test sample).
    origins = db.rows(
        con,
        "SELECT DISTINCT CASE WHEN r.mode = 'file' THEN r.raw_file END FROM core.fact_fx_rate f "
        "JOIN ops.load_run r ON r.run_id = f.run_id",
    )
    return {
        "first": first,
        "last": last,
        "n_days": n_days,
        "dates": dates,
        "daily": daily,
        "months": [m.isoformat() for m, _ in months],
        "month_close_dates": [c.isoformat() for _, c in months],
        "monthly": monthly,
        "stats": stats,
        "matrix": latest_matrix,
        "yearly": yearly,
        "runs": runs,
        "latest_checks": latest_checks,
        "reconciliation": reconciliation,
        "publishing": publishing,
        "origins": [path for (path,) in origins],
    }


def _origin(origins: list[str | None]) -> str:
    files = sorted({Path(p).name for p in origins if p})
    parts = ["the ECB API"] if None in origins else []
    if files:
        parts.append(("the file " if len(files) == 1 else "the files ") + ", ".join(files))
    return "Rates loaded from " + " and ".join(parts) + "."


def _round(value: Any) -> float | None:
    """Seven significant digits: exact for every published rate, ample for derived ones."""
    return None if value is None else float(f"{float(value):.7g}")


def _pct(value: Any) -> float | None:
    return None if value is None else round(float(value), 2)


# --------------------------------------------------------------------------------------------- html
def _e(value: Any) -> str:
    return html.escape("" if value is None else str(value))


def _rate_text(value: float) -> str:
    return f"{value:.6g}"


def _status(status: str) -> str:
    tone, icon = STATUS.get(status, ("neutral", "?"))
    return f'<span class="status status-{tone}"><span aria-hidden="true">{icon}</span> {_e(status.title())}</span>'


def _matrix_html(codes: tuple[str, ...], matrix: dict[tuple[str, str], float], latest: date) -> str:
    head = "".join(f'<th scope="col">{_e(c)}</th>' for c in codes)
    body = []
    for f in codes:
        cells = []
        for t in codes:
            if f == t:
                cells.append('<td class="diag">1</td>')
            elif (f, t) in matrix:
                cells.append(f"<td>{_rate_text(matrix[(f, t)])}</td>")
            else:
                cells.append('<td class="missing">n/a</td>')
        body.append(f'<tr><th scope="row">1 {_e(f)}</th>{"".join(cells)}</tr>')
    return (
        f'<table class="data matrix"><caption>Units of the column currency per 1 unit of the row currency, '
        f'{latest.isoformat()}</caption><thead><tr><th scope="col"></th>{head}</tr></thead>'
        f"<tbody>{''.join(body)}</tbody></table>"
    )


def _mix(a: str, b: str, t: float) -> str:
    pa = [int(a[i : i + 2], 16) for i in (1, 3, 5)]
    pb = [int(b[i : i + 2], 16) for i in (1, 3, 5)]
    return "#" + "".join(f"{round(x + (y - x) * t):02x}" for x, y in zip(pa, pb, strict=True))


def _luminance(hex_color: str) -> float:
    def channel(c: int) -> float:
        s = c / 255
        return s / 12.92 if s <= 0.04045 else ((s + 0.055) / 1.055) ** 2.4

    r, g, b = (channel(int(hex_color[i : i + 2], 16)) for i in (1, 3, 5))
    return 0.2126 * r + 0.7152 * g + 0.0722 * b


def _heat_style(value: float) -> str:
    """Background and text color for both themes, as CSS variables on the cell."""
    parts = []
    for mode, p in _DIVERGING.items():
        t = min(abs(value) / _HEAT_CAP_PCT, 1.0)
        bg = _mix(p["mid"], p["pos"] if value >= 0 else p["neg"], t)
        ink = p["dark_ink"] if _luminance(bg) > 0.33 else "#ffffff"
        parts.append(f"--bg-{mode}:{bg};--fg-{mode}:{ink}")
    return ";".join(parts)


def _yearly_html(cfg: Config, yearly: list[tuple[Any, ...]]) -> tuple[str, str]:
    years = sorted({row[0] for row in yearly})
    complete = {(y, f): c for y, f, _, _, _, c in yearly}
    change = {(y, f): ch for y, f, ch, _, _, _ in yearly}
    average = {(y, f): avg for y, f, _, avg, _, _ in yearly}
    closing = {(y, f): close for y, f, _, _, close, _ in yearly}
    currencies = [c for c in cfg.codes if c != cfg.reporting_currency]

    def year_label(y: int) -> str:
        running = any(not complete.get((y, f), True) for f in currencies)
        return f"{y} YTD" if running else str(y)

    head = "".join(f'<th scope="col">{_e(year_label(y))}</th>' for y in years)
    heat_rows, avg_rows = [], []
    for f in currencies:
        cells = []
        for y in years:
            value = change.get((y, f))
            if value is None:
                cells.append('<td class="heat empty" title="No previous year-end to compare with">&ndash;</td>')
                continue
            title = (
                f"{f}/{cfg.reporting_currency} {year_label(y)}: closing {closing[(y, f)]:.6g}, "
                f"average {average[(y, f)]:.6g}, change {value:+.2f}%"
            )
            cells.append(f'<td class="heat" style="{_heat_style(value)}" title="{_e(title)}">{value:+.1f}%</td>')
        heat_rows.append(f'<tr><th scope="row">{_e(f)}</th>{"".join(cells)}</tr>')
        avg_cells = "".join(
            f"<td>{average[(y, f)]:.6g}</td>" if (y, f) in average else "<td>&ndash;</td>" for y in years
        )
        avg_rows.append(f'<tr><th scope="row">{_e(f)}</th>{avg_cells}</tr>')
    heat = (
        f'<table class="data heatmap"><caption>Change of the year-end closing rate, '
        f"{_e(cfg.reporting_currency)} per 1 unit of each currency</caption>"
        f'<thead><tr><th scope="col"></th>{head}</tr></thead><tbody>{"".join(heat_rows)}</tbody></table>'
    )
    averages = (
        f'<table class="data"><caption>Yearly average rate, {_e(cfg.reporting_currency)} per 1 unit'
        f'</caption><thead><tr><th scope="col"></th>{head}</tr></thead><tbody>{"".join(avg_rows)}</tbody></table>'
    )
    return heat, averages


def _health_html(data: dict[str, Any]) -> str:
    rows = []
    for run_id, status, mode, w_start, w_end, staged, new, restated, duration, message in data["runs"]:
        window = f"{w_start} to {w_end}" if w_start else "file"
        rows.append(
            f"<tr><td><code>{_e(run_id)}</code></td><td>{_status(status)}</td><td>{_e(mode)}</td>"
            f"<td>{_e(window)}</td><td>{staged or 0:,}</td><td>{new or 0:,}</td><td>{restated or 0:,}</td>"
            f'<td>{(duration or 0) / 1000:.1f} s</td><td class="msg">{_e(message)}</td></tr>'
        )
    runs = (
        '<table class="data runs"><caption>Latest load runs (ops.load_run)</caption><thead><tr>'
        '<th scope="col">Run</th><th scope="col">Status</th><th scope="col">Mode</th><th scope="col">Window</th>'
        '<th scope="col">Staged</th><th scope="col">New</th><th scope="col">Restated</th>'
        '<th scope="col">Duration</th><th scope="col">Message</th></tr></thead>'
        f"<tbody>{''.join(rows)}</tbody></table>"
    )

    checks = data["latest_checks"]
    errors = [c for c in checks if not c[2] and c[1] == "error"]
    warnings = [c for c in checks if not c[2] and c[1] == "warn"]
    if not checks:
        check_line = "No checks recorded for the latest run."
    elif errors or warnings:
        failed = ", ".join(f"{n} ({v})" for n, _, _, v in errors + warnings)
        check_line = (
            f"{len(checks) - len(errors) - len(warnings)} of {len(checks)} checks passed. Failed: {_e(failed)}."
        )
    else:
        check_line = f"All {len(checks)} checks passed on the latest load."

    if data["reconciliation"]:
        rid, total, passed, at = data["reconciliation"][0]
        status = "SUCCEEDED" if passed == total else "FAILED"
        recon_line = (
            f"{_status(status)} {passed} of {total} ECB monthly and yearly figures reconcile "
            f"(<code>{_e(rid)}</code>, {at:%Y-%m-%d %H:%M} UTC)."
        )
    else:
        recon_line = (
            "Not run yet: <code>python -m fxpipe reconcile</code> compares the warehouse with the ECB's own averages."
        )

    if data["publishing"]:
        pid, ok, skipped, failed_n, at = data["publishing"][0]
        status = "FAILED" if failed_n else "SUCCEEDED"
        publish_line = (
            f"{_status(status)} {ok} table(s) written, {skipped} unchanged, {failed_n} failed "
            f"(<code>{_e(pid)}</code>, {at:%Y-%m-%d %H:%M} UTC)."
        )
    else:
        publish_line = "Not published yet: <code>python -m fxpipe publish</code> writes the Delta Lake tables."

    return (
        f'{runs}<ul class="facts"><li><strong>Data quality.</strong> {check_line}</li>'
        f"<li><strong>Reconciliation.</strong> {recon_line}</li><li><strong>Lakehouse.</strong> {publish_line}</li></ul>"
    )


def _plotly_js(inline: bool) -> str:
    source = importlib.resources.files("plotly").joinpath("package_data/plotly.min.js").read_text(encoding="utf-8")
    if not inline:
        match = re.search(r"plotly\.js v(\d+\.\d+\.\d+)", source[:500])
        if match is None:
            raise FxpipeError("Could not determine the plotly.js version for --cdn.")
        url = f"https://cdn.jsdelivr.net/npm/plotly.js-dist-min@{match.group(1)}/plotly.min.js"
        return f'<script src="{url}" charset="utf-8"></script>'
    return "<script>" + source.replace("</script", "<\\/script") + "</script>"


def _render(cfg: Config, data: dict[str, Any], inline_js: bool) -> str:
    codes = cfg.codes
    payload = {
        "codes": list(codes),
        "pivot": cfg.pivot_currency,
        "reporting": cfg.reporting_currency,
        "dates": data["dates"],
        "daily": data["daily"],
        "months": data["months"],
        "monthCloseDates": data["month_close_dates"],
        "monthly": data["monthly"],
        "stats": data["stats"],
    }
    options = "".join(f'<option value="{_e(c)}">{_e(c)}</option>' for c in codes)
    heat, averages = _yearly_html(cfg, data["yearly"])
    latest_run = data["runs"][0] if data["runs"] else None
    return _PAGE.substitute(
        title="FX reference rates",
        currencies=_e(", ".join(codes)),
        source=_e(cfg.source_name),
        first=data["first"].isoformat(),
        last=data["last"].isoformat(),
        n_days=f"{data['n_days']:,}",
        n_pairs=len(codes) * (len(codes) - 1),
        generated=db.utcnow().strftime("%Y-%m-%d %H:%M UTC"),
        version=__version__,
        latest_status=_status(latest_run[1]) if latest_run else "",
        origin=_e(_origin(data["origins"])),
        options=options,
        reporting=_e(cfg.reporting_currency),
        matrix=_matrix_html(codes, data["matrix"], data["last"]),
        heat=heat,
        averages=averages,
        health=_health_html(data),
        data_json=json.dumps(payload, separators=(",", ":")).replace("</", "<\\/"),
        plotly=_plotly_js(inline_js),
        app_js=_APP_JS,
    )


_APP_JS = r"""
(() => {
  "use strict";
  const DATA = JSON.parse(document.getElementById("fx-data").textContent);
  const fromSel = document.getElementById("from");
  const toSel = document.getElementById("to");
  const chart = document.getElementById("explorer-chart");
  let current = null;  // the pair on screen: its daily and monthly series
  const note = document.getElementById("explorer-note");
  const tableBody = document.getElementById("month-table-body");
  const rateFmt = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 6 });
  const token = (name) => getComputedStyle(document.body).getPropertyValue(name).trim();
  const rate = (x) => (x === null || x === undefined ? "–" : rateFmt.format(x));
  const pct = (x) => (x === null || x === undefined ? "–" : (x >= 0 ? "+" : "−") + Math.abs(x).toFixed(2) + "%");
  const setText = (id, text) => { document.getElementById(id).textContent = text; };

  function readHash() {
    const m = /^#([A-Z]{3})-([A-Z]{3})$/.exec(window.location.hash);
    if (m && DATA.codes.includes(m[1]) && DATA.codes.includes(m[2])) return [m[1], m[2]];
    return [DATA.pivot, DATA.reporting];
  }

  function renderStats(pair, from, to) {
    const s = DATA.stats[pair];
    setText("stat-latest-label", `Latest, ${to} per 1 ${from}`);
    setText("stat-latest", s ? rate(s.latest) : "–");
    setText("stat-latest-sub", s ? `ECB, ${s.latest_date}` : "");
    setText("stat-1m", s ? pct(s.chg_1m) : "–");
    setText("stat-1y", s ? pct(s.chg_1y) : "–");
    setText("stat-range", s ? `${rate(s.low_1y)} – ${rate(s.high_1y)}` : "–");
  }

  function renderTable(pair) {
    tableBody.replaceChildren();
    const m = DATA.monthly[pair];
    if (!m) return;
    for (let i = DATA.months.length - 1; i >= 0; i -= 1) {
      const tr = document.createElement("tr");
      for (const value of [DATA.months[i].slice(0, 7), rate(m.avg[i]), rate(m.close[i]), DATA.monthCloseDates[i]]) {
        const td = document.createElement("td");
        td.textContent = value;
        tr.appendChild(td);
      }
      tableBody.appendChild(tr);
    }
  }

  function render() {
    const from = fromSel.value;
    const to = toSel.value;
    const pair = `${from}/${to}`;
    history.replaceState(null, "", `#${from}-${to}`);
    setText("table-pair", `${to} per 1 ${from}`);
    if (from === to) {
      note.textContent = "Pick two different currencies: the rate between a currency and itself is always 1.";
      note.hidden = false;
      chart.hidden = true;
      renderStats(null, from, to);
      tableBody.replaceChildren();
      return;
    }
    const daily = DATA.daily[pair];
    if (!daily) {
      note.textContent = `No data for ${pair}.`;
      note.hidden = false;
      chart.hidden = true;
      return;
    }
    note.hidden = true;
    chart.hidden = false;
    const m = DATA.monthly[pair];
    current = { daily, m };
    const span = [DATA.dates[0], DATA.dates[DATA.dates.length - 1]];
    const stepX = DATA.months.concat([DATA.monthCloseDates[DATA.monthCloseDates.length - 1]]);
    const stepY = m.avg.concat([m.avg[m.avg.length - 1]]);
    const surface = token("--surface");
    const traces = [
      { x: DATA.dates, y: daily, type: "scatter", mode: "lines", name: "Daily reference rate",
        line: { color: token("--series-1"), width: 1.5 }, hovertemplate: "%{y:.6~g}<extra>Daily</extra>" },
      { x: stepX, y: stepY, type: "scatter", mode: "lines", name: "Monthly average",
        line: { color: token("--series-2"), width: 2, shape: "hv" }, hovertemplate: "%{y:.6~g}<extra>Month avg</extra>" },
      { x: DATA.monthCloseDates, y: m.close, type: "scatter", mode: "markers", name: "Month-end closing rate",
        marker: { color: token("--series-3"), size: 8, line: { color: surface, width: 2 } },
        hovertemplate: "%{y:.6~g}<extra>Month end</extra>" },
    ];
    const ink = token("--text-secondary");
    const layout = {
      paper_bgcolor: "rgba(0,0,0,0)", plot_bgcolor: "rgba(0,0,0,0)",
      font: { family: "system-ui, -apple-system, 'Segoe UI', sans-serif", size: 12, color: ink },
      margin: { l: 64, r: 16, t: 44, b: 36 },
      hovermode: "x unified",
      hoverlabel: { bgcolor: surface, bordercolor: token("--border"), font: { color: token("--text-primary") } },
      modebar: { bgcolor: "rgba(0,0,0,0)", color: ink, activecolor: token("--text-primary") },
      showlegend: true,
      legend: { orientation: "h", x: 0, y: -0.12, font: { color: ink } },
      xaxis: {
        // Explicit range: autorange pads the axis past the last rate, and the range buttons count back
        // from the axis end, so "1M" would otherwise show an empty month after the data.
        type: "date", range: span, autorange: false, showgrid: false, linecolor: token("--axis"), ticks: "outside", tickcolor: token("--axis"),
        showspikes: true, spikemode: "across", spikedash: "solid", spikethickness: 1, spikecolor: token("--axis"),
        rangeselector: {
          x: 0, y: 1.02, yanchor: "bottom", bgcolor: token("--surface-2"), activecolor: token("--accent-wash"),
          bordercolor: token("--border"), borderwidth: 1, font: { color: token("--text-primary") },
          buttons: [
            { count: 1, label: "1M", step: "month", stepmode: "backward" },
            { count: 6, label: "6M", step: "month", stepmode: "backward" },
            { count: 1, label: "1Y", step: "year", stepmode: "backward" },
            { count: 5, label: "5Y", step: "year", stepmode: "backward" },
            { step: "all", label: "All" },
          ],
        },
      },
      yaxis: { title: { text: `${to} per 1 ${from}` }, range: yRange(span[0], span[1]), autorange: false, automargin: true, gridcolor: token("--grid"), zeroline: false,
               linecolor: token("--axis"), tickformat: ".5~g" },
    };
    Plotly.react(chart, traces, layout, {
      displaylogo: false, responsive: true, modeBarButtonsToRemove: ["select2d", "lasso2d", "autoScale2d"],
      displayModeBar: window.matchMedia("(max-width: 640px)").matches ? false : "hover",
    });
    if (!chart.dataset.bound) {
      chart.on("plotly_relayout", onRelayout);
      chart.dataset.bound = "1";
    }
    chart.setAttribute("aria-label", `Daily ${pair} reference rate with monthly average and month-end rate`);
    renderStats(pair, from, to);
    renderTable(pair);
  }

  // Fit the y axis to the rates inside the visible dates, so a 1M view is not a flat line.
  function yRange(x0, x1) {
    const a = Date.parse(String(x0).slice(0, 10));
    const b = Date.parse(String(x1).slice(0, 10));
    let lo = Infinity;
    let hi = -Infinity;
    const take = (y) => { if (y != null) { lo = Math.min(lo, y); hi = Math.max(hi, y); } };
    DATA.dates.forEach((d, i) => { const t = Date.parse(d); if (t >= a && t <= b) take(current.daily[i]); });
    DATA.monthCloseDates.forEach((d, i) => { const t = Date.parse(d); if (t >= a && t <= b) take(current.m.close[i]); });
    DATA.months.forEach((d, i) => {  // a monthly-average step is visible if its month overlaps the range
      if (Date.parse(d) <= b && Date.parse(DATA.monthCloseDates[i]) >= a) take(current.m.avg[i]);
    });
    if (!Number.isFinite(lo)) return undefined;
    const pad = (hi - lo) * 0.08 || Math.abs(hi) * 0.005 || 0.01;
    return [lo - pad, hi + pad];
  }

  let adjusting = false;
  function onRelayout(ev) {
    if (adjusting || !current) return;
    let x0;
    let x1;
    if (ev["xaxis.autorange"]) {  // "All" button or double-click: back to the data, without padding
      [x0, x1] = [DATA.dates[0], DATA.dates[DATA.dates.length - 1]];
    } else if (ev["xaxis.range"]) {
      [x0, x1] = ev["xaxis.range"];
    } else if (ev["xaxis.range[0]"] !== undefined) {
      [x0, x1] = [ev["xaxis.range[0]"], ev["xaxis.range[1]"]];
    } else {
      return;
    }
    adjusting = true;
    Plotly.relayout(chart, { "xaxis.range": [x0, x1], "xaxis.autorange": false, "yaxis.range": yRange(x0, x1) })
      .finally(() => { adjusting = false; });
  }

  const [from0, to0] = readHash();
  fromSel.value = from0;
  toSel.value = to0;
  fromSel.addEventListener("change", render);
  toSel.addEventListener("change", render);
  document.getElementById("swap").addEventListener("click", () => {
    [fromSel.value, toSel.value] = [toSel.value, fromSel.value];
    render();
  });
  window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", render);
  render();
})();
"""

_PAGE = Template(r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="generator" content="fxpipe $version">
<title>$title</title>
<style>
  :root { color-scheme: light dark; }
  body {
    color-scheme: light;
    --page: #f9f9f9; --surface: #ffffff; --surface-2: #f3f3f3; --text-primary: #191919;
    --text-secondary: #666666; --grid: #e7e7e7; --axis: #c2c2c2; --border: rgba(11,11,11,0.10);
    --accent-wash: #cce3fd; --series-1: #257de0; --series-2: #f47230; --series-3: #00b894;
    --heat-pos: #2370cd; --heat-neg: #ec4647; --good: #006c10; --warning: #8a5a00; --critical: #b42324;
    margin: 0; background: var(--page); color: var(--text-primary);
    font: 14px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif;
  }
  @media (prefers-color-scheme: dark) {
    :root:where(:not([data-theme="light"])) body {
      color-scheme: dark;
      --page: #0b0b0b; --surface: #191919; --surface-2: #232323; --text-primary: #efefef;
      --text-secondary: #9c9c9c; --grid: #303030; --axis: #474747; --border: rgba(255,255,255,0.10);
      --accent-wash: #0f4a96; --series-1: #338ced; --series-2: #e76624; --series-3: #00a888;
      --heat-pos: #338ced; --heat-neg: #eb6263; --good: #53c556; --warning: #fbb315; --critical: #eb6263;
    }
  }
  main { max-width: 1160px; margin: 0 auto; padding: 24px 16px 48px; }
  header.top { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: flex-end; gap: 12px; margin-bottom: 20px; }
  h1 { font-size: 24px; margin: 0; letter-spacing: -0.01em; }
  h2 { font-size: 17px; margin: 0 0 4px; }
  .sub, .desc, caption, .facts, footer { color: var(--text-secondary); }
  .sub { margin: 4px 0 0; }
  section { background: var(--surface); border: 1px solid var(--border); border-radius: 12px; padding: 18px 20px; margin-bottom: 16px; }
  section, .grid-2 > * { min-width: 0; }  /* let wide tables scroll inside their card instead of widening the page */
  @media (max-width: 640px) { section { padding: 14px 12px; } }
  .desc { margin: 0 0 14px; max-width: 75ch; }
  .controls { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; margin-bottom: 14px; }
  .controls label { color: var(--text-secondary); }
  select, button {
    font: inherit; color: var(--text-primary); background: var(--surface-2); border: 1px solid var(--border);
    border-radius: 8px; padding: 6px 10px; min-height: 36px;
  }
  button { cursor: pointer; }
  select:focus-visible, button:focus-visible, summary:focus-visible { outline: 2px solid var(--series-1); outline-offset: 2px; }
  .tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 12px; margin-bottom: 8px; }
  .tile { border: 1px solid var(--border); border-radius: 10px; padding: 10px 12px; }
  .tile .label { color: var(--text-secondary); font-size: 12.5px; }
  .tile .value { font-size: 22px; font-weight: 600; margin-top: 2px; }
  .tile .note { color: var(--text-secondary); font-size: 12px; }
  #explorer-chart { width: 100%; height: 440px; }
  #explorer-note { padding: 40px 0; text-align: center; color: var(--text-secondary); }
  .grid-2 { display: grid; grid-template-columns: 1fr; gap: 16px; }
  .scroll { overflow-x: auto; }
  table.data { border-collapse: collapse; width: 100%; font-variant-numeric: tabular-nums; font-size: 13px; }
  table.data caption { text-align: left; padding: 0 0 8px; font-size: 13px; }
  table.data th, table.data td { padding: 6px 8px; text-align: right; border-bottom: 1px solid var(--grid); white-space: nowrap; }
  table.data th:first-child { text-align: left; }
  table.data thead th { color: var(--text-secondary); font-weight: 600; }
  table.matrix td.diag { color: var(--text-secondary); }
  td.heat { background: var(--bg-light); color: var(--fg-light); border: 2px solid var(--surface); border-radius: 6px; text-align: center; }
  td.heat.empty { background: transparent; color: var(--text-secondary); }
  @media (prefers-color-scheme: dark) {
    :root:where(:not([data-theme="light"])) td.heat { background: var(--bg-dark); color: var(--fg-dark); }
    :root:where(:not([data-theme="light"])) td.heat.empty { background: transparent; color: var(--text-secondary); }
  }
  .legend { display: flex; flex-wrap: wrap; gap: 14px; margin-top: 10px; color: var(--text-secondary); font-size: 12.5px; }
  .swatch { display: inline-block; width: 12px; height: 12px; border-radius: 3px; vertical-align: -1px; margin-right: 6px; }
  details { margin-top: 12px; }
  summary { cursor: pointer; color: var(--text-secondary); }
  details .scroll { max-height: 320px; overflow-y: auto; margin-top: 8px; }
  table.runs td.msg { white-space: normal; text-align: left; max-width: 280px; color: var(--text-secondary); }
  table.runs td:nth-child(-n+4) { text-align: left; }
  .status { font-weight: 600; white-space: nowrap; }
  .status-good { color: var(--good); } .status-warning { color: var(--warning); }
  .status-critical { color: var(--critical); } .status-neutral { color: var(--text-secondary); }
  .facts { padding-left: 18px; margin: 12px 0 0; }
  .facts strong { color: var(--text-primary); }
  code { font-size: 12px; }
  footer { font-size: 12.5px; max-width: 90ch; }
  .origin { color: var(--text-secondary); font-size: 13px; margin-top: 2px; }
  @media (min-width: 900px) { .grid-2 { grid-template-columns: 1fr 1fr; } }
</style>
</head>
<body>
<main>
  <header class="top">
    <div>
      <h1>FX reference rates</h1>
      <p class="sub">$currencies &middot; $source, $first to $last &middot; $n_days publication days, $n_pairs currency pairs &middot; generated $generated</p>
    </div>
    <div>Latest load: $latest_status<div class="origin">$origin</div></div>
  </header>

  <section aria-labelledby="explorer-title">
    <h2 id="explorer-title">Rate explorer</h2>
    <p class="desc">Daily ECB reference rate for any pair, with the monthly average (typical for translating income and
      expenses) and the month-end closing rate (typical for balance sheet items). Rates between two non-euro currencies
      are derived through the EUR rates.</p>
    <div class="controls">
      <label for="from">From</label><select id="from">$options</select>
      <button id="swap" type="button" aria-label="Swap currencies">&#8644;</button>
      <label for="to">To</label><select id="to">$options</select>
    </div>
    <div class="tiles">
      <div class="tile"><div class="label" id="stat-latest-label">Latest</div><div class="value" id="stat-latest">&ndash;</div><div class="note" id="stat-latest-sub"></div></div>
      <div class="tile"><div class="label">Change vs 1 month earlier</div><div class="value" id="stat-1m">&ndash;</div></div>
      <div class="tile"><div class="label">Change vs 1 year earlier</div><div class="value" id="stat-1y">&ndash;</div></div>
      <div class="tile"><div class="label">Range over the last year</div><div class="value" id="stat-range">&ndash;</div></div>
    </div>
    <p id="explorer-note" hidden></p>
    <div id="explorer-chart" role="img" aria-label="Rate chart"></div>
    <details>
      <summary>Monthly table: <span id="table-pair"></span></summary>
      <div class="scroll">
        <table class="data"><thead><tr><th scope="col">Month</th><th scope="col">Average</th><th scope="col">Closing</th><th scope="col">Closing date</th></tr></thead>
        <tbody id="month-table-body"></tbody></table>
      </div>
    </details>
  </section>

  <div class="grid-2">
    <section aria-labelledby="matrix-title">
      <h2 id="matrix-title">Cross rates on the latest publication day</h2>
      <p class="desc">Read across: 1 unit of the row currency equals this many units of the column currency.</p>
      <div class="scroll">$matrix</div>
    </section>
    <section aria-labelledby="years-title">
      <h2 id="years-title">Year-end change against $reporting</h2>
      <p class="desc">How many $reporting one unit of each currency bought at year end, compared with the previous year end.</p>
      <div class="scroll">$heat</div>
      <div class="legend">
        <span><span class="swatch" style="background:var(--heat-pos)"></span>Currency gained against $reporting</span>
        <span><span class="swatch" style="background:var(--heat-neg)"></span>Currency lost against $reporting</span>
        <span>Full color at &plusmn;15%. YTD = year still running.</span>
      </div>
      <details><summary>Yearly average rates</summary><div class="scroll">$averages</div></details>
    </section>
  </div>

  <section aria-labelledby="health-title">
    <h2 id="health-title">Pipeline health</h2>
    <p class="desc">Straight from the audit tables, so the report shows how the data was produced as well as the data.</p>
    <div class="scroll">$health</div>
  </section>

  <footer>
    <p>Rate = units of the second currency per 1 unit of the first. Source: $source, published by the ECB for information
      purposes only. Weekends and TARGET holidays use the last published rate. Every number on this page is read from the
      warehouse views (mart.*, ops.*); the browser only draws them. fxpipe $version.</p>
  </footer>
</main>
<script type="application/json" id="fx-data">$data_json</script>
$plotly
<script>$app_js</script>
</body>
</html>
""")
