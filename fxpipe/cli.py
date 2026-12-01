"""Command line: python -m fxpipe <command>. Results go to stdout, logs to stderr.

Exit codes: 0 success, 1 error (configuration, source, database, publish), 2 data refused by a rule
(load blocked by checks or by a restatement, failed warehouse checks, failed reconciliation).
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections.abc import Sequence
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from . import __version__, db, logs, quality
from .config import ROOT, Config
from .errors import DataRejected, FxpipeError
from .pipeline import LoadResult, new_run_id, run_load

log = logging.getLogger("fxpipe")
QUERY_DIR = ROOT / "sql" / "queries"


# --------------------------------------------------------------------------------------------- output
def _cell(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, Decimal):
        text = format(value, "f")
        return text.rstrip("0").rstrip(".") if "." in text else text
    if isinstance(value, float):
        return f"{value:.6f}".rstrip("0").rstrip(".")
    return str(value)


def _is_number(text: str) -> bool:
    try:
        float(text)
    except ValueError:
        return False
    return True


def format_table(headers: Sequence[str], rows: Sequence[Sequence[Any]], max_rows: int = 60) -> str:
    """Plain ASCII table (safe on any console, including Windows code pages)."""
    shown = [[_cell(v) for v in r] for r in rows[:max_rows]]
    widths = [max([len(h)] + [len(r[i]) for r in shown]) for i, h in enumerate(headers)]
    line = "+" + "+".join("-" * (w + 2) for w in widths) + "+"

    def render(cells: Sequence[str]) -> str:
        parts = [c.rjust(w) if _is_number(c) else c.ljust(w) for c, w in zip(cells, widths, strict=True)]
        return "| " + " | ".join(parts) + " |"

    out = [line, "| " + " | ".join(h.ljust(w) for h, w in zip(headers, widths, strict=True)) + " |", line]
    out += [render(r) for r in shown]
    out.append(line)
    if len(rows) > max_rows:
        out.append(f"... {len(rows) - max_rows} more rows ({len(rows)} in total)")
    return "\n".join(out)


def _check_table(results: Sequence[quality.CheckResult]) -> str:
    def verdict(r: quality.CheckResult) -> str:
        if r.passed:
            return "PASS"
        return "FAIL" if r.severity == quality.ERROR else "WARN"

    return format_table(
        ["check", "severity", "result", "violations"], [(r.name, r.severity, verdict(r), r.violations) for r in results]
    )


def _print_load(r: LoadResult) -> None:
    print(f"\nRun {r.run_id}: {r.status} (mode {r.mode}, window {r.window_start or '-'} .. {r.window_end or '-'})")
    print(
        f"  staged {r.rows_staged:,} | new {r.rows_inserted:,} | restated {r.rows_restated:,} | "
        f"unchanged {r.rows_unchanged:,} | warnings {r.dq_warnings}"
    )
    if r.raw_file:
        print(f"  raw file: {r.raw_file}")
    if r.checks:
        print()
        print(_check_table(r.checks))


# --------------------------------------------------------------------------------------------- commands
def cmd_run(cfg: Config, args: argparse.Namespace) -> int:
    result = run_load(
        cfg,
        start=args.start,
        end=args.end,
        from_file=args.from_file,
        strict=args.strict,
        accept_restatements=args.accept_restatements or cfg.restatements == "apply",
    )
    _print_load(result)
    if args.publish:
        return _publish_and_print(cfg, full=False)
    return 0


def cmd_check(cfg: Config, args: argparse.Namespace) -> int:
    con = db.connect(cfg.db_path)
    try:
        db.migrate(con, cfg)
        check_id = new_run_id(db.utcnow(), prefix="check-")
        results = quality.run(con, quality.warehouse_checks(cfg, db.utcnow().date()))
        quality.record(con, check_id, "warehouse", results, db.utcnow())
    finally:
        con.close()
    print(_check_table(results))
    failed = quality.blocking(results, args.strict)
    if failed:
        print(f"\n{len(failed)} check(s) failed.")
        return 2
    return 0


def cmd_reconcile(cfg: Config, args: argparse.Namespace) -> int:
    from .reconcile import reconcile

    outcome = reconcile(cfg, from_file=args.from_file)
    if not outcome.compared:
        print("No complete month or year in the loaded range to compare with the ECB.")
        return 0
    print(
        format_table(
            ["period", "measure", "compared", "within tolerance", "max abs diff"],
            [(s.period_type, s.measure, s.compared, s.passed, s.max_abs_diff) for s in outcome.summary],
        )
    )
    if outcome.mismatches:
        print("\nMismatches:")
        print(
            format_table(
                ["period_type", "period_start", "currency", "measure", "ecb", "warehouse", "abs_diff", "tolerance"],
                outcome.mismatches,
            )
        )
        return 2
    print(f"\nAll {outcome.compared} ECB figures reconcile with the warehouse (run {outcome.reconcile_id}).")
    return 0


def _publish_and_print(cfg: Config, *, full: bool) -> int:
    from .publish import publish  # deltalake is imported only when publishing

    results = publish(cfg, full=full)
    print()
    print(
        format_table(
            ["table", "mode", "status", "version", "rows written", "rows in table"],
            [(p.table_name, p.mode, p.status, p.delta_version, p.rows_written, p.rows_in_table) for p in results],
        )
    )
    print(f"Delta tables: {cfg.lakehouse_dir}")
    failed = [p.table_name for p in results if p.status == "FAILED"]
    if failed:
        log.error("Publishing failed for %s (see ops.publish_run). The load itself is intact.", ", ".join(failed))
        return 1
    return 0


def cmd_publish(cfg: Config, args: argparse.Namespace) -> int:
    return _publish_and_print(cfg, full=args.full)


def cmd_report(cfg: Config, args: argparse.Namespace) -> int:
    from .report import build_report

    out = build_report(cfg, Path(args.out) if args.out else cfg.report_path, inline_js=not args.cdn)
    print(f"Report written to {out} ({out.stat().st_size / 1e6:.1f} MB). Open it in a browser.")
    return 0


def cmd_query(cfg: Config, args: argparse.Namespace) -> int:
    path = _resolve_query(args.target)
    sql = path.read_text(encoding="utf-8")
    print(f"-- {path.name}\n{sql.strip()}\n")
    _run_sql(cfg, sql, args.max_rows)
    return 0


def cmd_sql(cfg: Config, args: argparse.Namespace) -> int:
    if args.query:
        _run_sql(cfg, args.query, args.max_rows)
        return 0
    print("Read-only SQL shell. End statements with ';'. Type .quit to leave.")
    buffer: list[str] = []
    while True:
        try:
            line = input("fx> " if not buffer else "..> ")
        except EOFError:
            print()
            return 0
        if not buffer and line.strip() in {".quit", ".exit", "quit", "exit"}:
            return 0
        buffer.append(line)
        if line.rstrip().endswith(";"):
            statement = "\n".join(buffer)
            buffer = []
            try:
                _run_sql(cfg, statement, args.max_rows)
            except Exception as exc:  # show the error and keep the shell open
                print(f"Error: {exc}")


def cmd_docs(cfg: Config, args: argparse.Namespace) -> int:
    from .dictionary import DICTIONARY_PATH, build_dictionary

    text = build_dictionary(cfg)
    current = DICTIONARY_PATH.read_text(encoding="utf-8") if DICTIONARY_PATH.exists() else ""
    if args.check:
        if current != text:
            print(f"{DICTIONARY_PATH.relative_to(ROOT)} is out of date. Run: python -m fxpipe docs")
            return 1
        print(f"{DICTIONARY_PATH.relative_to(ROOT)} is up to date.")
        return 0
    DICTIONARY_PATH.write_text(text, encoding="utf-8", newline="\n")
    print(f"Wrote {DICTIONARY_PATH.relative_to(ROOT)}")
    return 0


def _run_sql(cfg: Config, sql: str, max_rows: int) -> None:
    con = db.connect(cfg.db_path, read_only=True)
    try:
        cursor = con.execute(sql)
        headers = [d[0] for d in cursor.description] if cursor.description else []
        rows = cursor.fetchall() if headers else []
    except duckdb.Error as exc:  # a typo in the user's SQL is an error message, not a crash
        raise FxpipeError(f"SQL error: {exc}") from exc
    finally:
        con.close()
    if headers:
        print(format_table(headers, rows, max_rows))
        print(f"{len(rows)} row(s)")
    else:
        print("OK")


def _resolve_query(target: str) -> Path:
    if target.isdigit():
        matches = sorted(QUERY_DIR.glob(f"{int(target):02d}_*.sql"))
        if matches:
            return matches[0]
    path = Path(target)
    if path.is_file():
        return path
    available = ", ".join(p.stem for p in sorted(QUERY_DIR.glob("*.sql")))
    raise FxpipeError(f"No query {target!r}. Available: {available}")


# --------------------------------------------------------------------------------------------- parser
def _date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"not a date (YYYY-MM-DD): {value}") from exc


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m fxpipe",
        description="ECB FX reference rates: load, validate, query, publish and report.",
        epilog="Exit codes: 0 success, 1 error, 2 data refused by a rule.",
    )
    p.add_argument("--version", action="version", version=f"fxpipe {__version__}")
    p.add_argument("--config", type=Path, help="settings file (default: config/pipeline.toml)")
    p.add_argument("--db", type=Path, help="DuckDB database file (default from the config: data/fx.duckdb)")
    p.add_argument("--log-format", choices=["text", "json"], default="text", help="log format on stderr")
    p.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    sub = p.add_subparsers(dest="command", required=True, metavar="command")

    r = sub.add_parser("run", help="fetch, validate and load rates (first run backfills, later runs are incremental)")
    r.add_argument("--start", type=_date, help="first date to request (default: automatic)")
    r.add_argument("--end", type=_date, help="last date to request (default: today)")
    r.add_argument("--from-file", type=Path, help="load a local file in the ECB CSV layout instead of calling the API")
    r.add_argument("--strict", action="store_true", help="treat warnings as errors")
    r.add_argument(
        "--accept-restatements",
        action="store_true",
        help="apply source changes to rates that were already loaded (logged in ops.rate_restatement)",
    )
    r.add_argument("--publish", action="store_true", help="publish to Delta Lake after a successful load")
    r.set_defaults(func=cmd_run)

    c = sub.add_parser("check", help="validate the stored data and the views")
    c.add_argument("--strict", action="store_true", help="fail on warnings as well")
    c.set_defaults(func=cmd_check)

    rc = sub.add_parser("reconcile", help="compare monthly and yearly figures with the ECB's own published averages")
    rc.add_argument("--from-file", type=Path, help="ECB monthly/annual CSV to use instead of calling the API")
    rc.set_defaults(func=cmd_reconcile)

    pb = sub.add_parser("publish", help="publish silver and gold tables to Delta Lake")
    pb.add_argument("--full", action="store_true", help="rewrite every table instead of only what changed")
    pb.set_defaults(func=cmd_publish)

    rp = sub.add_parser("report", help="build the self-contained HTML report")
    rp.add_argument("--out", help="output file (default: reports/<database name>_report.html)")
    rp.add_argument("--cdn", action="store_true", help="load plotly.js from a CDN (smaller file, needs internet)")
    rp.set_defaults(func=cmd_report)

    q = sub.add_parser("query", help="run an example query from sql/queries by number or path")
    q.add_argument("target", help="query number (1-7) or path to a .sql file")
    q.add_argument("--max-rows", type=int, default=60)
    q.set_defaults(func=cmd_query)

    s = sub.add_parser("sql", help="run SQL read-only; without a query, open an interactive shell")
    s.add_argument("query", nargs="?", help="SQL to run once")
    s.add_argument("--max-rows", type=int, default=60)
    s.set_defaults(func=cmd_sql)

    d = sub.add_parser("docs", help="regenerate docs/DATA_DICTIONARY.md from the schema comments")
    d.add_argument("--check", action="store_true", help="only verify the file is up to date")
    d.set_defaults(func=cmd_docs)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logs.setup(args.log_format, args.log_level)
    try:
        cfg = Config.load(args.config, db_path=args.db)
        code: int = args.func(cfg, args)
        return code
    except DataRejected as exc:
        log.error("%s", exc)
        return 2
    except FxpipeError as exc:
        log.error("%s", exc)
        return 1
    except KeyboardInterrupt:
        log.error("Interrupted")
        return 130
    except Exception:
        log.exception("Unexpected error")
        return 1


if __name__ == "__main__":
    sys.exit(main())
