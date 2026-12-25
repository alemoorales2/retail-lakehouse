"""Command line: run the whole lakehouse, or one step of it as a Databricks task."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from . import bronze, gold, privacy, quality, report, session, silver
from .generate import generate

STEPS = ("generate", "bronze", "silver", "gate", "gold")


def arguments(argv=None):
    parser = argparse.ArgumentParser(prog="retail-lakehouse", description=__doc__)
    parser.add_argument("--step", choices=("all", *STEPS), default="all")
    parser.add_argument("--root", default="data", help="local folder for files and tables")
    parser.add_argument("--catalog", help="Unity Catalog catalog, only on Databricks")
    parser.add_argument("--secret-scope", help="Databricks secret scope that holds pii-key")
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).isoformat())
    parser.add_argument("--max-rejected", type=float, default=0.01, help="limit of the quality gate")
    return parser.parse_args(argv)


def main(argv=None):
    args = arguments(argv)
    spark = session.get_spark()
    if args.catalog:
        session.open_catalog(spark, args.catalog)
        files = f"/Volumes/{args.catalog}/bronze"
        landing, checkpoints = f"{files}/landing", f"{files}/checkpoints"
    else:
        root = Path(args.root).resolve()
        session.open_local(spark, root)
        landing, checkpoints = str(root / "landing"), str(root / "checkpoints")

    steps = STEPS if args.step == "all" else (args.step,)
    try:
        run(spark, landing, checkpoints, steps, args.run_id, args.max_rejected, args.secret_scope)
    except quality.QualityGateError as error:
        raise SystemExit(f"Quality gate: {error}")


def run(spark, landing, checkpoints, steps=STEPS, run_id="local", max_rejected=0.01, secret_scope=None):
    if "generate" in steps and not Path(landing, "tickets").exists():
        generate(landing)
        report.line("generate", "90 days of synthetic files with planted errors")
    if "bronze" in steps:
        added = bronze.ingest(spark, landing, checkpoints)
        report.line("bronze", ", ".join(f"{rows:,} {name}" for name, rows in added.items()) + " added")
    if "silver" in steps:
        silver.refresh(spark, checkpoints, run_id, privacy.load_key(secret_scope))
        report.silver(spark, planted_errors(landing))
    if "gate" in steps:
        share = quality.gate(spark, max_rejected)
        report.line("gate", f"{share:.2%} of the lines rejected, under the {max_rejected:.0%} limit")
    if "gold" in steps:
        gold.build(spark)
        report.gold(spark)


def planted_errors(landing):
    path = Path(landing, "planted_errors.json")
    return json.loads(path.read_text()) if path.exists() else {}


if __name__ == "__main__":
    main()
