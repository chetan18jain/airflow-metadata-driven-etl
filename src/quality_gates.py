"""Pre/post load quality gates, driven by the same table config.

Pre-load gates check the source extract exists and is non-empty;
Post-load gates check the Delta target with a SINGLE aggregation
(row count + one null count per key column, one Spark action) plus
a duplicate-primary-key check, and report every failure together,
instead of one filter/count per column that stopped at the first
failure.

Runnable standalone:
  python src/quality_gates.py --config config/tables.json --phase post
"""
import argparse, os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from config_validation import select_tables
from incremental_load import get_spark, load_config, read_source
from pyspark.sql import functions as F

class QualityGateError(Exception):
    pass

def duplicate_key_failure(duplicate_keys, worst_count, primary_keys):
    """Failure message for duplicated primary keys, or None — pure.

    ``duplicate_keys`` is how many distinct key values appear more
    than once in the target and ``worst_count`` the largest repeat
    count (None when there are no duplicates, as max() over an
    empty set is NULL).
    """
    if not duplicate_keys:
        return None
    return (f"{duplicate_keys} duplicated primary key(s) "
            f"{primary_keys} (worst key appears {worst_count} times)")

def pre_load_check(spark, cfg: dict) -> None:
    if not os.path.exists(cfg["source_path"]):
        raise QualityGateError(f"{cfg['name']}: source missing: {cfg['source_path']}")
    rows = read_source(spark, cfg).count()
    if rows < cfg.get("min_rows", 1):
        raise QualityGateError(f"{cfg['name']}: source rows {rows} < min {cfg.get('min_rows', 1)}")
    print(f"[gate:pre] {cfg['name']} OK ({rows} source rows)")

def post_load_check(spark, cfg: dict) -> None:
    target = spark.read.format("delta").load(cfg["target_path"])
    cols = cfg.get("not_null_columns", [])
    # ONE aggregation, ONE action: row count + a null count per key
    # column. The old code ran target.count() plus one
    # filter(col.isNull()).count() per column — N+1 full scans — and
    # raised on the FIRST failing column, hiding the rest. Now every
    # failing column is reported together in a single error.
    agg_exprs = [F.count("*").alias("__rows")]
    agg_exprs += [F.sum(F.col(c).isNull().cast("int")).alias(c)
                  for c in cols]
    result = target.agg(*agg_exprs).first()
    rows = result["__rows"]
    failures = []
    if rows < cfg.get("min_rows", 1):
        failures.append(f"target rows {rows} < min {cfg.get('min_rows', 1)}")
    for col in cols:
        nulls = result[col]
        if nulls:
            failures.append(f"{nulls} nulls in {col}")
    # Duplicate primary keys passed this gate silently: row count
    # and null checks cannot see them. A full load overwrites the
    # target with whatever the extract held (no dedupe on that
    # path), and an incremental target can inherit duplicates from
    # before the batch dedupe existed — either way every later
    # MERGE then matches multiple target rows per source key and
    # fails, and downstream counts double-count the key until it
    # does. groupBy puts NULL keys in one group, so repeated NULL
    # keys are caught here too, even when not_null_columns omits
    # the key. One extra aggregation, still reported together
    # with the failures above.
    keys = cfg["primary_keys"]
    dup = (target.groupBy(*keys)
           .agg(F.count("*").alias("__n"))
           .filter(F.col("__n") > 1)
           .agg(F.count("*").alias("__dup_keys"),
                F.max("__n").alias("__worst"))
           .first())
    failure = duplicate_key_failure(dup["__dup_keys"], dup["__worst"], keys)
    if failure:
        failures.append(failure)
    if failures:
        raise QualityGateError(f"{cfg['name']}: " + "; ".join(failures))
    print(f"[gate:post] {cfg['name']} OK ({rows} target rows)")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/tables.json")
    parser.add_argument("--phase", choices=["pre", "post"], default="post")
    parser.add_argument("--table", default=None)
    args = parser.parse_args()
    # Same loud failure as the loader: an unknown --table must not
    # exit 0 having checked nothing (see select_tables).
    tables = select_tables(load_config(args.config), args.table)
    spark = get_spark("metadata-quality-gates")
    try:
        check = pre_load_check if args.phase == "pre" else post_load_check
        for cfg in tables:
            check(spark, cfg)
    finally:
        # A failed gate used to leave the session running (spark.stop()
        # sat after the loop); the finally guarantees it stops even
        # when a gate raises QualityGateError.
        spark.stop()

if __name__ == "__main__":
    main()
