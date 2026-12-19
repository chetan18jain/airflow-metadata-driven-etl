"""Validation for config/tables.json — the framework's metadata contract.

Files 1-3 of this project consume tables.json with an implicit contract:
some missing fields crash (cfg["..."]), others silently default (.get),
and the loader treats any load_type other than exactly "full" as
incremental — so a typo like "incremental " or "delta" silently picks
the wrong load strategy, and a broken entry still generates a full DAG
task chain that only fails at run time.

validate_tables() makes the contract explicit and enforced in ONE place.
It is called:
  - by the DAG at parse time (a bad entry fails the parse loudly instead
    of generating a misleading task chain), and
  - by the loader's load_config() (standalone runs are protected too).

Pure standard library — safe to import at DAG parse time.
"""
import re

NAME_PATTERN = re.compile(r"^[A-Za-z0-9_]+$")
LOAD_TYPES = ("incremental", "full")
REQUIRED_FIELDS = ("name", "source_path", "target_path", "load_type",
                   "primary_keys")
# Every field any consumer reads. Anything else is rejected: a typo'd
# optional field ("min_row", "watermark_colum", "not_null_column")
# would otherwise be silently ignored and the gate/loader would fall
# back to its default while the config LOOKS like it set the value.
KNOWN_FIELDS = frozenset(REQUIRED_FIELDS) | {
    "source_format", "watermark_column", "min_rows",
    "not_null_columns"}


class ConfigError(ValueError):
    """Raised when a tables.json entry breaks the metadata contract."""


def _normalise_path(path: str) -> str:
    """Path identity for comparisons: surrounding whitespace and
    trailing slashes do not make two spellings different locations
    (``data/target/orders/`` is ``data/target/orders``)."""
    return path.strip().rstrip("/") or "/"


def validate_tables(tables) -> list:
    """Validate the parsed 'tables' list; return it unchanged if valid.

    Raises ConfigError with a message naming the table and the problem.
    """
    if not isinstance(tables, list) or not tables:
        raise ConfigError("config must contain a non-empty 'tables' list")

    seen_names = set()
    seen_targets = {}   # normalised target_path -> owning table name
    for entry in tables:
        if not isinstance(entry, dict):
            raise ConfigError(f"table entry must be an object, got {entry!r}")
        name = entry.get("name", "<unnamed>")

        for field in REQUIRED_FIELDS:
            if field not in entry:
                raise ConfigError(f"{name}: missing required field '{field}'")

        unknown = sorted(set(entry) - KNOWN_FIELDS)
        if unknown:
            raise ConfigError(
                f"{name}: unknown field(s) {unknown} (known fields: "
                f"{sorted(KNOWN_FIELDS)}; a typo'd optional field "
                "would otherwise be silently ignored)")

        for field in ("source_path", "target_path"):
            if not isinstance(entry[field], str) or not entry[field].strip():
                raise ConfigError(
                    f"{name}: {field} must be a non-empty string, "
                    f"got {entry[field]!r}")
        # A full load overwrites target_path; pointing it at the
        # source would destroy the extract it just read, and an
        # incremental MERGE into its own source corrupts the input
        # for every later run. Trailing slashes do not make them
        # different locations.
        if (_normalise_path(entry["source_path"])
                == _normalise_path(entry["target_path"])):
            raise ConfigError(
                f"{name}: source_path and target_path are the same "
                f"location ({entry['source_path']!r})")
        # Two tables writing ONE target is the cross-table version of
        # the same bug, and nothing caught it: duplicate NAMES were
        # rejected, duplicate targets were not. The chains are
        # independent and run in parallel, so a full load would
        # overwrite the other table's rows, two incremental loads
        # would MERGE into one Delta table (each reading the other's
        # max watermark, so rows get skipped), and both post-load
        # gates would pass on whichever table wrote last. A copy-
        # pasted config entry that kept the old target_path is the
        # usual cause — reject it at parse time, naming both tables.
        target = _normalise_path(entry["target_path"])
        if target in seen_targets:
            raise ConfigError(
                f"{name}: target_path {entry['target_path']!r} is "
                f"already the target of table "
                f"{seen_targets[target]!r} — two chains writing one "
                "Delta table overwrite / merge into each other")
        seen_targets[target] = name
        source_format = entry.get("source_format", "csv")
        if not isinstance(source_format, str) or not source_format.strip():
            raise ConfigError(
                f"{name}: source_format must be a non-empty string, "
                f"got {source_format!r}")

        if not isinstance(name, str) or not NAME_PATTERN.match(name):
            raise ConfigError(
                f"{name!r}: name must be letters/digits/underscore only "
                "(it becomes Airflow task ids and a shell argument)")
        if name in seen_names:
            raise ConfigError(f"{name}: duplicate table name")
        seen_names.add(name)

        load_type = entry["load_type"]
        if load_type not in LOAD_TYPES:
            raise ConfigError(
                f"{name}: load_type must be one of {LOAD_TYPES}, "
                f"got {load_type!r} (exact match — a typo must not "
                "silently select a load strategy)")

        if load_type == "incremental" and not entry.get("watermark_column"):
            raise ConfigError(
                f"{name}: incremental load requires a watermark_column")

        # Column-name lists: every entry must be a non-empty string
        # with no duplicates. A duplicate primary key makes the MERGE
        # condition repeat a term; an empty/non-string entry only
        # fails deep inside Spark with an unresolved-column error
        # that never mentions the config.
        for field in ("primary_keys", "not_null_columns"):
            cols = entry.get(field, [] if field == "not_null_columns" else None)
            if not isinstance(cols, list) or (field == "primary_keys" and not cols):
                raise ConfigError(
                    f"{name}: {field} must be a "
                    f"{'non-empty ' if field == 'primary_keys' else ''}list")
            if any(not isinstance(c, str) or not c.strip() for c in cols):
                raise ConfigError(
                    f"{name}: {field} entries must be non-empty "
                    f"strings, got {cols!r}")
            if len(set(cols)) != len(cols):
                raise ConfigError(
                    f"{name}: {field} has duplicate entries: {cols!r}")

        watermark = entry.get("watermark_column")
        if watermark is not None and (
                not isinstance(watermark, str) or not watermark.strip()):
            raise ConfigError(
                f"{name}: watermark_column must be a non-empty string "
                f"or null, got {watermark!r}")

        min_rows = entry.get("min_rows", 1)
        # bool is a subclass of int: min_rows: true would pass a plain
        # isinstance check and silently mean min_rows=1.
        if isinstance(min_rows, bool) or not isinstance(min_rows, int) or min_rows < 0:
            raise ConfigError(
                f"{name}: min_rows must be a non-negative integer, "
                f"got {min_rows!r}")

    return tables


def select_tables(tables, name=None) -> list:
    """Return all tables, or just the one named ``name``.

    An unknown name raises ConfigError listing the configured tables.
    Both entry points used to filter with ``if args.table and
    cfg["name"] != args.table: continue``, so a typo'd ``--table``
    (or a table renamed in tables.json but not in the caller) matched
    nothing, ran nothing, and still exited 0 — Airflow marked the
    load task successful while no data moved, and the post-load gate
    then happily re-checked yesterday's target. Selecting must fail
    loudly instead of silently succeeding as a no-op.
    """
    if name is None:
        return list(tables)
    selected = [cfg for cfg in tables if cfg["name"] == name]
    if not selected:
        known = ", ".join(sorted(cfg["name"] for cfg in tables))
        raise ConfigError(
            f"unknown table {name!r} (configured tables: {known})")
    return selected
