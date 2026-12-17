"""PyIceberg-backed mutations for advanced Iceberg materialization modes."""

from __future__ import annotations

import os
import re
import math
from collections import Counter
from copy import copy
from dataclasses import dataclass
from typing import Any, Optional, Sequence

from seeknal.utils.duckdb_arrow import result_to_arrow_table
from seeknal.workflow.materialization.config import CatalogConfig


class IcebergMutationError(Exception):
    """Raised when an advanced Iceberg mutation cannot be completed safely."""

    failure_category = "preflight_failed"


class IcebergCommitError(IcebergMutationError):
    """Raised when publication fails and the remote commit status may be unknown."""

    def __init__(self, message: str, failure_category: str) -> None:
        super().__init__(message)
        self.failure_category = failure_category


@dataclass(frozen=True)
class IcebergMutationResult:
    """Internal result returned to the public materialization writer."""

    snapshot_id: Optional[str]
    row_count: int
    inserted_row_count: int
    updated_row_count: Optional[int]
    affected_partition_count: Optional[int]
    outcome: str
    snapshot_verified: bool
    input_row_count: Optional[int] = None
    skipped_by_condition: int = 0
    skipped_not_matched: int = 0


def _quoted_relation(name: str) -> str:
    parts = name.split(".")
    if not parts or any(not part for part in parts):
        raise IcebergMutationError(f"Invalid DuckDB source relation: {name!r}")
    return ".".join(f'"{part.replace(chr(34), chr(34) * 2)}"' for part in parts)


def _table_identifier(catalog_name: str, table_name: str) -> tuple[str, ...]:
    parts = tuple(table_name.split("."))
    if len(parts) == 3:
        return parts[1:]
    return parts


def _version_tuple(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in re.findall(r"\d+", version)[:3])


def _validate_pyiceberg_capabilities() -> None:
    try:
        import pyiceberg
        from pyiceberg.io.pyarrow import (
            _check_pyarrow_schema_compatible,
            _pyarrow_to_schema_without_ids,
        )
        from pyiceberg.schema import assign_fresh_schema_ids
        from pyiceberg.table import Table, Transaction
        from pyiceberg.table.update import AssertRefSnapshotId
    except ImportError as exc:
        raise IcebergMutationError(
            "Advanced Iceberg writes require PyIceberg 0.10.0 or newer with PyArrow write support"
        ) from exc

    if _version_tuple(pyiceberg.__version__) < (0, 10, 0):
        raise IcebergMutationError(
            f"Advanced Iceberg writes require PyIceberg 0.10.0 or newer; found {pyiceberg.__version__}"
        )

    required_callables = (
        _check_pyarrow_schema_compatible,
        _pyarrow_to_schema_without_ids,
        assign_fresh_schema_ids,
        AssertRefSnapshotId,
        getattr(Table, "upsert", None),
        getattr(Table, "dynamic_partition_overwrite", None),
        getattr(Transaction, "upsert", None),
        getattr(Transaction, "dynamic_partition_overwrite", None),
        getattr(Transaction, "_apply", None),
    )
    if not all(callable(candidate) for candidate in required_callables):
        raise IcebergMutationError(
            "Installed PyIceberg lacks APIs required for atomic upsert and insert_overwrite"
        )


def _load_catalog(catalog_name: str, config: CatalogConfig) -> Any:
    if not config.verify_tls:
        raise IcebergMutationError(
            "Advanced Iceberg writes do not support verify_tls=false; "
            "configure a trusted CA for the PyIceberg client"
        )

    from pyiceberg.catalog import load_catalog

    properties: dict[str, str] = {
        "type": getattr(config.type, "value", config.type),
        "uri": config.uri,
        "warehouse": config.warehouse,
    }
    if config.bearer_token:
        properties["token"] = config.bearer_token

    environment_properties = {
        "AWS_ENDPOINT_URL": "s3.endpoint",
        "AWS_REGION": "s3.region",
        "AWS_ACCESS_KEY_ID": "s3.access-key-id",
        "AWS_SECRET_ACCESS_KEY": "s3.secret-access-key",
        "AWS_SESSION_TOKEN": "s3.session-token",
    }
    for variable, property_name in environment_properties.items():
        if value := os.environ.get(variable):
            properties[property_name] = value

    try:
        return load_catalog(catalog_name, **properties)
    except Exception as exc:
        raise IcebergMutationError(
            f"Failed to connect to Iceberg catalog at {config.uri}: {exc}"
        ) from exc


def _freeze_arrow_batch(con: Any, view_name: str) -> Any:
    try:
        result = con.execute(f"SELECT * FROM {_quoted_relation(view_name)}")
        return result_to_arrow_table(result)
    except Exception as exc:
        raise IcebergMutationError(
            f"Failed to freeze source relation {view_name!r} as an Arrow batch: {exc}"
        ) from exc


def _validate_columns(batch: Any, columns: Sequence[str], label: str) -> None:
    missing = [column for column in columns if column not in batch.column_names]
    if missing:
        raise IcebergMutationError(
            f"{label} columns are missing from the source batch: {', '.join(missing)}"
        )


def _validate_unique_column_names(batch: Any) -> None:
    duplicates = [name for name, count in Counter(batch.column_names).items() if count > 1]
    if duplicates:
        raise IcebergMutationError(
            f"Source batch contains duplicate column names: {', '.join(sorted(duplicates))}"
        )


def _validate_non_null(batch: Any, columns: Sequence[str], label: str) -> None:
    null_columns = [column for column in columns if batch[column].null_count]
    if null_columns:
        raise IcebergMutationError(
            f"{label} columns must not contain null values: {', '.join(null_columns)}"
        )


def _validate_finite(batch: Any, columns: Sequence[str], label: str) -> None:
    for column in columns:
        if any(
            isinstance(value, float) and not math.isfinite(value)
            for value in batch[column].to_pylist()
        ):
            raise IcebergMutationError(
                f"{label} columns must contain only finite values: {column}"
            )


def _row_tuples(batch: Any, columns: Sequence[str]) -> list[tuple[Any, ...]]:
    values = [batch[column].to_pylist() for column in columns]
    return list(zip(*values))


def _key_scope(batch: Any, unique_keys: Sequence[str]) -> Any:
    """Return a filter that covers every key in the batch, and possibly more rows.

    One exact condition per key would nest as deep as the batch is long, which
    crashes PyArrow from about 1,000 rows. The callers compare the keys themselves.

    Floating-point keys are left out: PyArrow can skip a file that holds only 0.0
    when it reads, but not when it deletes, so rows would be lost.
    """
    from pyiceberg.expressions import AlwaysTrue, And, In

    scope: Any = AlwaysTrue()
    for key in unique_keys:
        if not _is_floating(batch, key):
            scope = And(scope, In(key, batch[key].unique().to_pylist()))
    return scope


def _is_floating(batch: Any, column: str) -> bool:
    import pyarrow as pa

    return pa.types.is_floating(batch.schema.field(column).type)


def _plain_zero(rows: Any, unique_keys: Sequence[str]) -> Any:
    """Turn -0.0 into 0.0 in the keys: they are equal, but an Arrow join tells them apart."""
    import pyarrow as pa
    import pyarrow.compute as pc

    for key in unique_keys:
        if _is_floating(rows, key):
            field = rows.schema.field(key)
            zero = pa.scalar(0.0, field.type)
            rows = rows.set_column(rows.schema.get_field_index(key), field, pc.add(rows[key], zero))
    return rows


def _matching_rows(rows: Any, keys: set[tuple[Any, ...]], unique_keys: Sequence[str]) -> Any:
    """Return an Arrow mask of the rows whose key is in *keys*."""
    import pyarrow as pa

    return pa.array([key in keys for key in _row_tuples(rows, unique_keys)], pa.bool_())


def _stage_scoped_upsert(
    transaction: Any, table: Any, batch: Any, unique_keys: Sequence[str]
) -> tuple[int, int]:
    """Stage an upsert on several or floating-point keys; return (inserted, updated).

    Replaces everything in the key scope at once: changed rows with their new
    values and all other rows as they were.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    from pyiceberg.table import DataScan, upsert_util

    batch = _plain_zero(batch, unique_keys)
    scope = _key_scope(batch, unique_keys)
    current = _plain_zero(table.scan(row_filter=scope).to_arrow(), unique_keys)
    matched = current.filter(
        _matching_rows(current, set(_row_tuples(batch, unique_keys)), unique_keys)
    )
    changed = upsert_util.get_rows_to_update(batch, matched, list(unique_keys))
    new = batch.filter(
        pc.invert(_matching_rows(batch, set(_row_tuples(matched, unique_keys)), unique_keys))
    )
    if changed.num_rows:
        kept = current.filter(
            pc.invert(_matching_rows(current, set(_row_tuples(changed, unique_keys)), unique_keys))
        )
        transaction.overwrite(
            pa.concat_tables([kept, changed.cast(kept.schema)]), overwrite_filter=scope
        )
    if new.num_rows:
        transaction.append(new)

    # Rows outside the batch must survive, so stop before the commit if any are gone
    expected = table.scan().count() + new.num_rows
    staged = DataScan(table_metadata=transaction.table_metadata, io=table.io).count()
    if staged != expected:
        raise IcebergMutationError(f"upsert would leave {staged} rows instead of {expected}")
    return new.num_rows, changed.num_rows


def _validate_source_keys(batch: Any, unique_keys: Sequence[str]) -> None:
    _validate_columns(batch, unique_keys, "unique_keys")
    _validate_non_null(batch, unique_keys, "unique_keys")
    _validate_finite(batch, unique_keys, "unique_keys")
    duplicates = [key for key, count in Counter(_row_tuples(batch, unique_keys)).items() if count > 1]
    if duplicates:
        raise IcebergMutationError(
            "Source batch contains duplicate rows for unique_keys; no upsert was executed"
        )


def _validate_schema(table: Any, batch: Any) -> Any:
    try:
        from pyiceberg.io.pyarrow import _check_pyarrow_schema_compatible
    except ImportError as exc:
        raise IcebergMutationError("PyArrow support is required for advanced Iceberg writes") from exc

    target_names = list(table.schema().column_names)
    source_names = list(batch.column_names)
    if set(target_names) != set(source_names):
        missing = sorted(set(target_names) - set(source_names))
        extra = sorted(set(source_names) - set(target_names))
        details = []
        if missing:
            details.append(f"missing columns: {', '.join(missing)}")
        if extra:
            details.append(f"extra columns: {', '.join(extra)}")
        raise IcebergMutationError("Source schema does not match target schema (" + "; ".join(details) + ")")

    reordered = batch.select(target_names)
    try:
        _check_pyarrow_schema_compatible(
            table.schema(),
            reordered.schema,
            format_version=table.metadata.format_version,
        )
    except (TypeError, ValueError) as exc:
        raise IcebergMutationError(f"Source schema is incompatible with target schema: {exc}") from exc
    return reordered


def _identity_partition_columns(table: Any, mode: str) -> list[str]:
    try:
        from pyiceberg.transforms import IdentityTransform
    except ImportError as exc:
        raise IcebergMutationError("PyIceberg partition support is unavailable") from exc

    specs = table.metadata.specs()
    if len(specs) != 1:
        raise IcebergMutationError(f"Partition spec evolution is not supported for {mode}")
    spec = table.spec()
    columns: list[str] = []
    for field in spec.fields:
        if not isinstance(field.transform, IdentityTransform):
            raise IcebergMutationError(f"{mode} supports identity partition transforms only")
        columns.append(table.schema().find_column_name(field.source_id))
    return columns


def _validate_partition_spec(
    table: Any,
    partition_by: Sequence[str],
    mode: str,
    *,
    require_partitioned: bool,
) -> None:
    actual = _identity_partition_columns(table, mode)
    if not actual:
        if require_partitioned:
            raise IcebergMutationError(f"{mode} requires a partitioned Iceberg table")
        if partition_by:
            raise IcebergMutationError(
                f"partition_by does not match the unpartitioned target for {mode}"
            )
        return
    if list(partition_by) != actual:
        raise IcebergMutationError(
            f"partition_by does not match the target identity partition spec: expected {actual}, got {list(partition_by)}"
        )


def _validate_target_key_uniqueness(
    table: Any,
    batch: Any,
    unique_keys: Sequence[str],
    compare_columns: Sequence[str] = (),
) -> Any:
    selected_fields = tuple(dict.fromkeys((*unique_keys, *compare_columns)))
    if batch.num_rows == 0:
        return batch.select(selected_fields).slice(0, 0)
    try:
        target_keys = table.scan(
            row_filter=_key_scope(batch, unique_keys),
            selected_fields=selected_fields,
        ).to_arrow().select(selected_fields)
        target_keys = target_keys.filter(
            _matching_rows(target_keys, set(_row_tuples(batch, unique_keys)), unique_keys)
        )
    except Exception as exc:
        raise IcebergMutationError(f"Failed to validate target unique keys: {exc}") from exc
    counts = Counter(_row_tuples(target_keys, unique_keys))
    if any(count > 1 for count in counts.values()):
        raise IcebergMutationError(
            "Target table contains duplicate rows matching source unique_keys; upsert is ambiguous"
        )
    return target_keys


def _validate_upsert_condition(batch: Any, target: Any, condition: str) -> None:
    """Bind against public schemas only, including when the input has no rows."""
    import duckdb

    try:
        with duckdb.connect() as con:
            con.register("source", batch.slice(0, 0))
            con.register("target", target.slice(0, 0))
            con.execute(f"SELECT 1 FROM source CROSS JOIN target WHERE ({condition}) LIMIT 0")
    except Exception as exc:
        raise IcebergMutationError(f"Invalid when_matched_update_if condition: {exc}") from exc


def _filter_matched_rows(
    batch: Any,
    current: Any,
    keys: Sequence[str],
    condition: Optional[str],
    when_not_matched: str,
) -> tuple[Any, int, int]:
    """Evaluate one decision per input row, preserving source order and schema."""
    import duckdb
    import pyarrow as pa
    import pyarrow.compute as pc

    names = {name.lower() for name in (*batch.column_names, *current.column_names)}

    def helper_name(stem: str) -> str:
        name = stem
        while name.lower() in names:
            name += "_"
        names.add(name.lower())
        return name

    index = helper_name("__seeknal_row_index")

    def quoted(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    join = " AND ".join(
        f"source.{quoted(key)} = target.{quoted(key)}"
        for key in keys
    )
    source_projection = ", ".join(
        f"numbered.{quoted(column)} AS {quoted(column)}" for column in batch.column_names
    )
    # Equality with a validated non-null source key makes this a reliable match
    # marker. Keep all helper fields outside source/target so whole-row SQL
    # expressions observe exactly the same records as during schema binding.
    matched = f"target.{quoted(keys[0])} IS NOT NULL"
    try:
        with duckdb.connect() as con:
            con.register("source", batch)
            con.register(
                "indexed_source",
                batch.append_column(index, pa.array(range(batch.num_rows), pa.int64())),
            )
            con.register("target", current)
            decisions = result_to_arrow_table(
                con.execute(
                    f'SELECT numbered.{quoted(index)}, {matched} AS matched, '
                    f'CASE WHEN {matched} THEN (({condition or "TRUE"}) IS TRUE) ELSE FALSE END AS allowed '
                    f'FROM indexed_source AS numbered '
                    f'CROSS JOIN LATERAL (SELECT {source_projection}) AS source '
                    f'LEFT JOIN target ON {join} ORDER BY numbered.{quoted(index)}'
                )
            )
        is_matched = decisions.column(1)
        allowed = pc.fill_null(decisions.column(2), False)
        skipped_by_condition = pc.sum(pc.and_(is_matched, pc.invert(allowed))).as_py() or 0
        new_keys = pc.invert(is_matched)
        skipped_not_matched = (pc.sum(new_keys).as_py() or 0) if when_not_matched == "skip" else 0
        keep = pc.and_(is_matched, allowed)
        if when_not_matched == "insert":
            keep = pc.or_(keep, new_keys)
        return batch.take(pc.filter(decisions.column(0), keep)), skipped_by_condition, skipped_not_matched
    except Exception as exc:
        raise IcebergMutationError(f"Failed to evaluate when_matched_update_if condition: {exc}") from exc


def _current_snapshot_id(table: Any) -> Optional[int]:
    return table.metadata.current_snapshot_id


def _readback_snapshot(
    catalog: Any,
    identifier: tuple[str, ...],
    committed_snapshot_id: Optional[int],
) -> tuple[Optional[str], bool]:
    try:
        table = catalog.load_table(identifier)
    except Exception:
        return None, False
    if committed_snapshot_id is None:
        return None, True
    if any(snapshot.snapshot_id == committed_snapshot_id for snapshot in table.metadata.snapshots):
        return str(committed_snapshot_id), True
    return None, False


def _partition_spec_for_create(batch: Any, partition_by: Sequence[str]) -> tuple[Any, Any]:
    from pyiceberg.io.pyarrow import _pyarrow_to_schema_without_ids
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import assign_fresh_schema_ids
    from pyiceberg.transforms import IdentityTransform

    schema = assign_fresh_schema_ids(_pyarrow_to_schema_without_ids(batch.schema))
    fields = []
    for index, column in enumerate(partition_by):
        source_field = schema.find_field(column)
        fields.append(PartitionField(source_field.field_id, 1000 + index, IdentityTransform(), column))
    return schema, PartitionSpec(*fields)


def _stage_create_with_data(
    catalog: Any,
    identifier: tuple[str, ...],
    batch: Any,
    schema: Any,
    partition_spec: Any,
) -> Any:
    from pyiceberg.exceptions import NamespaceAlreadyExistsError

    namespace = identifier[:-1]
    if namespace:
        try:
            catalog.create_namespace(namespace)
        except NamespaceAlreadyExistsError:
            pass
    transaction = catalog.create_table_transaction(
        identifier,
        schema=schema,
        partition_spec=partition_spec,
        properties={"format-version": "2"},
    )
    transaction.append(batch)
    return transaction


def write_advanced_iceberg_mutation(
    con: Any,
    catalog_name: str,
    table_name: str,
    view_name: str,
    mode: str,
    *,
    unique_keys: Optional[Sequence[str]],
    partition_by: Optional[Sequence[str]],
    create_table: bool,
    max_batch_bytes: int,
    catalog_config: CatalogConfig,
    when_matched_update_if: Optional[str] = None,
    compare_columns: Optional[Sequence[str]] = None,
    when_not_matched: str = "insert",
) -> IcebergMutationResult:
    """Validate and atomically publish one advanced Iceberg mutation."""
    _validate_pyiceberg_capabilities()
    if mode not in {"upsert", "insert_overwrite"}:
        raise IcebergMutationError(f"Unsupported advanced Iceberg write mode: {mode}")

    batch = _freeze_arrow_batch(con, view_name)
    input_row_count = batch.num_rows
    skipped_by_condition = 0
    skipped_not_matched = 0
    _validate_unique_column_names(batch)
    if batch.nbytes > max_batch_bytes:
        raise IcebergMutationError(
            f"Arrow batch size {batch.nbytes} bytes exceeds max_batch_bytes={max_batch_bytes}"
        )

    keys = list(unique_keys or [])
    partitions = list(partition_by or [])
    comparisons = list(compare_columns or [])
    if mode == "upsert":
        _validate_source_keys(batch, keys)
        _validate_columns(batch, comparisons, "compare_columns")
        if partitions:
            _validate_columns(batch, partitions, "partition_by")
            _validate_non_null(batch, partitions, "partition_by")
            _validate_finite(batch, partitions, "partition_by")
    else:
        _validate_columns(batch, partitions, "partition_by")
        _validate_non_null(batch, partitions, "partition_by")
        _validate_finite(batch, partitions, "partition_by")

    catalog = _load_catalog(catalog_name, catalog_config)
    identifier = _table_identifier(catalog_name, table_name)
    from pyiceberg.exceptions import NoSuchTableError

    try:
        table = catalog.load_table(identifier)
    except NoSuchTableError:
        table = None
    except Exception as exc:
        raise IcebergMutationError(
            f"Failed to load Iceberg table {'.'.join(identifier)}: {exc}"
        ) from exc

    if table is None:
        if not create_table:
            raise IcebergMutationError(f"Iceberg table {'.'.join(identifier)} does not exist and create_table=false")
        if when_matched_update_if is not None:
            _validate_upsert_condition(
                batch, batch.select(list(dict.fromkeys((*keys, *comparisons)))), when_matched_update_if
            )
        if batch.num_rows == 0 or (mode == "upsert" and when_not_matched == "skip"):
            return IcebergMutationResult(
                None, 0, 0, 0, 0, "noop", False,
                input_row_count=input_row_count,
                skipped_not_matched=input_row_count if when_not_matched == "skip" else 0,
            )
        try:
            schema, partition_spec = _partition_spec_for_create(batch, partitions)
        except Exception as exc:
            raise IcebergMutationError(f"Source schema cannot create an Iceberg table: {exc}") from exc
        transaction = _stage_create_with_data(
            catalog,
            identifier,
            batch,
            schema,
            partition_spec,
        )
        table = _commit_transaction(
            transaction,
            f"new Iceberg table {'.'.join(identifier)}",
        )
        committed_snapshot_id = _current_snapshot_id(table)
        snapshot_id, verified = _readback_snapshot(catalog, identifier, committed_snapshot_id)
        return IcebergMutationResult(
            snapshot_id=snapshot_id,
            row_count=batch.num_rows,
            inserted_row_count=batch.num_rows,
            updated_row_count=0 if mode == "upsert" else None,
            affected_partition_count=(len(set(_row_tuples(batch, partitions))) if mode == "insert_overwrite" else None),
            outcome="committed",
            snapshot_verified=verified,
            input_row_count=input_row_count,
        )

    batch = _validate_schema(table, batch)
    if mode == "upsert":
        _validate_columns(batch, keys, "unique_keys")
        if when_matched_update_if is not None:
            import pyarrow as pa

            target_schema = table.schema().as_arrow()
            target_empty = pa.Table.from_batches([], schema=target_schema).select(
                list(dict.fromkeys((*keys, *comparisons)))
            )
            _validate_upsert_condition(batch, target_empty, when_matched_update_if)
        current = _validate_target_key_uniqueness(table, batch, keys, comparisons)
        if partitions:
            _validate_partition_spec(
                table,
                partitions,
                mode,
                require_partitioned=False,
            )
        if batch.num_rows and (when_matched_update_if is not None or when_not_matched == "skip"):
            batch, skipped_by_condition, skipped_not_matched = _filter_matched_rows(
                batch, current, keys, when_matched_update_if, when_not_matched
            )
    else:
        _validate_partition_spec(
            table,
            partitions,
            mode,
            require_partitioned=True,
        )

    if batch.num_rows == 0:
        snapshot_id = _current_snapshot_id(table)
        return IcebergMutationResult(
            str(snapshot_id) if snapshot_id is not None else None,
            0,
            0,
            0,
            0,
            "noop",
            True,
            input_row_count=input_row_count,
            skipped_by_condition=skipped_by_condition,
            skipped_not_matched=skipped_not_matched,
        )

    from pyiceberg.table.update import AssertRefSnapshotId

    before_snapshot = _current_snapshot_id(table)
    transaction = table.transaction()
    transaction._apply(  # PyIceberg 0.10 has no public requirement-only method.
        (),
        (AssertRefSnapshotId(ref="main", snapshot_id=before_snapshot),),
    )
    try:
        if mode == "upsert" and (len(keys) > 1 or _is_floating(batch, keys[0])):
            inserted, updated = _stage_scoped_upsert(transaction, table, batch, keys)
            affected_partitions = None
        elif mode == "upsert":
            upsert_result = transaction.upsert(batch, join_cols=keys)
            inserted = upsert_result.rows_inserted
            updated = upsert_result.rows_updated
            affected_partitions = None
        else:
            transaction.dynamic_partition_overwrite(batch)
            inserted = batch.num_rows
            updated = None
            affected_partitions = len(set(_row_tuples(batch, partitions)))
    except Exception as exc:
        raise IcebergMutationError(f"Failed to stage Iceberg {mode}: {exc}") from exc

    committed_table = _commit_transaction(transaction, f"Iceberg {mode}")
    committed_snapshot_id = _current_snapshot_id(committed_table)
    snapshot_id, verified = _readback_snapshot(catalog, identifier, committed_snapshot_id)
    outcome = "noop" if mode == "upsert" and inserted == 0 and updated == 0 else "committed"
    return IcebergMutationResult(
        snapshot_id=snapshot_id,
        row_count=batch.num_rows,
        inserted_row_count=inserted,
        updated_row_count=updated,
        affected_partition_count=affected_partitions,
        outcome=outcome,
        snapshot_verified=verified,
        input_row_count=input_row_count,
        skipped_by_condition=skipped_by_condition,
        skipped_not_matched=skipped_not_matched,
    )


def _commit_transaction(transaction: Any, operation: str) -> Any:
    from pyiceberg.exceptions import CommitFailedException

    try:
        # PyIceberg 0.12 retries snapshot producers internally and drops the
        # original AssertRefSnapshotId when rebasing them. Our preflight reads
        # must stay tied to that snapshot. Override the client's retry policy
        # on a private table copy; do not persist a table property or change the
        # catalog's cached table object. A conflict requires a fresh invocation.
        transaction._table = copy(transaction._table)
        transaction._table.metadata = transaction._table.metadata.model_copy(
            update={"properties": {**transaction._table.metadata.properties, "commit.retry.num-retries": "0"}}
        )
        return transaction.commit_transaction()
    except CommitFailedException as exc:
        raise IcebergCommitError(
            f"Failed to commit {operation}: {exc}",
            failure_category="conflict",
        ) from exc
    except Exception as exc:
        raise IcebergCommitError(
            f"Failed to commit {operation}; commit status may be unknown: {exc}",
            failure_category="commit_unknown",
        ) from exc
