"""Switch a set of Glue tables and restore their prior definitions on failure."""

import copy

from src.catalog.glue_catalog import DATABASE_NAME


def _existing_table(glue_client, table_name):
    try:
        return glue_client.get_table(DatabaseName=DATABASE_NAME, Name=table_name)["Table"]
    except glue_client.exceptions.EntityNotFoundException:
        return None


def _restore_table(glue_client, name, previous):
    if previous is None:
        if _existing_table(glue_client, name) is not None:
            glue_client.delete_table(DatabaseName=DATABASE_NAME, Name=name)
        return
    fields = {
        "Name", "Description", "Owner", "LastAccessTime", "LastAnalyzedTime",
        "Retention", "StorageDescriptor", "PartitionKeys", "ViewOriginalText",
        "ViewExpandedText", "TableType", "Parameters", "TargetTable", "ViewDefinition",
    }
    _write_table(glue_client, {key: copy.deepcopy(value) for key, value in previous.items() if key in fields},
                 exists=_existing_table(glue_client, name) is not None)


def _write_table(glue_client, definition, *, exists):
    write = glue_client.update_table if exists else glue_client.create_table
    write(DatabaseName=DATABASE_NAME, TableInput=definition)


def publish_glue_tables(glue_client, definitions, *, label, validate=None):
    """Apply definitions, including the validation callback in rollback scope."""
    previous = {item["Name"]: _existing_table(glue_client, item["Name"]) for item in definitions}
    touched = []
    try:
        for item in definitions:
            name = item["Name"]
            # A request can fail at the caller after Glue accepted the write.
            touched.append(name)
            _write_table(glue_client, item, exists=previous[name] is not None)
        if validate is not None:
            return validate()
    except Exception as exc:
        rollback_errors = []
        for name in reversed(touched):
            try:
                _restore_table(glue_client, name, previous[name])
            except Exception as rollback_exc:
                rollback_errors.append(f"{name}: {rollback_exc}")
        if rollback_errors:
            raise RuntimeError(
                f"{label} publication failed ({exc}); rollback incomplete: " + "; ".join(rollback_errors)
            ) from exc
        raise
