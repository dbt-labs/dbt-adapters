import json
import re
from enum import Enum
from typing import Any, Generator, Iterable, List, Optional, TypeVar

from mypy_boto3_athena.type_defs import DataCatalogTypeDef

from dbt.adapters.athena.constants import LOGGER


def is_duckdb_engine_version(engine_version: Optional[str]) -> bool:
    """
    Whether an Athena engine version, as reported in the EffectiveEngineVersion
    field of a work group or query execution, is the DuckDB engine.
    """
    return engine_version == "DuckDB"


def to_duckdb_data_type(data_type: str) -> str:
    """
    Converts a Hive or Trino data type, as stored in the Glue catalog, such as
    "array<string>", "list<string>", "map(varchar, int)" or "struct<a:int>", to DuckDB syntax,
    such as "VARCHAR[]", "MAP(VARCHAR, int)" or "STRUCT("a" int)".
    """
    data_type = data_type.strip()
    nested = re.fullmatch(r"(array|list|map|struct|row)\s*[<(](.*)[>)]", data_type, re.IGNORECASE | re.DOTALL)
    if nested is None:
        return "VARCHAR" if data_type.lower() == "string" else data_type
    kind = nested.group(1).lower()
    parts = _split_top_level(nested.group(2))
    if kind in ("array", "list"):
        return f"{to_duckdb_data_type(parts[0])}[]"
    if kind == "map":
        return f"MAP({to_duckdb_data_type(parts[0])}, {to_duckdb_data_type(parts[1])})"
    fields = []
    for part in parts:
        if kind == "struct":
            name, field_type = part.split(":", 1)
        else:
            name, field_type = part.strip().split(None, 1)
        name = name.strip().strip('`"').replace('"', '""')
        fields.append(f'"{name}" {to_duckdb_data_type(field_type)}')
    return f"STRUCT({', '.join(fields)})"


def _split_top_level(value: str) -> List[str]:
    parts = []
    depth = 0
    start = 0
    for index, character in enumerate(value):
        if character in "<(":
            depth += 1
        elif character in ">)":
            depth -= 1
        elif character == "," and depth == 0:
            parts.append(value[start:index])
            start = index + 1
    parts.append(value[start:])
    return [part.strip() for part in parts]


def clean_sql_comment(comment: str) -> str:
    split_and_strip = [line.strip() for line in comment.split("\n")]
    return " ".join(line for line in split_and_strip if line)


def stringify_table_parameter_value(value: Any) -> Optional[str]:
    """Convert any variable to string for Glue Table property."""
    try:
        if isinstance(value, (dict, list)):
            value_str: str = json.dumps(value)
        else:
            value_str = str(value)
        return value_str[:512000]
    except (TypeError, ValueError) as e:
        # Handle non-stringifiable objects and non-serializable objects
        LOGGER.warning(f"Non-stringifiable object. Error: {str(e)}")
        return None


def is_valid_table_parameter_key(key: str) -> bool:
    """Check if key is valid for Glue Table property according to official documentation."""
    # Simplified version of key pattern which works with re
    # Original pattern can be found here https://docs.aws.amazon.com/glue/latest/webapi/API_Table.html
    key_pattern: str = r"^[\u0020-\uD7FF\uE000-\uFFFD\t]*$"
    return len(key) <= 255 and bool(re.match(key_pattern, key))


def get_catalog_id(catalog: Optional[DataCatalogTypeDef]) -> Optional[str]:
    return (
        catalog["Parameters"]["catalog-id"]
        if catalog and catalog["Type"] == AthenaCatalogType.GLUE.value
        else None
    )


class AthenaCatalogType(Enum):
    GLUE = "GLUE"
    LAMBDA = "LAMBDA"
    HIVE = "HIVE"


def get_catalog_type(catalog: Optional[DataCatalogTypeDef]) -> Optional[AthenaCatalogType]:
    return AthenaCatalogType(catalog["Type"]) if catalog else None


T = TypeVar("T")


def get_chunks(lst: List[T], n: int) -> Generator[List[T], None, None]:
    """Yield successive n-sized chunks from lst."""
    for i in range(0, len(lst), n):
        yield lst[i : i + n]


def chunk_iterable(iterable: Iterable[T], n: int) -> Generator[List[T], None, None]:
    """Yield successive n-sized chunks from any iterable, including generators."""
    chunk = []
    for item in iterable:
        chunk.append(item)
        if len(chunk) >= n:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


def ellipsis_comment(s: str, max_len: int = 255) -> str:
    """Ellipsis string if it exceeds max length"""
    return f"{s[:(max_len - 3)]}..." if len(s) > max_len else s
