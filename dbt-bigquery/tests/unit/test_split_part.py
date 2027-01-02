import re

from jinja2 import Environment, FileSystemLoader


def _split_part(part_number):
    env = Environment(loader=FileSystemLoader("src/dbt/include/bigquery/macros/utils"))
    module = env.get_template("split_part.sql").module
    return re.sub(r"\s+", "", module.bigquery__split_part("parts", "'||'", part_number))


def test_positive_part_number_is_zero_based():
    assert _split_part(2) == "split(parts,'||')[safe_offset(1)]"


def test_negative_part_number_counts_parts_not_characters():
    assert _split_part(-1) == (
        "split(parts,'||')[safe_offset(array_length(split(parts,'||'))+-1)]"
    )
