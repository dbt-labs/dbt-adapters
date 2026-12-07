import re
from dataclasses import dataclass
from typing import Any, List, Optional

from dbt_common.dataclass_schema import ValidationError, dbtClassMixin
from dbt_common.exceptions import CompilationError

# BigQuery: up to 256 characters, letters, numbers and underscores, starting with a letter.
_POLICY_NAME_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,255}$")


def _quote_string(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


@dataclass
class RowAccessPolicyConfig(dbtClassMixin):
    """One entry of the `row_access_policies` model config.

    name: policy name, unique per table
    filter_using: SQL predicate for the FILTER USING clause
    grantees: principals for the GRANT TO clause, e.g. "group:analysts@example.com"
    """

    name: str
    filter_using: str
    grantees: List[str]

    @classmethod
    def parse_list(cls, raw_policies: Any) -> Optional[List["RowAccessPolicyConfig"]]:
        """Validate the raw `row_access_policies` config.

        Returns None when the config is not set, which tells the caller to leave the
        table's existing policies alone. An empty list is returned as-is and means
        "the table should have no row access policies".
        """
        if raw_policies is None:
            return None
        if not isinstance(raw_policies, list):
            raise CompilationError(
                "Invalid row_access_policies config: expected a list of policies "
                f"with name, filter_using and grantees keys. Got: {raw_policies!r}"
            )

        policies = [cls._parse_one(raw) for raw in raw_policies]

        seen = set()
        for policy in policies:
            key = policy.name.lower()
            if key in seen:
                raise CompilationError(
                    f"Invalid row_access_policies config: duplicate policy name {policy.name!r}"
                )
            seen.add(key)
        return policies

    @classmethod
    def _parse_one(cls, raw: Any) -> "RowAccessPolicyConfig":
        if isinstance(raw, dict) and isinstance(raw.get("grantees"), str):
            raw = {**raw, "grantees": [raw["grantees"]]}
        try:
            cls.validate(raw)
            policy = cls.from_dict(raw)
        except (ValidationError, TypeError) as exc:
            raise CompilationError(
                "Invalid row_access_policies entry: expected a dictionary with "
                f"name, filter_using and grantees keys. Got: {raw!r}"
            ) from exc

        if not _POLICY_NAME_PATTERN.match(policy.name):
            raise CompilationError(
                f"Invalid row access policy name {policy.name!r}: names must start with a "
                "letter, contain only letters, numbers and underscores, and be at most "
                "256 characters"
            )
        if not policy.filter_using.strip():
            raise CompilationError(
                f"Row access policy {policy.name!r} requires a non-empty filter_using"
            )
        if not policy.grantees or not all(g and g.strip() for g in policy.grantees):
            raise CompilationError(
                f"Row access policy {policy.name!r} requires at least one non-empty grantee"
            )
        return policy

    def create_or_replace_sql(self, relation: Any) -> str:
        grantees = ", ".join(_quote_string(g.strip()) for g in self.grantees)
        return (
            f"CREATE OR REPLACE ROW ACCESS POLICY `{self.name}` ON {relation} "
            f"GRANT TO ({grantees}) "
            f"FILTER USING ({self.filter_using})"
        )
