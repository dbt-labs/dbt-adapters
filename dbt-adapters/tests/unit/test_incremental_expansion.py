from pathlib import Path
from unittest.mock import Mock

import pytest
from dbt_common.clients.jinja import get_environment

from dbt.include.global_project import PACKAGE_PATH


@pytest.mark.parametrize("contract", [None, {"enforced": False}, {"enforced": True}])
def test_incremental_column_expansion(contract):
    path = Path(PACKAGE_PATH) / "macros/materializations/models/incremental/incremental.sql"
    adapter = Mock(expand_target_column_types=Mock(spec=[]))
    config = {"contract": contract} if contract else {}
    module = (
        get_environment()
        .from_string(path.read_text(), globals={"adapter": adapter, "config": config})
        .module
    )

    module.dbt_macro__expand_incremental_target_column_types("tmp", "target")

    if contract and contract["enforced"]:
        adapter.expand_target_column_types.assert_not_called()
    else:
        adapter.expand_target_column_types.assert_called_once_with(
            from_relation="tmp", to_relation="target"
        )
