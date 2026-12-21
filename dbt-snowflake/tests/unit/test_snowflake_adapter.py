import agate
import re
import unittest
from multiprocessing import get_context
from contextlib import contextmanager
from unittest import mock

from dbt.adapters.exceptions import ApproximateMatchError, RelationReturnedMultipleResultsError
from dbt.adapters.snowflake import SnowflakeAdapter
from dbt.adapters.snowflake import Plugin as SnowflakePlugin
from dbt.adapters.snowflake import SnowflakeAdapterResponse
from dbt.adapters.snowflake.column import SnowflakeColumn
from dbt.adapters.snowflake.connections import SnowflakeCredentials, SnowflakeConnectionManager
from dbt.contracts.files import FileHash
from dbt.context.query_header import generate_query_header_context
from dbt.context.providers import generate_runtime_macro_context
from dbt.contracts.graph.manifest import ManifestStateCheck
from dbt_common.clients import agate_helper
from dbt_common.exceptions import DbtDatabaseError
from snowflake import connector as snowflake_connector
from snowflake.connector.cursor import ResultMetadata

from .utils import (
    config_from_parts_or_dicts,
    inject_adapter,
    mock_connection,
    TestAdapterConversions,
    load_internal_manifest_macros,
    ignore_connector_4_http_error_warnings,
)

# the tests patch the connector's major version to 4
pytestmark = ignore_connector_4_http_error_warnings


class TestSnowflakeAdapter(unittest.TestCase):
    def setUp(self):
        profile_cfg = {
            "outputs": {
                "test": {
                    "type": "snowflake",
                    "account": "test_account",
                    "user": "test_user",
                    "database": "test_database",
                    "warehouse": "test_warehouse",
                    "schema": "public",
                },
            },
            "target": "test",
        }

        project_cfg = {
            "name": "X",
            "version": "0.1",
            "profile": "test",
            "project-root": "/tmp/dbt/does-not-exist",
            "quoting": {
                "identifier": False,
                "schema": True,
            },
            "query-comment": "dbt",
            "config-version": 2,
        }
        self.config = config_from_parts_or_dicts(project_cfg, profile_cfg)
        self.assertEqual(self.config.query_comment.comment, "dbt")
        self.assertEqual(self.config.query_comment.append, None)

        self.handle = mock.MagicMock(spec=snowflake_connector.SnowflakeConnection)
        self.cursor = self.handle.cursor.return_value
        self.cursor.stats = None  # Explicitly set to None to avoid MagicMock auto-creation
        self.mock_execute = self.cursor.execute
        self.mock_execute.return_value = mock.MagicMock(sfqid="42")
        self.patcher = mock.patch("dbt.adapters.snowflake.connections.snowflake.connector.connect")
        self.snowflake = self.patcher.start()
        self.snowflake.connect.cursor.return_value = mock.MagicMock(sfqid="42")
        # the revocation check arguments depend on the connector's major version; the expected
        # `connect()` calls below are for 4.x unless a test says otherwise
        self.connector_version_patcher = mock.patch(
            "dbt.adapters.snowflake.connections._connector_major_version", return_value=4
        )
        self.connector_major_version = self.connector_version_patcher.start()
        # (major, 3) unless a test overrides it
        self.connector_full_version_patcher = mock.patch(
            "dbt.adapters.snowflake.connections._connector_version",
            side_effect=lambda: (self.connector_major_version.return_value, 3),
        )
        self.connector_version = self.connector_full_version_patcher.start()

        # Create the Manifest.state_check patcher
        @mock.patch("dbt.parser.manifest.ManifestLoader.build_manifest_state_check")
        def _mock_state_check(self):
            all_projects = self.all_projects
            return ManifestStateCheck(
                vars_hash=FileHash.from_contents("vars"),
                project_hashes={name: FileHash.from_contents(name) for name in all_projects},
                profile_hash=FileHash.from_contents("profile"),
            )

        self.load_state_check = mock.patch(
            "dbt.parser.manifest.ManifestLoader.build_manifest_state_check"
        )
        self.mock_state_check = self.load_state_check.start()
        self.mock_state_check.side_effect = _mock_state_check

        self.snowflake.return_value = self.handle
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        self.adapter.set_macro_resolver(load_internal_manifest_macros(self.config))
        self.adapter.set_macro_context_generator(generate_runtime_macro_context)
        self.adapter.connections.set_query_header(
            generate_query_header_context(self.config, self.adapter.get_macro_resolver())
        )

        self.qh_patch = mock.patch.object(self.adapter.connections.query_header, "add")
        self.mock_query_header_add = self.qh_patch.start()
        self.mock_query_header_add.side_effect = lambda q: "/* dbt */\n{}".format(q)
        self.adapter.acquire_connection()
        inject_adapter(self.adapter, SnowflakePlugin)

    def tearDown(self):
        # we want a unique self.handle every time.
        self.adapter.cleanup_connections()
        self.qh_patch.stop()
        self.patcher.stop()
        self.connector_version_patcher.stop()
        self.connector_full_version_patcher.stop()
        self.load_state_check.stop()

    def test_fail_on_unexpected_existing_relation_flag_defaults_on(self):
        flag = self.adapter.behavior.snowflake_fail_on_unexpected_existing_relation
        self.assertTrue(flag.no_warn)

    def test_quoting_on_drop_schema(self):
        relation = SnowflakeAdapter.Relation.create(
            database="test_database",
            schema="test_schema",
            quote_policy=self.adapter.config.quoting,
        )
        self.adapter.drop_schema(relation)

        self.mock_execute.assert_has_calls(
            [
                mock.call(
                    '/* dbt */\ndrop schema if exists test_database."test_schema" cascade', None
                )
            ]
        )

    def test_quoting_on_drop(self):
        relation = self.adapter.Relation.create(
            database="test_database",
            schema="test_schema",
            identifier="test_table",
            type="table",
            quote_policy=self.adapter.config.quoting,
        )
        self.adapter.drop_relation(relation)

        self.mock_execute.assert_has_calls(
            [
                mock.call(
                    '/* dbt */\ndrop table if exists test_database."test_schema".test_table cascade',
                    None,
                )
            ]
        )

    def test_quoting_on_truncate(self):
        relation = self.adapter.Relation.create(
            database="test_database",
            schema="test_schema",
            identifier="test_table",
            type="table",
            quote_policy=self.adapter.config.quoting,
        )
        self.adapter.truncate_relation(relation)

        # no query comment because wrapped in begin; + commit; for explicit DML
        self.mock_execute.assert_has_calls(
            [
                mock.call("/* dbt */\nBEGIN", None),
                mock.call(
                    '/* dbt */\ntruncate table test_database."test_schema".test_table\n  ;', None
                ),
                mock.call("/* dbt */\nCOMMIT", None),
            ]
        )

    def test_quoting_on_rename(self):
        from_relation = self.adapter.Relation.create(
            database="test_database",
            schema="test_schema",
            identifier="table_a",
            type="table",
            quote_policy=self.adapter.config.quoting,
        )
        to_relation = self.adapter.Relation.create(
            database="test_database",
            schema="test_schema",
            identifier="table_b",
            type="table",
            quote_policy=self.adapter.config.quoting,
        )

        self.adapter.rename_relation(from_relation=from_relation, to_relation=to_relation)
        self.mock_execute.assert_has_calls(
            [
                mock.call(
                    '/* dbt */\nalter table test_database."test_schema".table_a rename to test_database."test_schema".table_b',
                    None,
                )
            ]
        )

    @contextmanager
    def current_warehouse(self, response):
        # there is probably some elegant way built into mock.patch to do this
        fetchall_return = self.cursor.fetchall.return_value
        execute_side_effect = self.mock_execute.side_effect

        def execute_effect(sql, *args, **kwargs):
            if sql == "/* dbt */\nselect current_warehouse() as warehouse":
                self.cursor.description = [["name"]]
                self.cursor.fetchall.return_value = [[response]]
            else:
                self.cursor.description = None
                self.cursor.fetchall.return_value = fetchall_return
            return self.mock_execute.return_value

        self.mock_execute.side_effect = execute_effect
        try:
            yield
        finally:
            self.cursor.fetchall.return_value = fetchall_return
            self.mock_execute.side_effect = execute_side_effect

    def _strip_transactions(self):
        result = []
        for call_args in self.mock_execute.call_args_list:
            args, kwargs = tuple(call_args)
            is_transactional = (
                len(kwargs) == 0
                and len(args) == 2
                and args[1] is None
                and args[0] in {"BEGIN", "COMMIT"}
            )
            if not is_transactional:
                result.append(call_args)
        return result

    def test_pre_post_hooks_warehouse(self):
        with self.current_warehouse("warehouse"):
            config = {"snowflake_warehouse": "other_warehouse"}
            result = self.adapter.pre_model_hook(config)
            self.assertIsNotNone(result)
            calls = [
                mock.call("/* dbt */\nselect current_warehouse() as warehouse", None),
                mock.call("/* dbt */\nuse warehouse other_warehouse", None),
            ]
            self.mock_execute.assert_has_calls(calls)
            self.adapter.post_model_hook(config, result)
            calls.append(mock.call("/* dbt */\nuse warehouse warehouse", None))
            self.mock_execute.assert_has_calls(calls)

    def test_pre_post_hooks_no_warehouse(self):
        with self.current_warehouse("warehouse"):
            config = {}
            result = self.adapter.pre_model_hook(config)
            self.assertIsNone(result)
            self.mock_execute.assert_not_called()
            self.adapter.post_model_hook(config, result)
            self.mock_execute.assert_not_called()

    def test_cancel_open_connections_empty(self):
        self.assertEqual(len(list(self.adapter.cancel_open_connections())), 0)

    def test_cancel_open_connections_master(self):
        key = self.adapter.connections.get_thread_identifier()
        self.adapter.connections.thread_connections[key] = mock_connection("master")
        self.assertEqual(len(list(self.adapter.cancel_open_connections())), 0)

    def test_cancel_open_connections_single(self):
        master = mock_connection("master")
        model = mock_connection("model")
        model.handle.session_id = 42

        key = self.adapter.connections.get_thread_identifier()
        self.adapter.connections.thread_connections.update(
            {
                key: master,
                1: model,
            }
        )
        with mock.patch.object(self.adapter.connections, "add_query") as add_query:
            query_result = mock.MagicMock()
            add_query.return_value = (None, query_result)

            self.assertEqual(len(list(self.adapter.cancel_open_connections())), 1)

            add_query.assert_called_once_with("select system$cancel_all_queries(42)")

    def test_client_session_keep_alive_false_by_default(self):
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key=None,
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                ),
            ]
        )

    def test_client_session_keep_alive_true(self):
        self.config.credentials = self.config.credentials.replace(
            client_session_keep_alive=True,
            # this gets defaulted via `__post_init__` when `client_session_keep_alive` comes in as `False`
            # then when `replace` is called, `__post_init__` cannot set it back to `None` since it cannot
            # tell the difference between set by user and set by `__post_init__`
            reuse_connections=None,
        )
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=True,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key=None,
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )
        # `reuse_connections` stays None with keep-alive on, and must not reach the
        # connector: snowflake-connector-python 5.x rejects a None option (#2293)
        self.assertIsNone(conn.credentials.reuse_connections)
        self.assertNotIn("reuse_connections", self.snowflake.call_args.kwargs)

    def test_revocation_check_mode_enabled_uses_fail_closed_ocsp_on_connector_4(self):
        self.config.credentials = self.config.credentials.replace(revocation_check_mode="ENABLED")
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key=None,
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=False,
                ),
            ]
        )

    def test_no_revocation_args_by_default_on_connector_5(self):
        self.connector_major_version.return_value = 5
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        conn.handle
        # CRL checks are opt-in on 5.x, and it has no OCSP, so no revocation options are sent
        kwargs = self.snowflake.call_args.kwargs
        for key in (
            "crl_check_mode",
            "disable_ocsp_checks",
            "insecure_mode",
            "ocsp_fail_open",
            "ocsp_root_certs_dict_lock_timeout",
        ):
            self.assertNotIn(key, kwargs)
        # pinned so 5.x doesn't warn that its default will change
        self.assertIs(kwargs["enable_server_session_keep_alive_auto_detection"], True)

    def test_revocation_checks_use_crl_on_connector_5(self):
        self.connector_major_version.return_value = 5
        self.config.credentials = self.config.credentials.replace(revocation_check_mode="ADVISORY")
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        # no OCSP options: connector 5.x has no OCSP and only checks CRLs
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key=None,
                    application="dbt",
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    crl_check_mode="ADVISORY",
                    enable_server_session_keep_alive_auto_detection=True,
                    retry_max_attempts=15,
                    retry_backoff_jitter="none",
                ),
            ]
        )

    def test_retry_args_on_connector_5_3(self):
        self.connector_major_version.return_value = 5
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        conn.handle
        kwargs = self.snowflake.call_args.kwargs
        self.assertEqual(kwargs["retry_max_attempts"], 15)
        self.assertEqual(kwargs["retry_backoff_jitter"], "none")

    def test_no_retry_args_on_connector_5_2(self):
        self.connector_major_version.return_value = 5
        self.connector_version.side_effect = lambda: (5, 2)
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        conn.handle
        kwargs = self.snowflake.call_args.kwargs
        self.assertNotIn("retry_max_attempts", kwargs)
        self.assertNotIn("retry_backoff_jitter", kwargs)

    def test_dotted_account_is_passed_unchanged_on_connector_4(self):
        self.config.credentials = self.config.credentials.replace(account="test_account.us-east-1")
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        conn.handle
        kwargs = self.snowflake.call_args.kwargs
        self.assertEqual(kwargs["account"], "test-account.us-east-1")
        self.assertNotIn("host", kwargs)

    def test_dotted_account_logs_in_like_connector_4_on_connector_5(self):
        self.connector_major_version.return_value = 5
        self.config.credentials = self.config.credentials.replace(account="test_account.us-east-1")
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        conn.handle
        kwargs = self.snowflake.call_args.kwargs
        self.assertEqual(kwargs["account"], "test-account")
        self.assertEqual(kwargs["host"], "test-account.us-east-1.snowflakecomputing.com")

    def test_client_has_query_tag(self):
        self.config.credentials = self.config.credentials.replace(query_tag="test_query_tag")
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key=None,
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={"QUERY_TAG": "test_query_tag"},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

        expected_connection_info = [
            (k, v) for (k, v) in self.config.credentials.connection_info() if k == "query_tag"
        ]
        self.assertEqual([("query_tag", "test_query_tag")], expected_connection_info)

    def test_user_pass_authentication(self):
        self.config.credentials = self.config.credentials.replace(
            password="test_password",
        )
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    password="test_password",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key=None,
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    def test_authenticator_user_pass_authentication(self):
        self.config.credentials = self.config.credentials.replace(
            password="test_password",
            authenticator="test_sso_url",
        )
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    password="test_password",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    authenticator="test_sso_url",
                    private_key=None,
                    application="dbt",
                    client_request_mfa_token=True,
                    client_store_temporary_credential=True,
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    def test_authenticator_externalbrowser_authentication(self):
        self.config.credentials = self.config.credentials.replace(authenticator="externalbrowser")
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    authenticator="externalbrowser",
                    private_key=None,
                    application="dbt",
                    client_request_mfa_token=True,
                    client_store_temporary_credential=True,
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    def test_authenticator_oauth_authentication(self):
        self.config.credentials = self.config.credentials.replace(
            authenticator="oauth",
            token="my-oauth-token",
        )
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    authenticator="oauth",
                    token="my-oauth-token",
                    private_key=None,
                    application="dbt",
                    client_request_mfa_token=True,
                    client_store_temporary_credential=True,
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    @mock.patch(
        "dbt.adapters.snowflake.SnowflakeCredentials._get_private_key", return_value="test_key"
    )
    def test_authenticator_private_key_authentication(self, mock_get_private_key):
        self.config.credentials = self.config.credentials.replace(
            private_key_path="/tmp/test_key.p8",
            private_key_passphrase="p@ssphr@se",
        )

        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key="test_key",
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    @mock.patch(
        "dbt.adapters.snowflake.SnowflakeCredentials._get_private_key", return_value="test_key"
    )
    def test_authenticator_private_key_authentication_no_passphrase(self, mock_get_private_key):
        self.config.credentials = self.config.credentials.replace(
            private_key_path="/tmp/test_key.p8",
            private_key_passphrase=None,
        )

        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key="test_key",
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    def test_authenticator_jwt_authentication(self):
        self.config.credentials = self.config.credentials.replace(
            authenticator="jwt", token="my-jwt-token", user=None
        )
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    warehouse="test_warehouse",
                    authenticator="oauth",
                    token="my-jwt-token",
                    private_key=None,
                    application="dbt",
                    client_request_mfa_token=True,
                    client_store_temporary_credential=True,
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    def test_query_tag(self):
        self.config.credentials = self.config.credentials.replace(
            password="test_password", query_tag="test_query_tag"
        )
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    password="test_password",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key=None,
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={"QUERY_TAG": "test_query_tag"},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    def test_reuse_connections_with_keep_alive(self):
        self.config.credentials = self.config.credentials.replace(
            reuse_connections=True, client_session_keep_alive=True
        )
        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=True,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key=None,
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )
        # dbt still pools connections (see `SnowflakeConnectionManager.release`), but
        # `reuse_connections` is not a connector option, so it is never passed to it
        self.assertTrue(conn.credentials.reuse_connections)
        self.assertNotIn("reuse_connections", self.snowflake.call_args.kwargs)

    @mock.patch(
        "dbt.adapters.snowflake.SnowflakeCredentials._get_private_key", return_value="test_key"
    )
    def test_authenticator_private_key_string_authentication(self, mock_get_private_key):
        self.config.credentials = self.config.credentials.replace(
            private_key="dGVzdF9rZXk=",
            private_key_passphrase="p@ssphr@se",
        )

        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key="test_key",
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    @mock.patch(
        "dbt.adapters.snowflake.SnowflakeCredentials._get_private_key", return_value="test_key"
    )
    def test_authenticator_private_key_string_authentication_no_passphrase(
        self, mock_get_private_key
    ):
        self.config.credentials = self.config.credentials.replace(
            private_key="dGVzdF9rZXk=",
            private_key_passphrase=None,
        )

        self.adapter = SnowflakeAdapter(self.config, get_context("spawn"))
        conn = self.adapter.connections.set_connection_name(name="new_connection_with_new_config")

        self.snowflake.assert_not_called()
        conn.handle
        self.snowflake.assert_has_calls(
            [
                mock.call(
                    account="test-account",
                    autocommit=True,
                    client_session_keep_alive=False,
                    database="test_database",
                    role=None,
                    schema="public",
                    user="test_user",
                    warehouse="test_warehouse",
                    private_key="test_key",
                    application="dbt",
                    disable_ocsp_checks=False,
                    platform_detection_timeout_seconds=0.0,
                    session_parameters={},
                    ocsp_root_certs_dict_lock_timeout=10,
                    ocsp_fail_open=True,
                )
            ]
        )

    def test_get_relation_without_quotes(self):
        with mock.patch.object(self.adapter, "list_relations") as list_relations:
            list_relations.return_value = [
                SnowflakeAdapter.Relation.create(
                    database="TEST_DATABASE", schema="test_schema", identifier="TEST_TABLE"
                )
            ]
            relation = self.adapter.get_relation("test_database", "test_schema", "test_table")
            assert relation.render() == "TEST_DATABASE.test_schema.TEST_TABLE"

    def test_get_relation_with_quotes(self):
        with mock.patch.object(self.adapter, "list_relations") as list_relations:
            list_relations.return_value = [
                SnowflakeAdapter.Relation.create(
                    database="test_database", schema="test_schema", identifier="test_TABLE"
                )
            ]
            relation = self.adapter.get_relation('"test_database"', "test_schema", '"test_TABLE"')
            assert relation.render() == "test_database.test_schema.test_TABLE"

    @staticmethod
    def _show_objects_relation(identifier="my_table"):
        # SHOW OBJECTS in a catalog-linked database returns lowercase schema and table names
        return SnowflakeAdapter.Relation.create(
            database="MY_CLD",
            schema="my_schema",
            identifier=identifier,
            quote_policy={"database": True, "schema": True, "identifier": True},
        )

    @staticmethod
    def _cld_config(case_sensitivity):
        config = f'{{"catalog_case_sensitivity":"{case_sensitivity}"}}'
        return None, agate.Table([[config]], column_names=["config"])

    def test_get_relation_case_insensitive_catalog_linked_database(self):
        listed = self._show_objects_relation()
        with (
            mock.patch.object(self.adapter, "list_relations", return_value=[listed]),
            mock.patch.object(
                self.adapter, "execute", return_value=self._cld_config("CASE_INSENSITIVE")
            ) as execute,
        ):
            relation = self.adapter.get_relation("my_cld", "my_schema", "my_table")
            assert relation is listed
            assert relation.render() == '"MY_CLD"."my_schema"."my_table"'
            # the database's mode is looked up once and reused
            self.adapter.get_relation("my_cld", "my_schema", "my_table")
            execute.assert_called_once()
            assert (
                "system$get_catalog_linked_database_config('\"MY_CLD\"')"
                in execute.call_args[0][0]
            )

    def test_get_relation_case_insensitive_catalog_linked_database_ambiguous(self):
        listed = [self._show_objects_relation(), self._show_objects_relation("MY_TABLE")]
        with (
            mock.patch.object(self.adapter, "list_relations", return_value=listed),
            mock.patch.object(
                self.adapter, "execute", return_value=self._cld_config("CASE_INSENSITIVE")
            ),
        ):
            with self.assertRaises(RelationReturnedMultipleResultsError):
                self.adapter.get_relation("my_cld", "my_schema", "my_table")

    def test_get_relation_case_sensitive_catalog_linked_database(self):
        with (
            mock.patch.object(
                self.adapter, "list_relations", return_value=[self._show_objects_relation()]
            ),
            mock.patch.object(
                self.adapter, "execute", return_value=self._cld_config("CASE_SENSITIVE")
            ),
        ):
            with self.assertRaises(ApproximateMatchError):
                self.adapter.get_relation("my_cld", "my_schema", "my_table")

    def test_get_relation_approximate_match_outside_catalog_linked_database(self):
        with (
            mock.patch.object(
                self.adapter, "list_relations", return_value=[self._show_objects_relation()]
            ),
            mock.patch.object(
                self.adapter,
                "execute",
                side_effect=DbtDatabaseError("001006 (22023): SQL compilation error"),
            ),
        ):
            with self.assertRaises(ApproximateMatchError):
                self.adapter.get_relation("my_cld", "my_schema", "my_table")

    def test_get_relation_exact_match_skips_catalog_linked_database_lookup(self):
        with (
            mock.patch.object(
                self.adapter, "list_relations", return_value=[self._show_objects_relation()]
            ),
            mock.patch.object(self.adapter, "execute") as execute,
        ):
            relation = self.adapter.get_relation('"MY_CLD"', "my_schema", '"my_table"')
            assert relation.render() == '"MY_CLD"."my_schema"."my_table"'
            execute.assert_not_called()

    def test_list_relations_function_discovery(self):
        schema = self.adapter.Relation.create(database="DB", schema="PUBLIC")
        objects = agate.Table(
            [("DB", "PUBLIC", "ITEM", "TABLE", "N", "N")],
            ["database_name", "schema_name", "name", "kind", "is_dynamic", "is_iceberg"],
            column_types=[agate.Text()] * 6,
        )
        functions = agate.Table(
            [("DB", "PUBLIC", "DOUBLE_PRICE", "N")],
            ["catalog_name", "schema_name", "name", "is_builtin"],
            column_types=[agate.Text()] * 4,
        )
        # Core exposes functions separately from the nodes used to populate the cache.
        for graph, flags, expect_functions in [
            ({"functions": {}}, {}, False),
            ({"functions": {"function.X.double_price": {}}}, {}, True),
            ({"functions": {}}, {"list_function_relations": True}, True),
            ({}, {}, True),
        ]:
            with self.subTest(graph=graph, flags=flags):
                self.adapter.get_macro_resolver().flat_graph = graph
                with (
                    mock.patch.dict(self.config.flags, flags),
                    mock.patch.object(self.adapter.connections, "execute") as execute,
                ):
                    execute.side_effect = [("OK", objects), ("OK", functions)]
                    relations = self.adapter.list_relations_without_caching(schema)

                queries = [call.kwargs["sql"].strip().lower() for call in execute.call_args_list]
                assert queries[0].startswith("show objects in ")
                if expect_functions:
                    assert len(queries) == 2
                    assert queries[1].startswith("show user functions in ")
                    assert [r.identifier for r in relations] == ["ITEM", "DOUBLE_PRICE"]
                else:
                    assert len(queries) == 1
                    assert [r.identifier for r in relations] == ["ITEM"]

    def test_explicit_function_listing_without_project_functions(self):
        self.adapter.get_macro_resolver().flat_graph = {"functions": {}}
        functions = agate.Table([], ["catalog_name", "schema_name", "name", "is_builtin"])
        with mock.patch.object(
            self.adapter.connections, "execute", return_value=("OK", functions)
        ):
            result = self.adapter.execute_macro(
                "list_function_relations_without_caching", kwargs={"schema_relation": "DB.PUBLIC"}
            )
        assert result is functions

    def test_normalize_show_objects_result_fixes_type_mismatch(self):
        # Simulate the type mismatch that occurs across paginated SHOW OBJECTS pages.
        # Page 1: tables have numeric `rows` — we construct with Number to simulate this.
        table_page = agate.Table(
            [(1000, "MY_TABLE", "TABLE")],
            column_names=["rows", "name", "kind"],
            column_types=[agate.Number(), agate.Text(), agate.Text()],
        )
        # Page 2: views have NULL `rows` — we construct with Text to simulate the
        # mismatched type that agate would infer for an all-NULL column.
        view_page = agate.Table(
            [(None, "MY_VIEW", "VIEW")],
            column_names=["rows", "name", "kind"],
            column_types=[agate.Text(), agate.Text(), agate.Text()],
        )
        # Confirm the pre-existing mismatch that would cause merge() to raise.
        assert type(table_page.columns["rows"].data_type) is not type(
            view_page.columns["rows"].data_type
        )

        normalized_table = self.adapter.normalize_show_objects_result(table_page)
        normalized_view = self.adapter.normalize_show_objects_result(view_page)

        # `rows` is a known numeric column — both pages should now have Number.
        assert isinstance(normalized_table.columns["rows"].data_type, agate.Number)
        assert isinstance(normalized_view.columns["rows"].data_type, agate.Number)
        # Unknown columns default to Text.
        assert isinstance(normalized_table.columns["name"].data_type, agate.Text)
        assert isinstance(normalized_table.columns["kind"].data_type, agate.Text)

        # The merge should now succeed without raising.
        merged = normalized_table.merge([normalized_table, normalized_view])
        assert len(merged) == 2

    def test_normalize_show_objects_result_handles_empty_page(self):
        # An empty result set (0 rows) should normalize without error and stay empty.
        # Without normalization, agate infers all columns as Number on empty pages,
        # which mismatches non-empty pages and breaks the merge.
        empty_page = agate.Table(
            [],
            column_names=["rows", "name", "kind"],
            column_types=[agate.Number(), agate.Text(), agate.Text()],
        )
        normalized = self.adapter.normalize_show_objects_result(empty_page)
        assert len(normalized) == 0
        assert isinstance(normalized.columns["rows"].data_type, agate.Number)
        assert isinstance(normalized.columns["name"].data_type, agate.Text)

    def test_normalize_show_objects_result_applies_known_column_types(self):
        # created_on → DateTime, rows/bytes → Number, everything else → Text.
        table_page = agate.Table(
            [("2024-01-01 00:00:00", 42, 99, "MY_TABLE", "TABLE")],
            column_names=["created_on", "rows", "bytes", "name", "kind"],
            column_types=[
                agate.Text(),
                agate.Number(),
                agate.Number(),
                agate.Text(),
                agate.Text(),
            ],
        )
        normalized = self.adapter.normalize_show_objects_result(table_page)
        assert isinstance(normalized.columns["created_on"].data_type, agate.DateTime)
        assert isinstance(normalized.columns["rows"].data_type, agate.Number)
        assert isinstance(normalized.columns["bytes"].data_type, agate.Number)
        assert isinstance(normalized.columns["name"].data_type, agate.Text)
        assert isinstance(normalized.columns["kind"].data_type, agate.Text)

    def test_get_column_schema_from_query_keeps_fixed_precision_and_scale(self):
        self.cursor.description = [
            ResultMetadata("PRICE", 0, None, None, 38, 2, True),
            ResultMetadata("NAME", 2, None, 16777216, None, None, True),
            ResultMetadata("UPDATED_AT", 6, None, None, 0, 9, True),
        ]
        price, name, updated_at = self.adapter.get_column_schema_from_query("select 1")

        # dtype stays FIXED so contract checks are unchanged
        assert price.dtype == "FIXED"
        assert price.data_type == "FIXED"
        assert (price.numeric_precision, price.numeric_scale) == (38, 2)
        # precision and scale are only carried for FIXED
        assert (name.numeric_precision, name.numeric_scale) == (None, None)
        assert (updated_at.numeric_precision, updated_at.numeric_scale) == (None, None)


class TestSnowflakeAdapterConversions(TestAdapterConversions):
    def test_convert_text_type(self):
        rows = [
            ["", "a1", "stringval1"],
            ["", "a2", "stringvalasdfasdfasdfa"],
            ["", "a3", "stringval3"],
        ]
        agate_table = self._make_table_of(rows, agate.Text)
        expected = ["text", "text", "text"]
        for col_idx, expect in enumerate(expected):
            assert SnowflakeAdapter.convert_text_type(agate_table, col_idx) == expect

    def test_convert_number_type(self):
        rows = [
            ["", "23.98", "-1"],
            ["", "12.78", "-2"],
            ["", "79.41", "-3"],
        ]
        agate_table = self._make_table_of(rows, agate.Number)
        expected = ["integer", "float8", "integer"]
        for col_idx, expect in enumerate(expected):
            assert SnowflakeAdapter.convert_number_type(agate_table, col_idx) == expect

    def test_convert_boolean_type(self):
        rows = [
            ["", "false", "true"],
            ["", "false", "false"],
            ["", "false", "true"],
        ]
        agate_table = self._make_table_of(rows, agate.Boolean)
        expected = ["boolean", "boolean", "boolean"]
        for col_idx, expect in enumerate(expected):
            assert SnowflakeAdapter.convert_boolean_type(agate_table, col_idx) == expect

    def test_convert_datetime_type(self):
        rows = [
            ["", "20190101T01:01:01Z", "2019-01-01 01:01:01"],
            ["", "20190102T01:01:01Z", "2019-01-01 01:01:01"],
            ["", "20190103T01:01:01Z", "2019-01-01 01:01:01"],
        ]
        agate_table = self._make_table_of(
            rows, [agate.DateTime, agate_helper.ISODateTime, agate.DateTime]
        )
        expected = [
            "timestamp without time zone",
            "timestamp without time zone",
            "timestamp without time zone",
        ]
        for col_idx, expect in enumerate(expected):
            assert SnowflakeAdapter.convert_datetime_type(agate_table, col_idx) == expect

    def test_convert_date_type(self):
        rows = [
            ["", "2019-01-01", "2019-01-04"],
            ["", "2019-01-02", "2019-01-04"],
            ["", "2019-01-03", "2019-01-04"],
        ]
        agate_table = self._make_table_of(rows, agate.Date)
        expected = ["date", "date", "date"]
        for col_idx, expect in enumerate(expected):
            assert SnowflakeAdapter.convert_date_type(agate_table, col_idx) == expect

    def test_convert_time_type(self):
        # dbt's default type testers actually don't have a TimeDelta at all.
        agate.TimeDelta
        rows = [
            ["", "120s", "10s"],
            ["", "3m", "11s"],
            ["", "1h", "12s"],
        ]
        agate_table = self._make_table_of(rows, agate.TimeDelta)
        expected = ["time", "time", "time"]
        for col_idx, expect in enumerate(expected):
            assert SnowflakeAdapter.convert_time_type(agate_table, col_idx) == expect


class TestSnowflakeColumn(unittest.TestCase):
    def test_text_from_description(self):
        col = SnowflakeColumn.from_description("my_col", "TEXT")
        assert col.column == "my_col"
        assert col.dtype == "TEXT"
        assert col.char_size is None
        assert col.numeric_precision is None
        assert col.numeric_scale is None
        assert col.is_float() is False
        assert col.is_number() is False
        assert col.is_numeric() is False
        assert col.is_string() is True
        assert col.is_integer() is False
        assert col.string_size() == 16777216

        col = SnowflakeColumn.from_description("my_col", "VARCHAR")
        assert col.column == "my_col"
        assert col.dtype == "VARCHAR"
        assert col.char_size is None
        assert col.numeric_precision is None
        assert col.numeric_scale is None
        assert col.is_float() is False
        assert col.is_number() is False
        assert col.is_numeric() is False
        assert col.is_string() is True
        assert col.is_integer() is False
        assert col.string_size() == 16777216

    def test_sized_varchar_from_description(self):
        col = SnowflakeColumn.from_description("my_col", "VARCHAR(256)")
        assert col.column == "my_col"
        assert col.dtype == "VARCHAR"
        assert col.char_size == 256
        assert col.numeric_precision is None
        assert col.numeric_scale is None
        assert col.is_float() is False
        assert col.is_number() is False
        assert col.is_numeric() is False
        assert col.is_string() is True
        assert col.is_integer() is False
        assert col.string_size() == 256

    def test_sized_decimal_from_description(self):
        col = SnowflakeColumn.from_description("my_col", "DECIMAL(1, 0)")
        assert col.column == "my_col"
        assert col.dtype == "DECIMAL"
        assert col.char_size is None
        assert col.numeric_precision == 1
        assert col.numeric_scale == 0
        assert col.is_float() is False
        assert col.is_number() is True
        assert col.is_numeric() is True
        assert col.is_string() is False
        assert col.is_integer() is False

    def test_float_from_description(self):
        col = SnowflakeColumn.from_description("my_col", "FLOAT8")
        assert col.column == "my_col"
        assert col.dtype == "FLOAT8"
        assert col.char_size is None
        assert col.numeric_precision is None
        assert col.numeric_scale is None
        assert col.is_float() is True
        assert col.is_number() is True
        assert col.is_numeric() is False
        assert col.is_string() is False
        assert col.is_integer() is False

    def test_vector_from_description(self):
        col = SnowflakeColumn.from_description("my_col", "VECTOR(FLOAT, 768)")
        assert col.column == "my_col"
        assert col.dtype == "VECTOR(FLOAT, 768)"
        assert col.char_size is None
        assert col.numeric_precision is None
        assert col.numeric_scale is None
        assert col.is_float() is False
        assert col.is_number() is False
        assert col.is_numeric() is False
        assert col.is_string() is False
        assert col.is_integer() is False


class TestSnowflakeColumnStructuredTypes(unittest.TestCase):
    """
    https://docs.snowflake.com/en/sql-reference/data-types-structured

    Structured types would require a complete AST to fully parse through these types.
    For now, we opt for treating these as opaque strings of the type TYPE(INFO)
    where INFO could be types, sizes, or configuration params.
    """

    def test_array_from_description(self):
        """Documented example of optional NOT NULL param in the array type declaration"""
        col = SnowflakeColumn.from_description("my_col", "ARRAY(VARCHAR(16777216) NOT NULL)")
        assert col.column == "my_col"
        assert col.dtype == "ARRAY(VARCHAR(16777216) NOT NULL)"
        assert col.char_size is None
        assert col.numeric_precision is None
        assert col.numeric_scale is None
        assert col.is_float() is False
        assert col.is_number() is False
        assert col.is_numeric() is False
        assert col.is_string() is False
        assert col.is_integer() is False
        assert col.is_array() is True
        assert col.is_object() is False
        assert col.is_map() is False

    def test_object_from_description_iceberg(self):
        """Iceberg tables allow for extended type descriptions in OBJECT types"""
        col = SnowflakeColumn.from_description(
            "my_col",
            "OBJECT(languagePreference VARCHAR(16777216), localePreference VARCHAR(16777216))",
        )
        assert col.column == "my_col"
        assert (
            col.dtype
            == "OBJECT(languagePreference VARCHAR(16777216), localePreference VARCHAR(16777216))"
        )
        assert col.char_size is None
        assert col.numeric_precision is None
        assert col.numeric_scale is None
        assert col.is_float() is False
        assert col.is_number() is False
        assert col.is_numeric() is False
        assert col.is_string() is False
        assert col.is_integer() is False
        assert col.is_object() is True
        assert col.is_array() is False
        assert col.is_map() is False

    def test_object_from_description_simple(self):
        col = SnowflakeColumn.from_description("my_col", "OBJECT")
        assert col.column == "my_col"
        assert col.dtype == "OBJECT"
        assert col.char_size is None
        assert col.numeric_precision is None
        assert col.numeric_scale is None
        assert col.is_float() is False
        assert col.is_number() is False
        assert col.is_numeric() is False
        assert col.is_string() is False
        assert col.is_integer() is False
        assert col.is_object() is True
        assert col.is_array() is False
        assert col.is_map() is False

    def test_map_from_description(self):
        col = SnowflakeColumn.from_description("my_col", "MAP(VARCHAR(2), VARCHAR(2))")
        assert col.column == "my_col"
        assert col.dtype == "MAP(VARCHAR(2), VARCHAR(2))"
        assert col.char_size is None
        assert col.numeric_precision is None
        assert col.numeric_scale is None
        assert col.is_float() is False
        assert col.is_number() is False
        assert col.is_numeric() is False
        assert col.is_string() is False
        assert col.is_integer() is False
        assert col.is_map() is True
        assert col.is_object() is False
        assert col.is_array() is False


class TestSnowflakeColumnIcebergVarcharNormalization(unittest.TestCase):
    """
    Iceberg v3 tables store VARCHAR as VARCHAR(134217728) instead of Snowflake's
    native VARCHAR(16777216). This causes false schema mismatch errors in structured
    types during incremental runs. Verify normalization in from_description().
    See: https://github.com/dbt-labs/dbt-adapters/issues/1721
    """

    def test_object_iceberg_varchar_normalized(self):
        col = SnowflakeColumn.from_description(
            "my_col", "OBJECT(name VARCHAR(134217728), amount NUMBER(38,0))"
        )
        assert col.dtype == "OBJECT(name VARCHAR(16777216), amount NUMBER(38,0))"

    def test_object_multiple_iceberg_varchars_normalized(self):
        col = SnowflakeColumn.from_description(
            "my_col", "OBJECT(first VARCHAR(134217728), last VARCHAR(134217728))"
        )
        assert col.dtype == "OBJECT(first VARCHAR(16777216), last VARCHAR(16777216))"

    def test_array_iceberg_varchar_normalized(self):
        col = SnowflakeColumn.from_description("my_col", "ARRAY(VARCHAR(134217728) NOT NULL)")
        assert col.dtype == "ARRAY(VARCHAR(16777216) NOT NULL)"

    def test_map_iceberg_varchar_normalized(self):
        col = SnowflakeColumn.from_description(
            "my_col", "MAP(VARCHAR(134217728), VARCHAR(134217728))"
        )
        assert col.dtype == "MAP(VARCHAR(16777216), VARCHAR(16777216))"

    def test_object_normal_varchar_unchanged(self):
        col = SnowflakeColumn.from_description("my_col", "OBJECT(name VARCHAR(100))")
        assert col.dtype == "OBJECT(name VARCHAR(100))"

    def test_object_snowflake_varchar_unchanged(self):
        col = SnowflakeColumn.from_description("my_col", "OBJECT(name VARCHAR(16777216))")
        assert col.dtype == "OBJECT(name VARCHAR(16777216))"

    def test_object_no_varchar_unchanged(self):
        col = SnowflakeColumn.from_description("my_col", "OBJECT(count NUMBER(38,0))")
        assert col.dtype == "OBJECT(count NUMBER(38,0))"

    def test_plain_object_unchanged(self):
        col = SnowflakeColumn.from_description("my_col", "OBJECT")
        assert col.dtype == "OBJECT"

    def test_iceberg_varchar_case_insensitive(self):
        col = SnowflakeColumn.from_description("my_col", "OBJECT(name varchar(134217728))")
        assert col.dtype == "OBJECT(name VARCHAR(16777216))"

    def test_iceberg_vs_snowflake_schema_comparison(self):
        """The key scenario: columns from Iceberg DESC TABLE vs model definition should match."""
        iceberg_col = SnowflakeColumn.from_description(
            "MY_OBJECT_COL", "OBJECT(name VARCHAR(134217728), amount NUMBER(38,0))"
        )
        model_col = SnowflakeColumn.from_description(
            "MY_OBJECT_COL", "OBJECT(name VARCHAR(16777216), amount NUMBER(38,0))"
        )
        assert iceberg_col.data_type == model_col.data_type


class SnowflakeConnectionsTest(unittest.TestCase):
    def test_comment_stripping_regex(self):
        pattern = r"(\".*?\"|\'.*?\')|(/\*.*?\*/|--[^\r\n]*$)"
        comment1 = "-- just comment"
        comment2 = "/* just comment */"
        query1 = "select 1; -- comment"
        query2 = "select 1; /* comment */"
        query3 = "select 1; -- comment\nselect 2; /* comment */ "
        query4 = "select \n1; -- comment\nselect \n2; /* comment */ "
        query5 = "select 1; -- comment \nselect 2; -- comment \nselect 3; -- comment"

        stripped_comment1 = re.sub(re.compile(pattern, re.MULTILINE), "", comment1).strip()

        stripped_comment2 = re.sub(re.compile(pattern, re.MULTILINE), "", comment2).strip()

        stripped_query1 = re.sub(re.compile(pattern, re.MULTILINE), "", query1).strip()

        stripped_query2 = re.sub(re.compile(pattern, re.MULTILINE), "", query2).strip()

        stripped_query3 = re.sub(re.compile(pattern, re.MULTILINE), "", query3).strip()

        stripped_query4 = re.sub(re.compile(pattern, re.MULTILINE), "", query4).strip()

        stripped_query5 = re.sub(re.compile(pattern, re.MULTILINE), "", query5).strip()

        expected_query_3 = "select 1; \nselect 2;"
        expected_query_4 = "select \n1; \nselect \n2;"
        expected_query_5 = "select 1; \nselect 2; \nselect 3;"

        self.assertEqual("", stripped_comment1)
        self.assertEqual("", stripped_comment2)
        self.assertEqual("select 1;", stripped_query1)
        self.assertEqual("select 1;", stripped_query2)
        self.assertEqual(expected_query_3, stripped_query3)
        self.assertEqual(expected_query_4, stripped_query4)
        self.assertEqual(expected_query_5, stripped_query5)


class TestSnowflakeAdapterCredentials(unittest.TestCase):
    unencrypted_private_key = (
        b"0\x82\x01T\x02\x01\x000\r\x06\t*\x86H\x86\xf7\r\x01\x01\x01"
        b"\x05\x00\x04\x82\x01>0\x82\x01:\x02\x01\x00\x02A\x00\xd9."
        b"\x15\xc8\xce\xfa\x1c\x9a\xe8/|5lf\xb8\xd9\x13\xc5I\x16i \x9f"
        b"'rO\xb1RkD(\n\xff\x84v\xbaS\x8d\xb46\xf8\x85w\x81\xe2\xc5cy"
        b"\xf1\xb6\xa9i]F\xfc\x04e`\xfbw;\x91\xf5\xcf\x02\x03\x01\x00"
        b"\x01\x02A\x00\x81\x84\xc6a\x17ny\x98\xb8WyO\xb2\xf2\x1f\xd2"
        b"\xf5\xc3v.\xf3K\r\x1fM@\xd1\x93A}H\x13\r\xa7\xd4\n,7L\x14?"
        b"\xff\xe2\xf3\xac\x93\xbb\xdf\xc3\xe5\xea\xf1AG\xc0~\xa2\x9a6"
        b"6\xeb\x11S\xe1\x02!\x00\xf3\x1d\xf1\xcc\xecj\xaf}\x01\xd4"
        b"\xee\x84\x03(Qx9\x9f\xedH\xf1\x016r\xbaE{Uk\x9d,\x13\x02!"
        b"\x00\xe4\xb0I\x8b\x8bU\xe5\x9a\x93V\x9f\xa8Ui\x9cQ\xd7\x12"
        b"\x866g<MK\xa4J5\xb0\xc6\xf7\xce\xd5\x02 wp=\xab\xe4v!R\xf3"
        b"\xc4m\x8d\x93\x93\x8a:\xdbl\x93\x81\xa3Mj7\x81\x05\xc3\xaa"
        b"\xda\x9c\xb3\xdb\x02 w\xafW^C\xd6\xf9\xaasp\x03p\xfa\xfa\xa1"
        b"\xc8'2W\xb1\x83H\t\x00\x0c\x84\x96\"\xe5\x8e\xed\xdd\x02 "
        b'\x1d\\\x02\xbc\xf3\xff\x17":>\xdf[{y\xe8\xc1j\xda\xc2\xa9'
        b"\x9d\x94)_\xe6\x9c\xf1FF\x03Y\x81"
    )
    unencrypted_private_key_encoded = (
        "MIIBVAIBADANBgkqhkiG9w0BAQEFAASCAT4wggE6AgEAAkEA2S4VyM76HJroL3w1bGa42"
        "RPFSRZpIJ8nck+xUmtEKAr/hHa6U420NviFd4HixWN58bapaV1G/ARlYPt3O5H1zwIDAQ"
        "ABAkEAgYTGYRdueZi4V3lPsvIf0vXDdi7zSw0fTUDRk0F9SBMNp9QKLDdMFD//4vOsk7v"
        "fw+Xq8UFHwH6imjY26xFT4QIhAPMd8czsaq99AdTuhAMoUXg5n+1I8QE2crpFe1VrnSwT"
        "AiEA5LBJi4tV5ZqTVp+oVWmcUdcShjZnPE1LpEo1sMb3ztUCIHdwPavkdiFS88RtjZOTi"
        "jrbbJOBo01qN4EFw6ranLPbAiB3r1deQ9b5qnNwA3D6+qHIJzJXsYNICQAMhJYi5Y7t3Q"
        "IgHVwCvPP/FyI6Pt9be3nowWrawqmdlClf5pzxRkYDWYE="
    )
    encrypted_private_key_encoded = (
        "MIIBvTBXBgkqhkiG9w0BBQ0wSjApBgkqhkiG9w0BBQwwHAQIIxdFbtlFbgkCAggAMAwGC"
        "CqGSIb3DQIJBQAwHQYJYIZIAWUDBAEqBBBswzZouyovzUADDQcLUEwgBIIBYAiB+rnGhm"
        "PwKZYOFdyEvkXFFu2aRfqotYHy/qlfVdU4BfNHwBlAlgUOPMN2HJ9KwyiNdBKoQ1Z4KXI"
        "G4AU74QZsVSL+miFf65qqWKLwckL45Y3WMUH1K0YpdO0W+aznjH9msWYuM/zCpQS2rvVX"
        "a5rXpA5praB5nn6kRlTwrQ8DN0ZKOKBX6ojhSE/6TmQtx3d+tmly8ZpTkG5HVTuBMCtDg"
        "Po6mAEvvb4T/dnx9MtUz0d5AgNuVOS5+OI32kX9XVupEGkvdY8iHbx7+skbKFVdHMayBL"
        "0dy5knySv+YGi/T6oM0uApPPk4aT493MNzT8544Wmi/NbNkDx+6XQiTuPZ4OsL0iF3KsX"
        "xfTC4tDGGYn4yW8bnSz3K+lkXA9vyie37nW6ncu+aizT9TgD1q6jFm9u/1G61/Z96oHgz"
        "pVghkP6s3l23U/7qM2PC8CEu18nUDYEhrv6lOwr8EABHV0s="
    )
    encrypted_private_key_passphrase = "insecure"

    def test_private_key_string(self):
        creds = SnowflakeCredentials(
            account="test-account",
            user="test_user",
            database="test_database",
            schema="public",
            private_key=self.unencrypted_private_key_encoded,
        )
        self.assertEqual(creds.auth_args()["private_key"], self.unencrypted_private_key)

    def test_private_key_string_encrypted(self):
        creds = SnowflakeCredentials(
            account="test-account",
            user="test_user",
            database="test_database",
            schema="public",
            private_key=self.encrypted_private_key_encoded,
            private_key_passphrase=self.encrypted_private_key_passphrase,
        )
        self.assertEqual(creds.auth_args()["private_key"], self.unencrypted_private_key)

    def test_malformed_private_key_string(self):
        creds = SnowflakeCredentials(
            account="test-account",
            user="test_user",
            database="test_database",
            schema="public",
            private_key="dGVzdF9rZXk=",
        )
        self.assertRaises(ValueError, creds.auth_args)

    def test_invalid_private_key_string(self):
        creds = SnowflakeCredentials(
            account="test-account",
            user="test_user",
            database="test_database",
            schema="public",
            private_key="invalid[base64]=",
        )
        self.assertRaises(ValueError, creds.auth_args)

    def test_invalid_private_key_path(self):
        creds = SnowflakeCredentials(
            account="test-account",
            user="test_user",
            database="test_database",
            schema="public",
            private_key_path="/tmp/does/not/exist.p8",
        )
        self.assertRaises(FileNotFoundError, creds.auth_args)


class TestSnowflakeGetResponse(unittest.TestCase):
    """Tests for SnowflakeConnectionManager.get_response with cursor.stats support."""

    def test_get_response_with_stats(self):
        """Test get_response populates stats from cursor.stats for DML operations."""
        # Create a mock cursor with stats (simulating snowflake-connector-python >= 4.2.0)
        cursor = mock.MagicMock()
        cursor.sqlstate = None
        cursor.rowcount = 1
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"

        # Mock stats object (like QueryResultStats from snowflake connector)
        stats = mock.MagicMock()
        stats.num_rows_inserted = 100
        stats.num_rows_deleted = 0
        stats.num_rows_updated = 0
        stats.num_dml_duplicates = 0
        cursor.stats = stats

        response = SnowflakeConnectionManager.get_response(cursor)

        assert isinstance(response, SnowflakeAdapterResponse)
        assert response.code == "SUCCESS"
        # rows_affected uses rows_inserted when available and > 0
        assert response.rows_affected == 100
        assert response.query_id == "01abc123-0000-0000-0000-000000000000"
        assert response.rows_inserted == 100
        assert response.rows_deleted == 0
        assert response.rows_updated == 0
        assert response.rows_duplicates == 0

    def test_get_response_with_stats_none_values(self):
        """Test get_response when cursor.stats has None values (non-DML operations)."""
        cursor = mock.MagicMock()
        cursor.sqlstate = None
        cursor.rowcount = 1
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"

        # Mock stats object with None values (like for CREATE VIEW)
        stats = mock.MagicMock()
        stats.num_rows_inserted = None
        stats.num_rows_deleted = None
        stats.num_rows_updated = None
        stats.num_dml_duplicates = None
        cursor.stats = stats

        response = SnowflakeConnectionManager.get_response(cursor)

        assert isinstance(response, SnowflakeAdapterResponse)
        assert response.code == "SUCCESS"
        assert response.rows_affected == 1
        assert response.rows_inserted is None
        assert response.rows_deleted is None
        assert response.rows_updated is None
        assert response.rows_duplicates is None

    def test_get_response_without_stats_attribute(self):
        """Test get_response when cursor doesn't have stats attribute (older connector)."""
        cursor = mock.MagicMock(spec=["sqlstate", "rowcount", "sfqid"])
        cursor.sqlstate = None
        cursor.rowcount = 5
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"

        response = SnowflakeConnectionManager.get_response(cursor)

        assert isinstance(response, SnowflakeAdapterResponse)
        assert response.code == "SUCCESS"
        assert response.rows_affected == 5
        assert response.rows_inserted is None
        assert response.rows_deleted is None
        assert response.rows_updated is None
        assert response.rows_duplicates is None

    def test_get_response_with_stats_none(self):
        """Test get_response when cursor.stats is None."""
        cursor = mock.MagicMock()
        cursor.sqlstate = None
        cursor.rowcount = 3
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"
        cursor.stats = None

        response = SnowflakeConnectionManager.get_response(cursor)

        assert isinstance(response, SnowflakeAdapterResponse)
        assert response.code == "SUCCESS"
        assert response.rows_affected == 3
        assert response.rows_inserted is None
        assert response.rows_deleted is None
        assert response.rows_updated is None
        assert response.rows_duplicates is None

    def test_get_response_with_sqlstate(self):
        """Test get_response preserves sqlstate code when present."""
        cursor = mock.MagicMock()
        cursor.sqlstate = "02000"
        cursor.rowcount = 0
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"
        cursor.stats = None

        response = SnowflakeConnectionManager.get_response(cursor)

        assert isinstance(response, SnowflakeAdapterResponse)
        assert response.code == "02000"
        assert str(response) == "02000 0"

    def test_get_response_with_update_stats(self):
        """Test get_response with UPDATE operation stats."""
        cursor = mock.MagicMock()
        cursor.sqlstate = None
        cursor.rowcount = 50
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"

        stats = mock.MagicMock()
        stats.num_rows_inserted = 0
        stats.num_rows_deleted = 0
        stats.num_rows_updated = 50
        stats.num_dml_duplicates = 0
        cursor.stats = stats

        response = SnowflakeConnectionManager.get_response(cursor)

        assert response.rows_affected == 50
        assert response.rows_inserted == 0
        assert response.rows_updated == 50
        assert response.rows_deleted == 0

    def test_get_response_with_delete_stats(self):
        """Test get_response with DELETE operation stats."""
        cursor = mock.MagicMock()
        cursor.sqlstate = None
        cursor.rowcount = 25
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"

        stats = mock.MagicMock()
        stats.num_rows_inserted = 0
        stats.num_rows_deleted = 25
        stats.num_rows_updated = 0
        stats.num_dml_duplicates = 0
        cursor.stats = stats

        response = SnowflakeConnectionManager.get_response(cursor)

        assert response.rows_affected == 25
        assert response.rows_inserted == 0
        assert response.rows_deleted == 25
        assert response.rows_updated == 0

    def test_get_response_ctas_uses_rows_inserted(self):
        """Test get_response uses rows_inserted for rows_affected for CTAS operations."""
        cursor = mock.MagicMock()
        cursor.sqlstate = None
        cursor.rowcount = 1  # CTAS returns 1 for rowcount (the success message row)
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"

        stats = mock.MagicMock()
        stats.num_rows_inserted = 1000
        stats.num_rows_deleted = 0
        stats.num_rows_updated = 0
        stats.num_dml_duplicates = 0
        cursor.stats = stats

        response = SnowflakeConnectionManager.get_response(cursor)

        # rows_affected should use rows_inserted for accurate reporting
        assert response.rows_affected == 1000
        assert response.rows_inserted == 1000
        assert str(response) == "SUCCESS 1000"

    def test_get_response_uses_rowcount_when_no_rows_inserted(self):
        """Test get_response uses rowcount when rows_inserted is 0 or None."""
        cursor = mock.MagicMock()
        cursor.sqlstate = None
        cursor.rowcount = 1
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"

        stats = mock.MagicMock()
        stats.num_rows_inserted = 0  # No rows inserted
        stats.num_rows_deleted = 0
        stats.num_rows_updated = 0
        stats.num_dml_duplicates = 0
        cursor.stats = stats

        response = SnowflakeConnectionManager.get_response(cursor)

        # rows_affected should use rowcount when rows_inserted is 0
        assert response.rows_affected == 1
        assert response.rows_inserted == 0
        assert str(response) == "SUCCESS 1"

    def test_get_response_rowcount_when_no_stats(self):
        """Test get_response uses rowcount when no stats available."""
        cursor = mock.MagicMock()
        cursor.sqlstate = None
        cursor.rowcount = 5
        cursor.sfqid = "01abc123-0000-0000-0000-000000000000"
        cursor.stats = None

        response = SnowflakeConnectionManager.get_response(cursor)

        # rows_affected should use rowcount when no stats
        assert response.rows_affected == 5
        assert response.rows_inserted is None
        assert str(response) == "SUCCESS 5"
