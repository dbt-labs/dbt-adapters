import base64
import datetime
import decimal
import os
import sys

if sys.version_info < (3, 9):
    from functools import lru_cache

    cache = lru_cache(maxsize=None)
else:
    from functools import cache

import pytz
import re
from contextlib import contextmanager
from dataclasses import dataclass
from io import StringIO
from time import sleep

from typing import Optional, Tuple, Union, Any, List, Iterable, TYPE_CHECKING, Dict, Type

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey
import requests
import snowflake.connector
import snowflake.connector.constants
import snowflake.connector.errors
from snowflake.connector.errors import (
    Error,
    DatabaseError,
    InternalError,
)

from dbt_common.exceptions import (
    DbtInternalError,
    DbtRuntimeError,
    DbtConfigError,
)
from dbt_common.exceptions import DbtDatabaseError
from dbt_common.record import get_record_mode_from_env, RecorderMode
from dbt.adapters.exceptions.connection import FailedToConnectError
from dbt.adapters.contracts.connection import AdapterResponse, Connection, Credentials
from dbt.adapters.snowflake.adapter_response import SnowflakeAdapterResponse
from dbt.adapters.sql import SQLConnectionManager
from dbt.adapters.events.logging import AdapterLogger
from dbt_common.events.functions import warn_or_error
from dbt.adapters.events.types import AdapterEventWarning, AdapterEventError
from dbt_common.ui import line_wrap_message, warning_tag
from dbt.adapters.snowflake.record import SnowflakeRecordReplayHandle

from dbt.adapters.snowflake.auth import private_key_from_file, private_key_from_string
from dbt.adapters.snowflake.query_headers import SnowflakeMacroQueryStringSetter

if TYPE_CHECKING:
    import agate


logger = AdapterLogger("Snowflake")


def setup_snowflake_logging(level: str):
    for logger_name in ["snowflake.connector", "botocore", "boto3"]:
        logger.debug(f"Setting {logger_name} to {level} (file logging only)")
        logger.set_adapter_dependency_log_level(logger_name, level)


if snowflake_level := os.getenv("DBT_SNOWFLAKE_CONNECTOR_DEBUG_LOGGING"):
    if snowflake_level.upper() in ["INFO", "DEBUG", "ERROR"]:
        setup_snowflake_logging(snowflake_level.upper())
    else:
        setup_snowflake_logging("DEBUG")
else:
    setup_snowflake_logging("ERROR")


_TOKEN_REQUEST_URL = "https://{}.snowflakecomputing.com/oauth/token-request"

ACCEPTED_WORKLOAD_IDENTITY_PROVIDERS = ["OIDC", "AZURE", "GCP", "AWS"]

# Appended to a failed Snowflake CREATE OR ALTER: it declares the whole desired end state in place,
# and Snowflake rejects the changes it cannot apply (column reorders, type narrowing, ...).
# CREATE OR REPLACE always can.
CREATE_OR_ALTER_FAILURE_HINT = (
    "Hint: this statement was a CREATE OR ALTER, which cannot apply every change in place. "
    "If the error above is a change CREATE OR ALTER does not support, re-run with `--full-refresh` "
    "to rebuild the object with CREATE OR REPLACE."
)
# Snowflake rejects an in-place change to `transient` (error 001521, "Property 'TRANSIENT_DATA'
# cannot be changed in CREATE OR ALTER"). Offer both recoveries: set `transient` to match the table,
# or rebuild with the default setting.
CREATE_OR_ALTER_TRANSIENT_HINT = (
    "Hint: CREATE OR ALTER cannot change whether a dynamic table is transient, and this model's "
    "`transient` setting does not match the existing table. If `transient` is not set in the model, "
    "dbt uses the default (`snowflake_default_transient_dynamic_tables`), so set `transient` "
    "explicitly to match the table. Or re-run with `--full-refresh` to rebuild the table with the "
    "default setting; that replaces the table and resets its refresh state."
)
_CREATE_OR_ALTER = re.compile(r"create\s+or\s+alter\b", re.IGNORECASE)

ERROR_REDACTION_PATTERNS = {
    re.compile(r"Row Values: \[(.|\n)*\]"): "Row Values: [redacted]",
    re.compile(r"Duplicate field key '(.|\n)*'"): "Duplicate field key '[redacted]'",
}

# values of `revocation_check_mode`: fail-open, fail-closed, no checks
REVOCATION_CHECK_MODES = ("ADVISORY", "ENABLED", "DISABLED")


def _connector_major_version() -> int:
    return int(snowflake.connector.__version__.split(".")[0])


def _connector_version() -> Tuple[int, int]:
    """(major, minor) of the installed connector. "5.4rc1" gives (5, 4), "6" gives (6, 0)."""
    match = re.match(r"(\d+)(?:\.(\d+))?", snowflake.connector.__version__)
    if match is None:
        return 0, 0
    return int(match.group(1)), int(match.group(2) or 0)


# Connector 4.x raises these when an HTTP request made while connecting runs out of retries.
# Connector 5.x never raises them and only keeps them as deprecated aliases: touching one emits
# a DeprecationWarning, and a future release may remove them. So they are looked up by name,
# and only on 4.x, instead of imported.
_CONNECTOR_4_HTTP_ERRORS = (
    "InternalServerError",
    "ServiceUnavailableError",
    "GatewayTimeoutError",
    "RequestTimeoutError",
    "BadGatewayError",
    "OtherHTTPRetryableError",
    "BindUploadError",
)

# Connector 5.x does not retry a result-chunk download whose connection drops partway through
# (4.x does; snowflakedb/drivers#1370). The fetch then fails with this text, as a bare Exception
# or inside InterfaceError 252005 "Failed to convert rows". The connector's other chunk errors
# (decode, decompress, too large) are deterministic, so fetching again would not help them.
_CHUNK_DOWNLOAD_COMMUNICATION_ERROR = "Failed to communicate with Snowflake to get chunk data"

# Connector 5.x stops an HTTP request after 6 attempts, so a short HTTP 503 outage fails the
# query. 5.3 also uses this limit for result downloads (up to 30s each), so keep it low.
_CONNECTOR_5_3_RETRY_ARGS = {"retry_max_attempts": 15, "retry_backoff_jitter": "none"}


# The statements dbt issues, with snowflake_fail_on_unexpected_existing_relation enabled, for an
# incremental model or snapshot whose table is not in the relation cache: a CTAS without OR
# REPLACE, or for Python models a Snowpark write in errorifexists mode.
_LEADING_SQL_COMMENTS = re.compile(r"^\s*(?:/\*.*?\*/\s*|--[^\r\n]*\s*)*", re.DOTALL)
_CREATE_TABLE_AS_WITHOUT_REPLACE = re.compile(
    r"create\s+(?:transient\s+|iceberg\s+)?table\s+(?!if\s+not\s+exists\b)\S.*?\bas\s*\(",
    re.IGNORECASE | re.DOTALL,
)
_WRITE_MODE_ERROR_IF_EXISTS = 'mode("errorifexists")'

UNEXPECTED_EXISTING_RELATION_HINT = (
    "The table was not in dbt's relation cache, so dbt used CREATE instead of CREATE OR REPLACE "
    "to avoid replacing existing data. To replace it, drop the table or run an incremental model "
    "with --full-refresh. To restore the previous behavior, set the "
    "`snowflake_fail_on_unexpected_existing_relation` flag to False."
)


def _is_unexpected_existing_relation_error(msg: str, sql: Optional[str]) -> bool:
    """Whether a CREATE that dbt issued without OR REPLACE failed because the table exists."""
    if "002002" not in msg or "already exists" not in msg:
        return False
    sql = sql or ""
    if _WRITE_MODE_ERROR_IF_EXISTS in msg or _WRITE_MODE_ERROR_IF_EXISTS in sql:
        return True
    statement = _LEADING_SQL_COMMENTS.sub("", sql, count=1)
    return _CREATE_TABLE_AS_WITHOUT_REPLACE.match(statement) is not None


def _create_or_alter_hint(msg: str, sql: Optional[str]) -> Optional[str]:
    """The recovery hint for an error raised by a CREATE OR ALTER statement, or None.

    Only errors whose own text names CREATE OR ALTER get a hint, so a failure with nothing to do
    with the statement form (permissions, a suspended warehouse, a dropped connection) is unchanged.
    """
    statement = _LEADING_SQL_COMMENTS.sub("", sql or "", count=1)
    message = msg.lower()
    if not _CREATE_OR_ALTER.match(statement) or "create or alter" not in message:
        return None
    if "transient" in message:
        return CREATE_OR_ALTER_TRANSIENT_HINT
    return CREATE_OR_ALTER_FAILURE_HINT


def _decimal_binding_to_str(value: Any) -> Any:
    """Bind Decimals as strings, including inside list (IN-clause) bindings.

    Connector 4.x quotes Decimals in client-side binding ('1.5'); 5.x renders them bare,
    which turns NaN/Infinity into invalid SQL. Passing str keeps both majors identical.
    """
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, list):
        return [_decimal_binding_to_str(v) for v in value]
    return value


@cache
def snowflake_private_key(private_key: RSAPrivateKey) -> bytes:
    return private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


@dataclass
class SnowflakeCredentials(Credentials):
    account: str
    user: Optional[str] = None
    warehouse: Optional[str] = None
    role: Optional[str] = None
    password: Optional[str] = None
    authenticator: Optional[str] = None
    private_key: Optional[str] = None
    private_key_path: Optional[str] = None
    private_key_passphrase: Optional[str] = None
    token: Optional[str] = None
    oauth_client_id: Optional[str] = None
    oauth_client_secret: Optional[str] = None
    query_tag: Optional[str] = None
    client_session_keep_alive: bool = False
    host: Optional[str] = None
    port: Optional[int] = None
    proxy_host: Optional[str] = None
    proxy_port: Optional[int] = None
    protocol: Optional[str] = None
    connect_retries: int = 1
    connect_timeout: Optional[int] = None
    retry_on_database_errors: bool = False
    retry_all: bool = False
    insecure_mode: Optional[bool] = False
    # ADVISORY (fail-open), ENABLED (fail-closed) or DISABLED. Unset keeps each connector's
    # default: OCSP fail-open on 4.x, no CRL checks on 5.x; see `revocation_check_args()`
    revocation_check_mode: Optional[str] = None
    # this needs to default to `None` so that we can tell if the user set it; see `__post_init__()`
    reuse_connections: Optional[bool] = None
    s3_stage_vpce_dns_name: Optional[str] = None
    workload_identity_provider: Optional[str] = None
    workload_identity_entra_resource: Optional[str] = None
    # Setting this to 0.0 will disable platform detection which adds query latency
    # this should only be set to a non-zero value if you are using WIF authentication
    platform_detection_timeout_seconds: Optional[float] = (
        None if workload_identity_provider else 0.0
    )

    def __post_init__(self):
        if self.authenticator != "oauth" and (self.oauth_client_secret or self.oauth_client_id):
            # the user probably forgot to set 'authenticator' like I keep doing
            warn_or_error(
                AdapterEventWarning(
                    base_msg="Authenticator is not set to oauth, but an oauth-only parameter is set! Did you mean to set authenticator: oauth?"
                )
            )

        # workload_identity is matched case-insensitively to mirror auth_args(); the
        # other authenticators stay case-sensitive to preserve existing behavior
        is_workload_identity = (self.authenticator or "").lower() == "workload_identity"
        if (
            self.authenticator not in ["oauth", "jwt", "programmatic_access_token"]
            and not is_workload_identity
        ):
            if self.token:
                warn_or_error(
                    AdapterEventWarning(
                        base_msg=(
                            "The token parameter was set, but the authenticator was not set "
                            "to 'oauth', 'jwt', 'programmatic_access_token', or 'workload_identity'."
                        )
                    )
                )

            if not self.user:
                # The user attribute is only optional if 'authenticator' is
                # 'jwt', 'oauth', 'programmatic_access_token', or 'workload_identity'
                warn_or_error(
                    AdapterEventError(base_msg="Invalid profile: 'user' is a required property.")
                )

        self.account, sub_count = re.subn("_", "-", self.account)
        if sub_count:
            logger.debug(
                "Replaced underscores (_) with hyphens (-) in Snowflake account name to form a valid account URL."
            )

        # only default `reuse_connections` to `True` if the user has not turned on `client_session_keep_alive`
        # having both of these set to `True` could lead to hanging open connections, so it should be opt-in behavior
        if self.client_session_keep_alive is False and self.reuse_connections is None:
            self.reuse_connections = True

        if self.revocation_check_mode is not None:
            mode = str(self.revocation_check_mode).upper()
            if mode not in REVOCATION_CHECK_MODES:
                raise DbtConfigError(
                    f"Invalid revocation_check_mode '{self.revocation_check_mode}'. "
                    f"Expected one of: {', '.join(REVOCATION_CHECK_MODES)}"
                )
            if self.insecure_mode and mode == "ENABLED":
                raise DbtConfigError(
                    "insecure_mode turns certificate revocation checks off, so it cannot be "
                    "combined with revocation_check_mode: ENABLED"
                )
            self.revocation_check_mode = mode

    @property
    def type(self):
        return "snowflake"

    @property
    def unique_field(self):
        return self.account

    # the results show up in the output of dbt debug runs, for more see..
    # https://docs.getdbt.com/guides/dbt-ecosystem/adapter-development/3-building-a-new-adapter#editing-the-connection-manager
    def _connection_keys(self):
        return (
            "account",
            "user",
            "database",
            "warehouse",
            "role",
            "schema",
            "authenticator",
            "oauth_client_id",
            "query_tag",
            "client_session_keep_alive",
            "host",
            "port",
            "proxy_host",
            "proxy_port",
            "protocol",
            "connect_retries",
            "connect_timeout",
            "retry_on_database_errors",
            "retry_all",
            "insecure_mode",
            "revocation_check_mode",
            "reuse_connections",
            "s3_stage_vpce_dns_name",
            "workload_identity_provider",
            "workload_identity_entra_resource",
            "platform_detection_timeout_seconds",
        )

    def logout_args(self) -> Dict[str, Any]:
        """Connector arguments for logout on close.

        Connector 5.x emits a FutureWarning on every connect when
        `enable_server_session_keep_alive_auto_detection` is unset, because its default
        will change from True to None. Pin True, the current default: on close the
        connector skips the logout while async queries are still running, matching 4.x.
        Connector 4.x does not have the option.
        """
        if _connector_major_version() >= 5:
            return {"enable_server_session_keep_alive_auto_detection": True}
        return {}

    def retry_args(self) -> Dict[str, Any]:
        """HTTP retry arguments, only on 5.3+: 4.x does not have them, and 5.0 to 5.2 would
        also retry TLS certificate errors."""
        if _connector_version() >= (5, 3):
            return dict(_CONNECTOR_5_3_RETRY_ARGS)
        return {}

    def revocation_check_args(self) -> Dict[str, Any]:
        """Connector arguments for certificate revocation checks.

        Connector 5.x only checks revocation against CRLs, through `crl_check_mode`, and
        ignores the OCSP options. CRL checks are opt-in: when the mode is unset, nothing is
        passed and the connector's default (no checks) applies, because a blocked CRL
        download can fail the connection even in ADVISORY mode.

        Connector 4.x checks with OCSP: fail-open for ADVISORY or unset, fail-closed for
        ENABLED, and no checks for DISABLED or `insecure_mode`.
        """
        mode = "DISABLED" if self.insecure_mode else self.revocation_check_mode
        if _connector_major_version() >= 5:
            return {"crl_check_mode": mode} if mode else {}
        return {
            # the connector's `insecure_mode` is a deprecated alias of `disable_ocsp_checks`
            "disable_ocsp_checks": mode == "DISABLED",
            # always set: from 4.8 the connector skips OCSP checks unless it is set
            "ocsp_fail_open": mode != "ENABLED",
            # cert lock can cause deadlock without timeout, see
            # https://github.com/snowflakedb/snowflake-connector-python/issues/2213
            "ocsp_root_certs_dict_lock_timeout": 10,
        }

    def account_args(self) -> Dict[str, Any]:
        """Connector arguments for the account to log in to.

        Connector 4.x logs in with only the account name: the part of `account` before the
        first dot, without the `-<id>` of a `global` account. Connector 5.x logs in with the
        whole dotted value, which Snowflake can reject with HTTP 404 ("250001 ... Failed to
        login"), for example for org-account names and for locators whose underscores
        `__post_init__` turned into hyphens. On 5.x, pass the name and, unless the profile sets
        `host`, the host as 4.x builds them.
        """
        if _connector_major_version() < 5 or "." not in self.account:
            return {"account": self.account}
        labels = self.account.split(".")
        name = labels[0]
        if labels[1] == "global":
            name = name.rsplit("-", 1)[0]
        args: Dict[str, Any] = {"account": name}
        if not self.host:
            # like connector 4.x, China regions (`cn-...`) use the .cn domain
            tld = "cn" if labels[1].lower().startswith("cn-") else "com"
            args["host"] = f"{self.account}.snowflakecomputing.{tld}"
        return args

    def connect_retryable_exceptions(self) -> List[Type[Exception]]:
        """Exceptions that make dbt retry opening a connection, up to `connect_retries` times.

        On both connector versions a failed login, network error or timeout reaches dbt as an
        OperationalError after the connector's own retries (up to `login_timeout`), so it is not
        retried unless `retry_on_database_errors` or `retry_all` is set. Connector 4.x also
        raises HTTP error classes when a request other than the login request runs out of
        retries, such as the request to an SSO identity provider; 5.x never raises them.
        """
        # `retry_all` and `retry_on_database_errors` are for backwards compatibility
        if self.retry_all:
            return [Error]
        retryable: List[Type[Exception]] = [InternalError]
        if _connector_major_version() < 5:
            retryable += [
                getattr(snowflake.connector.errors, name) for name in _CONNECTOR_4_HTTP_ERRORS
            ]
        if self.retry_on_database_errors:
            retryable.insert(0, DatabaseError)
        return retryable

    def auth_args(self):
        # Pull all of the optional authentication args for the connector,
        # let connector handle the actual arg validation
        result = {}
        if self.user:
            result["user"] = self.user
        if self.password:
            result["password"] = self.password
        if self.host:
            result["host"] = self.host
        if self.port:
            result["port"] = self.port
        if self.proxy_host:
            result["proxy_host"] = self.proxy_host
        if self.proxy_port:
            result["proxy_port"] = self.proxy_port
        if self.protocol:
            result["protocol"] = self.protocol
        if self.authenticator:
            result["authenticator"] = self.authenticator
            if self.authenticator == "oauth":
                token = self.token
                # if we have a client ID/client secret, the token is a refresh
                # token, not an access token
                if self.oauth_client_id and self.oauth_client_secret:
                    token = self._get_access_token()
                elif self.oauth_client_id:
                    warn_or_error(
                        AdapterEventWarning(
                            base_msg="Invalid profile: got an oauth_client_id, but not an oauth_client_secret!"
                        )
                    )
                elif self.oauth_client_secret:
                    warn_or_error(
                        AdapterEventWarning(
                            base_msg="Invalid profile: got an oauth_client_secret, but not an oauth_client_id!"
                        )
                    )

                result["token"] = token

            elif self.authenticator == "jwt":
                # If authenticator is 'jwt', then the 'token' value should be used
                # unmodified. We expose this as 'jwt' in the profile, but the value
                # passed into the snowflake.connect method should still be 'oauth'
                result["token"] = self.token
                result["authenticator"] = "oauth"

            elif self.authenticator == "programmatic_access_token":
                # Snowflake Programmatic Access Tokens (PATs) are passed directly
                # to the connector via the `token` field. The connector handles
                # PAT auth natively since snowflake-connector-python v3.12.0.
                result["token"] = self.token

            elif self.authenticator.lower() == "workload_identity":
                result["authenticator"] = "WORKLOAD_IDENTITY"

                if (
                    not self.workload_identity_provider
                    or self.workload_identity_provider.upper()
                    not in ACCEPTED_WORKLOAD_IDENTITY_PROVIDERS
                ):

                    raise DbtConfigError(
                        "workload_identity_provider must be set to one of the following values if authenticator='workload_identity'!:\n"
                        f"{', '.join(ACCEPTED_WORKLOAD_IDENTITY_PROVIDERS)}\n\n"
                        f"Provided workload_identity_provider was '{self.workload_identity_provider}'"
                    )

                result["workload_identity_provider"] = self.workload_identity_provider

                if self.token:
                    result["token"] = self.token

                if self.workload_identity_entra_resource:
                    if self.workload_identity_provider.upper() != "AZURE":
                        raise DbtConfigError(
                            "workload_identity_entra_resource can only be set if workload_identity_provider is Azure"
                        )

                    result["workload_identity_entra_resource"] = (
                        self.workload_identity_entra_resource
                    )

            # enable id token cache for linux
            result["client_store_temporary_credential"] = True
            # enable mfa token cache for linux; 5.x folds it into the option above and
            # warns that it is deprecated
            if _connector_major_version() < 5:
                result["client_request_mfa_token"] = True
        # `reuse_connections` is not passed: it is dbt's own pooling switch (see
        # `SnowflakeConnectionManager.release`), not a connector option. Connector 5.x
        # warns about unknown options, and rejects them outright when they are None.
        result["private_key"] = self._get_private_key()
        return result

    def _get_access_token(self) -> str:
        if self.authenticator != "oauth":
            raise DbtInternalError("Can only get access tokens for oauth")
        missing = any(
            x is None for x in (self.oauth_client_id, self.oauth_client_secret, self.token)
        )
        if missing:
            raise DbtInternalError(
                "need a client ID a client secret, and a refresh token to get " "an access token"
            )

        # should the full url be a config item?
        token_url = _TOKEN_REQUEST_URL.format(self.account)
        # I think this is only used to redirect on success, which we ignore
        # (it does not have to match the integration's settings in snowflake)
        redirect_uri = "http://localhost:9999"
        data = {
            "grant_type": "refresh_token",
            "refresh_token": self.token,
            "redirect_uri": redirect_uri,
        }

        auth = base64.b64encode(
            f"{self.oauth_client_id}:{self.oauth_client_secret}".encode("ascii")
        ).decode("ascii")
        headers = {
            "Authorization": f"Basic {auth}",
            "Content-type": "application/x-www-form-urlencoded;charset=utf-8",
        }

        result_json = None
        max_iter = 20
        # Attempt to obtain JSON for 1 second before throwing an error
        for i in range(max_iter):
            result = requests.post(token_url, headers=headers, data=data)
            try:
                result_json = result.json()
                break
            except ValueError as e:
                message = result.text
                logger.debug(
                    f"Got a non-json response ({result.status_code}): \
                              {e}, message: {message}"
                )
                sleep(0.05)

        if result_json is None:
            raise DbtDatabaseError(
                f"""Did not receive valid json with access_token.
                                        Showing json response: {result_json}"""
            )
        elif "access_token" not in result_json:
            raise FailedToConnectError(
                "This error occurs when authentication has expired. "
                "Please reauth with your auth provider."
            )
        return result_json["access_token"]

    def _get_private_key(self) -> Optional[bytes]:
        """Get Snowflake private key by path, from a Base64 encoded DER bytestring or None."""
        if self.private_key and self.private_key_path:
            raise DbtConfigError("Cannot specify both `private_key`  and `private_key_path`")
        elif self.private_key:
            private_key = private_key_from_string(self.private_key, self.private_key_passphrase)
        elif self.private_key_path:
            private_key = private_key_from_file(self.private_key_path, self.private_key_passphrase)
        else:
            return None
        return snowflake_private_key(private_key)


class SnowflakeConnectionManager(SQLConnectionManager):
    TYPE = "snowflake"

    @contextmanager
    def exception_handler(self, sql):
        try:
            yield
        except snowflake.connector.errors.ProgrammingError as e:
            msg = str(e)

            # A class of Snowflake errors -- such as a failure from attempting to merge
            # duplicate rows -- includes row values in the error message, i.e.
            # [12345, "col_a_value", "col_b_value", etc...]. We don't want to log potentially
            # sensitive user data.
            for regex_pattern, replacement_message in ERROR_REDACTION_PATTERNS.items():
                msg = re.sub(regex_pattern, replacement_message, msg)

            logger.debug("Snowflake query id: {}".format(e.sfqid))
            logger.debug("Snowflake error: {}".format(msg))

            if "Empty SQL statement" in msg:
                logger.debug("got empty sql statement, moving on")
            elif "This session does not have a current database" in msg:
                raise FailedToConnectError(
                    (
                        "{}\n\nThis error sometimes occurs when invalid "
                        "credentials are provided, or when your default role "
                        "does not have access to use the specified database. "
                        "Please double check your profile and try again."
                    ).format(msg)
                )
            elif _is_unexpected_existing_relation_error(msg, sql):
                raise DbtDatabaseError("{}\n\n{}".format(msg, UNEXPECTED_EXISTING_RELATION_HINT))
            elif (create_or_alter_hint := _create_or_alter_hint(msg, sql)) is not None:
                raise DbtDatabaseError("{}\n\n{}".format(msg, create_or_alter_hint))
            else:
                raise DbtDatabaseError(msg)
        except Exception as e:
            if isinstance(e, snowflake.connector.errors.Error):
                logger.debug("Snowflake query id: {}".format(e.sfqid))

            logger.debug("Error running SQL: {}", sql)
            logger.debug("Rolling back transaction.")
            self.rollback_if_open()
            if isinstance(e, DbtRuntimeError):
                # during a sql query, an internal to dbt exception was raised.
                # this sounds a lot like a signal handler and probably has
                # useful information, so raise it without modification.
                raise
            raise DbtRuntimeError(str(e)) from e

    @classmethod
    def open(cls, connection):
        if connection.state == "open":
            logger.debug("Connection is already open, skipping open.")
            return connection

        creds = connection.credentials
        timeout = creds.connect_timeout

        def connect():
            session_parameters = {}

            if creds.query_tag:
                session_parameters.update({"QUERY_TAG": creds.query_tag})

            if creds.s3_stage_vpce_dns_name:
                session_parameters.update({"S3_STAGE_VPCE_DNS_NAME": creds.s3_stage_vpce_dns_name})
            handle = None

            # In replay mode, we won't connect to a real database at all, while
            # in record and diff modes we do, but insert an intermediate handle
            # object which monitors native connection activity.
            rec_mode = get_record_mode_from_env()
            handle = None
            if rec_mode != RecorderMode.REPLAY:
                handle = snowflake.connector.connect(
                    database=creds.database,
                    schema=creds.schema,
                    warehouse=creds.warehouse,
                    role=creds.role,
                    autocommit=True,
                    client_session_keep_alive=creds.client_session_keep_alive,
                    application="dbt",
                    platform_detection_timeout_seconds=creds.platform_detection_timeout_seconds,
                    session_parameters=session_parameters,
                    **creds.account_args(),
                    **creds.revocation_check_args(),
                    **creds.logout_args(),
                    **creds.retry_args(),
                    **creds.auth_args(),
                )

            if rec_mode is not None:
                # If using the record/replay mechanism, regardless of mode, we
                # use a wrapper.
                handle = SnowflakeRecordReplayHandle(handle, connection)

            return handle

        def exponential_backoff(attempt: int):
            return attempt * attempt

        return cls.retry_connection(
            connection,
            connect=connect,
            logger=logger,
            retry_limit=creds.connect_retries,
            retry_timeout=timeout if timeout is not None else exponential_backoff,
            retryable_exceptions=creds.connect_retryable_exceptions(),
        )

    def cancel(self, connection):
        handle = connection.handle
        sid = handle.session_id

        connection_name = connection.name

        sql = "select system$cancel_all_queries({})".format(sid)

        logger.debug("Cancelling query '{}' ({})".format(connection_name, sid))

        _, cursor = self.add_query(sql)
        res = cursor.fetchone()

        logger.debug("Cancel query '{}': {}".format(connection_name, res))

    @classmethod
    def get_response(cls, cursor) -> SnowflakeAdapterResponse:
        code = cursor.sqlstate

        if code is None:
            code = "SUCCESS"
        query_id = str(cursor.sfqid) if cursor.sfqid is not None else None

        # Extract DML stats from cursor.stats if available (snowflake-connector-python >= 4.2.0)
        rows_inserted = None
        rows_deleted = None
        rows_updated = None
        rows_duplicates = None
        if hasattr(cursor, "stats") and cursor.stats is not None:
            stats = cursor.stats
            rows_inserted = getattr(stats, "num_rows_inserted", None)
            rows_deleted = getattr(stats, "num_rows_deleted", None)
            rows_updated = getattr(stats, "num_rows_updated", None)
            rows_duplicates = getattr(stats, "num_dml_duplicates", None)

        # For CTAS and similar operations, rowcount is typically 1 (the success message row)
        # even when many rows are inserted. Use rows_inserted from stats for accurate reporting.
        rows_affected = cursor.rowcount
        if rows_inserted is not None and rows_inserted > 0:
            rows_affected = rows_inserted

        return SnowflakeAdapterResponse(
            _message="{} {}".format(code, rows_affected),
            rows_affected=rows_affected,
            code=code,
            query_id=query_id,
            rows_inserted=rows_inserted,
            rows_deleted=rows_deleted,
            rows_updated=rows_updated,
            rows_duplicates=rows_duplicates,
        )

    # disable transactional logic by default on Snowflake
    # except for DML statements where explicitly defined
    def add_begin_query(self, *args, **kwargs):
        pass

    def add_commit_query(self, *args, **kwargs):
        pass

    def begin(self):
        pass

    def commit(self):
        pass

    def clear_transaction(self):
        pass

    @classmethod
    def _split_queries(cls, sql):
        "Splits sql statements at semicolons into discrete queries"

        sql_s = str(sql)
        sql_buf = StringIO(sql_s)
        split_query = snowflake.connector.util_text.split_statements(sql_buf)
        return [part[0] for part in split_query]

    @staticmethod
    def _fix_rows(rows: Iterable[Iterable]) -> Iterable[Iterable]:
        # See note in process_results().
        for row in rows:
            fixed_row = []
            for col in row:
                if isinstance(col, datetime.datetime) and col.tzinfo:
                    offset = col.utcoffset()
                    assert offset is not None
                    offset_seconds = offset.total_seconds()
                    new_timezone = pytz.FixedOffset(int(offset_seconds // 60))
                    col = col.astimezone(tz=new_timezone)
                fixed_row.append(col)

            yield fixed_row

    @classmethod
    def process_results(cls, column_names, rows):
        # Override for Snowflake. The datetime objects returned by
        # snowflake-connector-python are not pickleable, so we need
        # to replace them with sane timezones.
        return super().process_results(column_names, cls._fix_rows(rows))

    @classmethod
    def get_result_from_cursor(cls, cursor: Any, limit: Optional[int]) -> "agate.Table":
        try:
            return super().get_result_from_cursor(cursor, limit)
        except Exception as e:
            sfqid = getattr(cursor, "sfqid", None)
            if not sfqid or _CHUNK_DOWNLOAD_COMMUNICATION_ERROR not in str(e):
                raise
            # The query succeeded; only downloading its result failed. query_result() loads the
            # stored result onto the cursor again, without re-running the query. Try once.
            logger.debug(f"Downloading the result of query {sfqid} failed, fetching it again: {e}")
            cursor.query_result(sfqid)
            return super().get_result_from_cursor(cursor, limit)

    def execute(
        self, sql: str, auto_begin: bool = False, fetch: bool = False, limit: Optional[int] = None
    ) -> Tuple[AdapterResponse, "agate.Table"]:
        # don't apply the query comment here
        # it will be applied after ';' queries are split
        from dbt_common.clients.agate_helper import empty_table

        _, cursor = self.add_query(sql, auto_begin)
        response = self.get_response(cursor)
        if fetch:
            table = self.get_result_from_cursor(cursor, limit)
        else:
            table = empty_table()
        return response, table

    def add_select_query(self, sql: str) -> Tuple[Connection, Any]:
        # don't apply the query comment here either
        # add_query splits the sql at ';' and add_standard_query applies the comment
        # to each resulting statement, so applying it here as well would add it twice
        # https://github.com/dbt-labs/dbt-adapters/issues/688
        return self.add_query(sql, auto_begin=False)

    def add_standard_query(self, sql: str, **kwargs) -> Tuple[Connection, Any]:
        # This is the happy path for a single query. Snowflake has a few odd behaviors that
        # require preprocessing within the 'add_query' method below.
        return super().add_query(self._add_query_comment(sql), **kwargs)

    def add_query(
        self,
        sql: str,
        auto_begin: bool = True,
        bindings: Optional[Any] = None,
        abridge_sql_log: bool = False,
        *args,
        **kwargs,
    ) -> Tuple[Connection, Any]:
        if bindings:
            # The snowflake connector is stricter than, e.g., psycopg2 -
            # which allows any iterable thing to be passed as a binding.
            # Decimals (e.g. agate seed values) are bound as strings; see _decimal_binding_to_str.
            bindings = tuple(_decimal_binding_to_str(b) for b in bindings)

        stripped_queries = self._stripped_queries(sql)

        if set(query.lower() for query in stripped_queries).issubset({"begin;", "commit;"}):
            connection, cursor = self._add_begin_commit_only_queries(
                stripped_queries,
                auto_begin=auto_begin,
                bindings=bindings,
                abridge_sql_log=abridge_sql_log,
            )
        else:
            connection, cursor = self._add_standard_queries(
                stripped_queries,
                auto_begin=auto_begin,
                bindings=bindings,
                abridge_sql_log=abridge_sql_log,
            )

        if cursor is None:
            self._raise_cursor_not_found_error(sql)

        return connection, cursor

    def set_query_header(self, query_header_context: Dict[str, Any]) -> None:
        self.query_header = SnowflakeMacroQueryStringSetter(self.profile, query_header_context)

    def _stripped_queries(self, sql: str) -> List[str]:
        def strip_query(query):
            """
            hack -- after the last ';', remove comments and don't run
            empty queries. this avoids using exceptions as flow control,
            and also allows us to return the status of the last cursor
            """
            without_comments_re = re.compile(
                r"(\".*?\"|\'.*?\')|(/\*.*?\*/|--[^\r\n]*$)", re.MULTILINE
            )
            return re.sub(without_comments_re, "", query).strip()

        return [query for query in self._split_queries(sql) if strip_query(query) != ""]

    def _add_begin_commit_only_queries(
        self, queries: List[str], **kwargs
    ) -> Tuple[Connection, Any]:
        # if all we get is `begin;` and/or `commit;`
        # raise a warning, then run as standard queries to avoid an error downstream
        message = (
            "Explicit transactional logic should be used only to wrap "
            "DML logic (MERGE, DELETE, UPDATE, etc). The keywords BEGIN; and COMMIT; should "
            "be placed directly before and after your DML statement, rather than in separate "
            "statement calls or run_query() macros."
        )
        logger.warning(line_wrap_message(warning_tag(message)))

        for query in queries:
            connection, cursor = self.add_standard_query(query, **kwargs)
        return connection, cursor

    def _add_standard_queries(self, queries: List[str], **kwargs) -> Tuple[Connection, Any]:
        for query in queries:
            # Even though we turn off transactions by default for Snowflake,
            # the user/macro has passed them *explicitly*, probably to wrap a DML statement
            # This also has the effect of ignoring "commit" in the RunResult for this model
            # https://github.com/dbt-labs/dbt-snowflake/issues/147
            if query.lower() == "begin;":
                super().add_begin_query()
            elif query.lower() == "commit;":
                super().add_commit_query()
            else:
                # This adds a query comment to *every* statement
                # https://github.com/dbt-labs/dbt-snowflake/issues/140
                connection, cursor = self.add_standard_query(query, **kwargs)
        return connection, cursor

    def _raise_cursor_not_found_error(self, sql: str):
        conn = self.get_thread_connection()
        try:
            conn_name = conn.name
        except AttributeError:
            conn_name = None

        raise DbtRuntimeError(
            f"""Tried to run an empty query on model '{conn_name or "<None>"}'. If you are """
            f"""conditionally running\nsql, e.g. in a model hook, make """
            f"""sure your `else` clause contains valid sql!\n\n"""
            f"""Provided SQL:\n{sql}"""
        )

    def release(self):
        """Reuse connections by deferring release until adapter context manager in core
        resets adapters. This cleanup_all happens before Python teardown. Idle connections
        incur no costs while waiting in the connection pool."""
        if self.profile.credentials.reuse_connections:
            return
        super().release()

    @classmethod
    def data_type_code_to_name(cls, type_code: Union[int, str]) -> str:
        assert isinstance(type_code, int)
        return snowflake.connector.constants.FIELD_ID_TO_NAME[type_code]
