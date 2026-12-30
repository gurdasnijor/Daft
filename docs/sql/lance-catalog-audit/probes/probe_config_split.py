"""Probe: S3 settings that Daft's IOConfig carries and the Lance path does not receive.

`LanceCatalog` turns the planning IOConfig into Lance storage options with
`daft.io.object_store_options.io_config_to_storage_options` (upstream Daft
code). That function copies nine S3Config fields. Daft's own S3 client, which
the checkpoint store uses, reads all of them. This prints the fields that do
not cross.

Makes no storage request. It shows which settings are dropped, not what
happens when one of them matters: real AWS credential chains (profiles, SSO,
instance roles, refreshed session tokens) cannot be exercised on the local
server and are unverified.
"""

from __future__ import annotations

import audit_lib as A

from daft.io import IOConfig, S3Config
from daft.io.object_store_options import io_config_to_storage_options

full = S3Config(
    region_name="us-east-1", endpoint_url=A.ENDPOINT, key_id="k", access_key="s", session_token="t",
    use_ssl=False, verify_ssl=False, connect_timeout_ms=1234, read_timeout_ms=2345, num_tries=7,
    retry_initial_backoff_ms=11, retry_mode="standard", max_connections=3, profile_name="audit",
    requester_pays=True, check_hostname_ssl=False, force_virtual_addressing=False,
)  # fmt: skip
passed = io_config_to_storage_options(IOConfig(s3=full), "s3://bucket/x") or {}
print(A.versions())
print(
    "storage options the Lance path receives:",
    {k: ("<set>" if "key" in k or "token" in k else v) for k, v in sorted(passed.items())},
)
fields = ["region_name", "endpoint_url", "key_id", "access_key", "session_token", "use_ssl", "verify_ssl", "connect_timeout_ms",
          "read_timeout_ms", "num_tries", "retry_initial_backoff_ms", "retry_mode", "max_connections", "profile_name",
          "requester_pays", "check_hostname_ssl", "credentials_provider", "expiry", "buffer_time", "anonymous", "force_virtual_addressing"]  # fmt: skip
crossing = {
    "region_name",
    "endpoint_url",
    "key_id",
    "access_key",
    "session_token",
    "use_ssl",
    "verify_ssl",
    "connect_timeout_ms",
    "anonymous",
    "force_virtual_addressing",
}
print("S3Config fields with no Lance storage option:", [f for f in fields if f not in crossing])
