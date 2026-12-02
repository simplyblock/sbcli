from typing import Annotated, Any

from pydantic import AfterValidator, BeforeValidator, Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, EnvSettingsSource, SettingsConfigDict


def _parse_str_list(v: Any) -> list[str]:
    if isinstance(v, str):
        return [item.strip() for item in v.split(',') if item.strip()]
    return v


def _parse_secret_str_list(v: Any) -> list[SecretStr]:
    if isinstance(v, str):
        return [SecretStr(item.strip()) for item in v.split(',') if item.strip()]
    return v


def _check_api_versions(v: set[int]) -> set[int]:
    if unknown := v - {1, 2}:
        raise ValueError(
            f"SB_API_VERSIONS contains unknown versions: {sorted(unknown)}. Valid versions are: 1, 2."
        )
    return v


def _parse_int_list(v: Any) -> list[int]:
    """Parse a comma-separated string or a bare integer into a list of ints.

    Handles the case where ``_CommaSupportedEnvSource`` already applied
    ``json.loads`` and returned a Python int (e.g. ``SB_API_VERSIONS=2``
    becomes the integer ``2`` after JSON parsing).
    """
    if isinstance(v, str):
        return [int(item.strip()) for item in v.split(',') if item.strip()]
    if isinstance(v, int):
        return [v]
    return v


class _CommaSupportedEnvSource(EnvSettingsSource):
    """Env source that falls back to the raw string for list fields when the
    value is not valid JSON, allowing comma-separated env-var values."""

    def decode_complex_value(self, field_name: str, field: Any, value: Any) -> Any:
        try:
            return super().decode_complex_value(field_name, field, value)
        except Exception:
            return value


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="sb_", case_sensitive=False)

    api_versions: Annotated[
        set[int],
        Field(
            description=(
                "API versions to enable. "
                "Comma-separated list of version numbers (e.g. '1,2'). "
                "Valid versions are 1 and 2. Defaults to all versions."
            )
        ),
        BeforeValidator(_parse_int_list),
        AfterValidator(_check_api_versions),
    ] = {1, 2}
    enable_cluster_secret_auth: bool = True
    k8s_admin_service_accounts: Annotated[
        list[str],
        Field(
            description=(
                "Kubernetes service accounts granted full admin access to the API. "
                "Comma-separated list of fully-qualified names "
                "(e.g. 'system:serviceaccount:default:my-operator'). "
            )
        ),
        BeforeValidator(_parse_str_list),
    ] = []
    k8s_metrics_service_accounts: Annotated[
        list[str],
        Field(
            description=(
                "Kubernetes service accounts granted read access to the metrics endpoint, "
                "and nothing else. "
                "Comma-separated list of fully-qualified names "
                "(e.g. 'system:serviceaccount:monitoring:prometheus'). "
                "Admin service accounts hold this access implicitly."
            )
        ),
        BeforeValidator(_parse_str_list),
    ] = []
    admin_tokens: Annotated[
        list[SecretStr],
        Field(
            description=(
                "Static bearer tokens granted full admin access to the API, equivalent to "
                "an admin service account. Comma-separated list. For callers that cannot "
                "present a Kubernetes-issued token to this cluster's own TokenReview "
                "endpoint, such as a remote operator managing this cluster across a "
                "cluster boundary."
            )
        ),
        BeforeValidator(_parse_secret_str_list),
    ] = []

    operation_wait_seconds: Annotated[
        float,
        Field(
            ge=0,
            description=(
                "How long a stopping API waits for the operations it is running on its own "
                "threads: a storage node's shutdown or restart, a cluster's start, shutdown, "
                "activation or expansion. The pod's termination grace period has to cover it."
            ),
        ),
    ] = 270
    connection_drain_seconds: Annotated[
        int,
        Field(
            ge=1,
            description=(
                "How long a stopping API waits for its open requests before it cancels them. "
                "The wait for the operations (operation_wait_seconds) starts when this is over, "
                "so the pod's termination grace period has to cover both."
            ),
        ),
    ] = 10

    @model_validator(mode="after")
    def validate_cluster_secret_auth(self) -> "Settings":
        if not self.enable_cluster_secret_auth and 1 in self.api_versions:
            raise ValueError(
                "SB_ENABLE_CLUSTER_SECRET_AUTH=false requires API v1 to be disabled."
            )
        return self

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: Any,
        env_settings: Any,
        dotenv_settings: Any,
        file_secret_settings: Any,
    ) -> tuple[Any, ...]:
        return (
            init_settings,
            _CommaSupportedEnvSource(settings_cls),
            dotenv_settings,
            file_secret_settings,
        )
