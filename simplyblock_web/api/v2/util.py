from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Annotated, Any, Literal
from urllib.parse import urlparse
from uuid import UUID

from fastapi import HTTPException, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import AfterValidator, BaseModel, BeforeValidator, Field

from simplyblock_core import utils as core_utils
from simplyblock_core.controllers.backup import controller as backup_controller
from simplyblock_core.exceptions import (
    LeaderSiteError,
    StretchedControlPlaneRequiredError,
)

Unsigned = Annotated[int, Field(ge=0)]
OptionalUnsigned = Annotated[int | None, Field(ge=0)]
Size = Annotated[Unsigned, BeforeValidator(core_utils.parse_size)]
Percent = Annotated[int, Field(ge=0, le=100)]
Port = Annotated[int, Field(ge=0, lt=65536)]
# Records spell an unset reference as an empty string rather than omitting it.
OptionalUUID = Annotated[UUID | None, BeforeValidator(lambda value: value or None)]
# Records spell an unassigned slot in the cluster map as -1 rather than omitting it.
OptionalIndex = Annotated[
    Unsigned | None,
    BeforeValidator(lambda value: None if isinstance(value, int) and value < 0 else value),
]

#: Re-exported rather than redefined: the manifest in the core layer needs the
#: same type, and one definition is what keeps the two from drifting. Here so
#: that API models find their scalar types in one place.
NQN = core_utils.NQN


def _validate_url_path(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError('Path must be a string')

    parsed = urlparse(value)
    for attribute in ['scheme', 'netloc', 'query', 'fragment']:
        if getattr(parsed, attribute):
            raise ValueError(f'{attribute} must not be set')

    return value

UrlPath = Annotated[str, _validate_url_path]


def _validate_snapshot_name(value: str) -> str:
    if backup_controller.is_reserved_snapshot_name(value):
        raise ValueError(backup_controller.RESERVED_SNAPSHOT_NAME_ERROR)
    return value

#: A user-supplied name that will become a `SnapShot.snap_name` -- directly
#: (creating a snapshot) or as a side effect (a clone's name is also the
#: snapshot `lvol_controller.clone_lvol` takes to produce it). Rejects a
#: reserved prefix at the request-validation layer rather than inside the
#: controller, which also creates snapshots under those same prefixes for
#: its own internal, trusted reasons.
SnapshotName = Annotated[str, AfterValidator(_validate_snapshot_name)]

CreationResponseFormat = Literal["empty", "full", "identifier"]
CreationResponseFormatParameter = Annotated[CreationResponseFormat, Query(alias="response-format")]


def creation_response(
    request: Request,
    response_format: CreationResponseFormat,
    entity_id: UUID,
    route_name: str,
    route_kwargs: dict[str, UUID | str],
    get_full: Callable[[UUID], BaseModel],
    extra_headers: dict[str, str] | None = None,
) -> Response:
    headers = {"Location": str(request.app.url_path_for(route_name, **route_kwargs))}
    if extra_headers:
        headers.update(extra_headers)

    if response_format == "empty":
        return Response(status_code=201, headers=headers)
    elif response_format == "identifier":
        return JSONResponse(content=str(entity_id), status_code=201, headers=headers)
    elif response_format == "full":
        return JSONResponse(content=jsonable_encoder(get_full(entity_id)), status_code=201, headers=headers)
    else:
        raise ValueError(f"Unknown response format: {response_format!r}")


SupersededParameter = Annotated[bool, Query(description=(
    'The caller says the volume or group was failed over elsewhere: fence it and stop '
    'its replication, with no demote cut'))]


def error_response(status_code: int, message: str, **extra: Any) -> HTTPException:
    """A refusal with a structured body: ``{"detail": {"message": ..., **extra}}``."""
    return HTTPException(status_code, {"message": message, **extra})


@contextmanager
def precondition_http_errors() -> Iterator[None]:
    """Answer the leader-site refusals of the controllers as HTTP 400 with
    ``detail.message``: a cluster without a stretched control plane, an empty
    leader site, or one the cluster does not have."""
    try:
        yield
    except (StretchedControlPlaneRequiredError, LeaderSiteError) as e:
        raise error_response(400, str(e)) from e
