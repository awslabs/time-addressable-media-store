from enum import StrEnum
from typing import Optional

from pydantic import Field, RootModel, constr
from schema import (
    Flowsegmentpost,
    GetUrl,
    Objectsinstancespost,
    Objectsinstancespost1,
    Objectsinstancespost2,
    Webhookget,
    Webhookpost,
    Webhookput,
)


class Webhookfull(Webhookget):
    api_key_value: Optional[str] = Field(
        None, description="The value that the HTTP header 'api_key_name' will be set to"
    )


class SourcesSortBy(StrEnum):
    """Parameter to sort Sources by."""

    created = "created"
    updated = "updated"
    label = "label"


class FlowsSortBy(StrEnum):
    """Parameter to sort Flows by."""

    created = "created"
    metadata_updated = "metadata_updated"
    label = "label"


class DeleteRequestsSortBy(StrEnum):
    """Parameter to sort Flow Delete Requests by."""

    created = "created"
    expiry = "expiry"


# Proposed additions to the TAMS specification.
#
# The spec types the fields below as plain strings, although it defines them
# as URLs and HTTP header values. Httpurl and Httpheadervalue are what
# datamodel-codegen generates from `httpurl` and `httpheadervalue` schemas
# that use `pattern`, and the Validated* models are the generated models with
# those fields referencing them. Once the spec includes these schemas, delete
# this section and use the models from schema.py instead.
#
# `format: uri` is deliberately not used: datamodel-codegen turns it into
# pydantic's AnyUrl and drops the pattern, and AnyUrl accepts any scheme and
# rewrites the value.

HTTP_URL_PATTERN = (
    r"^[Hh][Tt][Tt][Pp][Ss]?://([^\x00-\x20\x7F/?#@]*@)?"
    r"([^\x00-\x20\x7F/?#@:\[\]]+|\[[0-9A-Fa-f:.]+\])(:[0-9]*)?"
    r"([/?#][^\x00-\x20\x7F]*)?$"
)
HTTP_HEADER_VALUE_PATTERN = (
    r"^([\x21-\x7E\x80-\xFF]([\t\x20-\x7E\x80-\xFF]*[\x21-\x7E\x80-\xFF])?)?$"
)


class Httpurl(RootModel[constr(pattern=HTTP_URL_PATTERN)]):
    root: constr(pattern=HTTP_URL_PATTERN) = Field(
        ...,
        description="An absolute `http` or `https` URL with a host. It MUST NOT contain whitespace or control characters.",
        title="HTTP URL",
    )


class Httpheadervalue(RootModel[constr(pattern=HTTP_HEADER_VALUE_PATTERN)]):
    root: constr(pattern=HTTP_HEADER_VALUE_PATTERN) = Field(
        ...,
        description="A valid HTTP header field value (RFC 9110 section 5.5). It MUST NOT contain control characters other than horizontal tab, or begin or end with whitespace.",
        title="HTTP Header Value",
    )


class ValidatedGetUrl(GetUrl):
    url: Httpurl = Field(..., description=GetUrl.model_fields["url"].description)


class ValidatedFlowsegmentpost(Flowsegmentpost):
    get_urls: list[ValidatedGetUrl] | None = Field(
        None, description=Flowsegmentpost.model_fields["get_urls"].description
    )


class ValidatedObjectsinstancespost2(Objectsinstancespost2):
    url: Httpurl = Field(
        ..., description=Objectsinstancespost2.model_fields["url"].description
    )


class ValidatedObjectsinstancespost(
    RootModel[Objectsinstancespost1 | ValidatedObjectsinstancespost2]
):
    root: Objectsinstancespost1 | ValidatedObjectsinstancespost2 = Field(
        ...,
        description=Objectsinstancespost.model_fields["root"].description,
        title=Objectsinstancespost.model_fields["root"].title,
    )


class ValidatedWebhookpost(Webhookpost):
    url: Httpurl = Field(..., description=Webhookpost.model_fields["url"].description)
    api_key_value: Httpheadervalue | None = Field(
        None, description=Webhookpost.model_fields["api_key_value"].description
    )


class ValidatedWebhookput(Webhookput):
    url: Httpurl = Field(..., description=Webhookput.model_fields["url"].description)
    api_key_value: Httpheadervalue | None = Field(
        None, description=Webhookput.model_fields["api_key_value"].description
    )
