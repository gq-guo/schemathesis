from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

from schemathesis.core import NotSet
from schemathesis.core.parameters import RAW_QUERY_STRING_KEY, RawQueryString
from schemathesis.core.rate_limit import ratelimit
from schemathesis.core.transforms import merge_at
from schemathesis.core.transport import DEFAULT_RESPONSE_TIMEOUT, Response
from schemathesis.generation.case import Case
from schemathesis.generation.overrides import Override
from schemathesis.transport import BaseTransport, SerializationContext
from schemathesis.transport.prepare import (
    get_exclude_headers,
    normalize_base_url,
    prepare_body,
    prepare_headers,
    prepare_path,
)
from schemathesis.transport.requests import _merge_query_components
from schemathesis.transport.serialization import serialize_binary, serialize_json, serialize_xml, serialize_yaml

if TYPE_CHECKING:
    import httpx


def request_wsgi(app: Any, method: str, path: str, **kwargs: Any):
    import httpx

    timeout = kwargs.pop("timeout", DEFAULT_RESPONSE_TIMEOUT)
    follow_redirects = kwargs.pop("follow_redirects", False)
    base_url = kwargs.pop("base_url", "http://localhost")
    verify = kwargs.pop("verify", False)
    if verify is None:
        verify = True

    with httpx.Client(
        transport=httpx.WSGITransport(app=app),
        base_url=base_url,
        follow_redirects=follow_redirects,
        timeout=timeout,
        verify=verify,
    ) as client:
        return client.request(method, path, **kwargs)


class WSGITransport(BaseTransport["httpx.Client"]):
    def serialize_case(self, case: Case, **kwargs: Any) -> dict[str, Any]:
        headers = kwargs.get("headers")
        params_override = kwargs.get("params")

        final_headers = prepare_headers(case, headers)

        media_type = case.media_type

        # Set content type for payload
        if media_type and not isinstance(case.body, NotSet):
            final_headers["Content-Type"] = media_type

        extra: dict[str, Any]
        # Handle serialization
        if not isinstance(case.body, NotSet) and media_type is not None:
            serializer = self._get_serializer(media_type)
            context = SerializationContext(case=case)
            extra = serializer(context, prepare_body(case))
        else:
            extra = {}

        query_string: dict[str, Any] | str | None = case.query
        if isinstance(query_string, dict):
            query_string = dict(query_string)
            marker_value = query_string.get(RAW_QUERY_STRING_KEY)
            if isinstance(marker_value, RawQueryString):
                raw_query = str(query_string.pop(RAW_QUERY_STRING_KEY))
                query_string = _merge_query_components(raw_query, query_string)

        data = {
            "method": case.method,
            "path": case.operation.schema.get_full_path(prepare_path(case.path, case.path_parameters)),
            # Convert to regular dict for compatibility
            "headers": dict(final_headers),
            "query_string": query_string,
            **extra,
        }

        if params_override is not None:
            if isinstance(data.get("query_string"), str) or isinstance(params_override, str):
                data["query_string"] = _merge_query_components(data.get("query_string"), params_override)
            else:
                merge_at(data, "query_string", params_override)

        return data

    def send(
        self,
        case: Case,
        *,
        session: httpx.Client | None = None,
        **kwargs: Any,
    ) -> Response:
        import httpx

        headers = kwargs.pop("headers", None)
        params = kwargs.pop("params", None)
        cookies = kwargs.pop("cookies", None)
        application = kwargs.pop("app")
        base_url = kwargs.pop("base_url", normalize_base_url(case.operation.base_url))

        data = self.serialize_case(case, headers=headers, params=params)
        data.update({key: value for key, value in kwargs.items() if key not in data})

        excluded_headers = get_exclude_headers(case)
        for name in excluded_headers:
            data["headers"].pop(name, None)

        merged_cookies = {**(case.cookies or {}), **(cookies or {})}
        if merged_cookies:
            data["cookies"] = merged_cookies

        config = case.operation.schema.config
        max_redirects = config.max_redirects_for(operation=case.operation)
        timeout = config.request_timeout_for(operation=case.operation)
        if max_redirects is not None:
            data.setdefault("follow_redirects", max_redirects > 0)
        else:
            data.setdefault("follow_redirects", False)
        if timeout is not None:
            data.setdefault("timeout", timeout)

        method = data.pop("method")
        path = data.pop("path")
        query_string = data.pop("query_string", None)
        if query_string is not None:
            data["params"] = query_string

        verify = data.get("verify", False)
        if verify is None:
            verify = True
        close_session = session is None
        if session is None:
            follow_redirects = data.pop("follow_redirects", False)
            timeout = data.pop("timeout", DEFAULT_RESPONSE_TIMEOUT)
            verify = data.pop("verify", verify)
            session = request_client(
                application,
                base_url=base_url,
                follow_redirects=follow_redirects,
                timeout=timeout,
                verify=verify,
            )
            close_session = True

        rate_limit = config.rate_limit_for(operation=case.operation)
        try:
            with ratelimit(rate_limit, config.base_url):
                start = time.monotonic()
                response = session.request(method, path, **data)
                elapsed = time.monotonic() - start
        finally:
            if close_session:
                session.close()

        response_ = Response.from_httpx(response, verify=bool(verify))
        response_.elapsed = elapsed
        response_._override = Override(
            query=params or {},
            headers=headers or {},
            cookies=cookies or {},
            path_parameters={},
            body={},
        )
        return response_


def request_client(
    app: Any,
    *,
    base_url: str = "http://localhost",
    follow_redirects: bool = False,
    timeout: float | Any = DEFAULT_RESPONSE_TIMEOUT,
    verify: bool = True,
) -> httpx.Client:
    import httpx

    return httpx.Client(
        transport=httpx.WSGITransport(app=app),
        base_url=base_url,
        follow_redirects=follow_redirects,
        timeout=timeout,
        verify=verify,
    )


WSGI_TRANSPORT = WSGITransport()


@WSGI_TRANSPORT.serializer("application/json", "text/json")
def json_serializer(ctx: SerializationContext, value: Any) -> dict[str, Any]:
    return serialize_json(value)


@WSGI_TRANSPORT.serializer(
    "text/yaml", "text/x-yaml", "text/vnd.yaml", "text/yml", "application/yaml", "application/x-yaml"
)
def yaml_serializer(ctx: SerializationContext, value: Any) -> dict[str, Any]:
    return serialize_yaml(value)


@WSGI_TRANSPORT.serializer("multipart/form-data", "multipart/mixed")
def multipart_serializer(ctx: SerializationContext, value: Any) -> dict[str, Any]:
    return {"data": value}


@WSGI_TRANSPORT.serializer("application/xml", "text/xml")
def xml_serializer(ctx: SerializationContext, value: Any) -> dict[str, Any]:
    return serialize_xml(ctx.case, value)


@WSGI_TRANSPORT.serializer("application/x-www-form-urlencoded")
def urlencoded_serializer(ctx: SerializationContext, value: Any) -> dict[str, Any]:
    return {"data": value}


@WSGI_TRANSPORT.serializer("text/plain")
def text_serializer(ctx: SerializationContext, value: Any) -> dict[str, Any]:
    if isinstance(value, bytes):
        return {"data": value}
    return {"data": str(value)}


@WSGI_TRANSPORT.serializer("application/octet-stream")
def binary_serializer(ctx: SerializationContext, value: Any) -> dict[str, Any]:
    return {"data": serialize_binary(value)}
