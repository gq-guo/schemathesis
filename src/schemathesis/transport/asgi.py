from __future__ import annotations

import asyncio
import inspect
import threading
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from schemathesis.core.transport import Response
from schemathesis.generation.case import Case
from schemathesis.transport.requests import REQUESTS_TRANSPORT, RequestsTransport

if TYPE_CHECKING:
    import httpx


def _run_coroutine_sync(factory: Callable[[], Awaitable[Any]]) -> Any:
    """Run an async coroutine from sync context.

    This is necessary for ASGI transport integration, because ``httpx`` exposes
    an ASGI transport only via the async client.
    """

    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None

    if loop is None:
        return asyncio.run(factory())

    result: dict[str, Any] = {}
    error: dict[str, Exception] = {}

    def _run() -> None:
        try:
            result["value"] = asyncio.run(factory())
        except Exception as exc:  # noqa: BLE001
            error["exc"] = exc

    thread = threading.Thread(target=_run)
    thread.start()
    thread.join()

    if error:
        raise error["exc"]
    return result["value"]


def request_asgi(app: Any, method: str, url: str, *, base_url: str | None = None, **kwargs: Any):
    import httpx

    async def _request() -> httpx.Response:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url=base_url or "http://localhost",
            follow_redirects=kwargs.pop("follow_redirects", False),
            timeout=kwargs.pop("timeout", None),
            verify=kwargs.pop("verify", True),
            cert=kwargs.pop("cert", None),
        ) as client:
            return await client.request(method, url, **kwargs)

    return _run_coroutine_sync(_request)


class ASGITransport(RequestsTransport):
    def send(self, case: Case, *, session: "httpx.Client" | Any | None = None, **kwargs: Any) -> Response:
        from schemathesis.transport.prepare import normalize_base_url

        if kwargs.get("base_url") is None:
            kwargs["base_url"] = normalize_base_url(case.operation.base_url)
        app = kwargs.pop("app", case.operation.app)

        config = case.operation.schema.config
        max_redirects = config.max_redirects_for(operation=case.operation)
        verify = config.tls_verify_for(operation=case.operation)
        timeout = config.request_timeout_for(operation=case.operation)
        cert = config.request_cert_for(operation=case.operation)
        verify = kwargs.pop("verify", verify)
        if verify is None:
            verify = True

        data = self.serialize_case(case, **kwargs)
        if data.get("follow_redirects") is None:
            data["follow_redirects"] = max_redirects is not None and max_redirects > 0
        if timeout is not None:
            data.setdefault("timeout", timeout)
        if cert is not None:
            data.setdefault("cert", cert)
        data.setdefault("verify", verify)

        if session is None:
            response = request_asgi(app, data.pop("method"), data.pop("url"), **data)
        else:
            method = data.pop("method")
            url = data.pop("url")
            response_or_awaitable = session.request(method=method, url=url, **data)
            if inspect.isawaitable(response_or_awaitable):
                response = _run_coroutine_sync(lambda: response_or_awaitable)
            else:
                response = response_or_awaitable

        response_ = Response.from_httpx(response, verify=bool(verify))
        response_._override = case._override
        return response_


ASGI_TRANSPORT = ASGITransport()
ASGI_TRANSPORT._copy_serializers_from(REQUESTS_TRANSPORT)
