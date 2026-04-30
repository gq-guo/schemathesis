from __future__ import annotations

import http.client
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, NoReturn

from schemathesis.core.errors import LoaderError, LoaderErrorKind, get_request_error_extras, get_request_error_message
from schemathesis.core.transport import DEFAULT_RESPONSE_TIMEOUT, USER_AGENT

if TYPE_CHECKING:
    import httpx
    import requests


def _extract_request_url(exc: BaseException) -> str | None:
    request = getattr(exc, "request", None)
    if request is None:
        return None
    request_url = getattr(request, "url", None)
    if request_url is None:
        return None
    return str(request_url)


def _extract_request_message(exc: BaseException) -> str:
    try:
        import requests

        if isinstance(exc, requests.RequestException):
            return get_request_error_message(exc)
    except Exception:
        pass
    return str(exc)


def _extract_request_extras(exc: BaseException) -> list[str]:
    try:
        import requests

        if isinstance(exc, requests.RequestException):
            return get_request_error_extras(exc)
    except Exception:
        pass
    return []


def _looks_like_ssl_error(exc: BaseException) -> bool:
    return "certificate" in str(exc).lower()


def _get_request_error_kind(exc: BaseException) -> LoaderErrorKind:
    try:
        import requests

        if isinstance(exc, requests.exceptions.SSLError):
            return LoaderErrorKind.CONNECTION_SSL
        if isinstance(exc, requests.exceptions.ConnectionError):
            return LoaderErrorKind.CONNECTION_OTHER
    except Exception:
        pass

    try:
        import httpx

        if isinstance(exc, httpx.TimeoutException):
            return LoaderErrorKind.NETWORK_OTHER
        if isinstance(exc, httpx.NetworkError):
            if _looks_like_ssl_error(exc):
                return LoaderErrorKind.CONNECTION_SSL
            return LoaderErrorKind.CONNECTION_OTHER
        if isinstance(exc, httpx.RequestError):
            return LoaderErrorKind.NETWORK_OTHER
    except Exception:
        pass
    return LoaderErrorKind.NETWORK_OTHER


def _get_retryable_request_exceptions() -> tuple[type[BaseException], ...]:
    retryable: list[type[BaseException]] = []
    try:
        import requests

        retryable.append(requests.exceptions.ConnectionError)
    except Exception:
        pass
    try:
        import httpx

        retryable.append(httpx.NetworkError)
    except Exception:
        pass
    return tuple(retryable)


def prepare_request_kwargs(kwargs: dict[str, Any]) -> None:
    """Prepare common request kwargs."""
    headers = kwargs.setdefault("headers", {})
    if "user-agent" not in {header.lower() for header in headers}:
        kwargs["headers"]["User-Agent"] = USER_AGENT


def handle_request_error(exc: BaseException) -> NoReturn:
    """Handle request-level errors."""
    url = _extract_request_url(exc)
    raise LoaderError(
        message=_extract_request_message(exc),
        kind=_get_request_error_kind(exc),
        url=url,
        extras=_extract_request_extras(exc),
    ) from exc


def raise_for_status(response: requests.Response | httpx.Response) -> requests.Response | httpx.Response:
    """Handle response status codes."""
    status_code = response.status_code
    if status_code < 400:
        return response

    reason = http.client.responses.get(status_code, "Unknown")
    if status_code >= 500:
        message = f"Failed to load schema due to server error (HTTP {status_code} {reason})"
        kind = LoaderErrorKind.HTTP_SERVER_ERROR
    else:
        message = f"Failed to load schema due to client error (HTTP {status_code} {reason})"
        kind = (
            LoaderErrorKind.HTTP_FORBIDDEN
            if status_code == 403
            else LoaderErrorKind.HTTP_NOT_FOUND
            if status_code == 404
            else LoaderErrorKind.HTTP_CLIENT_ERROR
        )
    request = response.request
    url = request.url if request is not None else None
    raise LoaderError(message=message, kind=kind, url=str(url) if url is not None else None, extras=[])


def make_request(
    func: Callable[..., requests.Response | httpx.Response], url: str, **kwargs: Any
) -> requests.Response | httpx.Response:
    """Make HTTP request with error handling."""
    try:
        response = func(url, **kwargs)
        return raise_for_status(response)
    except OSError as exc:
        raise LoaderError(message=str(exc), kind=LoaderErrorKind.INVALID_CERTIFICATE, url=url, extras=[]) from None
    except Exception as exc:
        is_request_error = False
        try:
            import requests
            import httpx

            is_request_error = isinstance(exc, requests.RequestException) or isinstance(exc, httpx.RequestError)
        except Exception:
            pass
        if is_request_error:
            handle_request_error(exc)
        raise


WAIT_FOR_SCHEMA_INTERVAL = 0.05


class _ServiceUnavailableError(Exception):
    """Internal: HTTP 503 during schema load, eligible for retry under wait_for_schema."""


def load_from_url(
    func: Callable[..., requests.Response | httpx.Response],
    *,
    url: str,
    wait_for_schema: float | None = None,
    **kwargs: Any,
) -> requests.Response | httpx.Response:
    """Load schema from URL with retries."""
    kwargs.setdefault("timeout", DEFAULT_RESPONSE_TIMEOUT)
    prepare_request_kwargs(kwargs)

    if wait_for_schema is not None:
        from tenacity import retry, retry_if_exception_type, stop_after_delay, wait_fixed

        def _func(url_: str, **kw: Any) -> requests.Response | httpx.Response:
            response = func(url_, **kw)
            if response.status_code == 503:
                raise _ServiceUnavailableError
            return response

        retry_exceptions = _get_retryable_request_exceptions() + (_ServiceUnavailableError,)

        retried = retry(
            wait=wait_fixed(WAIT_FOR_SCHEMA_INTERVAL),
            stop=stop_after_delay(wait_for_schema),
            retry=retry_if_exception_type(retry_exceptions),
            reraise=True,
        )(_func)

        try:
            return make_request(retried, url, **kwargs)
        except _ServiceUnavailableError:
            raise LoaderError(
                message="Failed to load schema due to server error (HTTP 503 Service Unavailable)",
                kind=LoaderErrorKind.HTTP_SERVER_ERROR,
                url=url,
                extras=[],
            ) from None

    return make_request(func, url, **kwargs)


def require_relative_url(url: str) -> None:
    """Raise an error if the URL is not relative."""
    # Deliberately simplistic approach
    if "://" in url or url.startswith("//"):
        raise ValueError("Schema path should be relative for WSGI/ASGI loaders")
