from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPException
import ipaddress
import json
import math
import ssl
from typing import Any, Dict, Optional, Protocol
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import (
    HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener,
)

from .store import Claim, MAX_RETRY_DELAY


class Failure(Exception):
    def __init__(self, code: str, *, retryable: bool = False, uncertain: bool = False,
                 retry_after: float = 0):
        super().__init__(code)
        self.code = code
        self.retryable = retryable
        self.uncertain = uncertain
        self.retry_after = retry_after


class Provider(Protocol):
    def infer(self, claim: Claim) -> str: ...


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str,
                         headers: Any, newurl: str) -> None:
        return None


def retry_delay(value: Optional[str]) -> float:
    if not value:
        return 0
    try:
        seconds = float(value)
    except ValueError:
        try:
            stamp = parsedate_to_datetime(value)
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            seconds = (stamp - datetime.now(timezone.utc)).total_seconds()
        except (TypeError, ValueError, OverflowError):
            return 0
    return max(0, seconds) if math.isfinite(seconds) else 0


@dataclass(frozen=True)
class ChatHTTP:
    url: str
    model: str
    timeout: float
    external: bool
    api_key: Optional[str] = None

    def __post_init__(self) -> None:
        parsed = urlsplit(self.url)
        if (not parsed.hostname or parsed.username is not None or parsed.password is not None
                or parsed.fragment or parsed.query or not self.model.strip()
                or not 0 < self.timeout <= 240):
            raise ValueError("invalid provider URL, model or timeout")
        if self.external:
            if parsed.scheme != "https":
                raise ValueError("external provider requires HTTPS")
        else:
            try:
                address = ipaddress.ip_address(parsed.hostname)
            except ValueError:
                raise ValueError("local provider requires a loopback IP literal") from None
            if parsed.scheme != "http" or not address.is_loopback:
                raise ValueError("local provider requires a loopback HTTP endpoint")

    def infer(self, claim: Claim) -> str:
        if self.external != (claim.route == "external"):
            raise Failure("route_mismatch")
        payload: Dict[str, object] = {
            "model": self.model,
            "messages": [{"role": "user", "content": claim.prompt}],
            "stream": False,
        }
        headers = {
            "Content-Type": "application/json",
            "X-Request-ID": f"{claim.job_id}.{claim.cycle}.{claim.attempt}",
        }
        if self.external:
            payload["max_tokens"] = 128
            if self.api_key:
                headers["Authorization"] = f"Bearer {self.api_key}"
        else:
            payload["options"] = {"num_predict": 128}
        request = Request(self.url, json.dumps(payload).encode(), headers, method="POST")
        opener = build_opener(ProxyHandler({}), NoRedirect(),
                              HTTPSHandler(context=ssl.create_default_context()))
        try:
            with opener.open(request, timeout=self.timeout) as response:
                raw = response.read(262_145)
            if len(raw) > 262_144:
                raise Failure("response_too_large", uncertain=self.external)
            decoded = json.loads(raw)
            message = decoded["choices"][0]["message"] if self.external else decoded["message"]
            answer = message["content"]
            if not isinstance(answer, str) or not answer.strip():
                raise ValueError("empty provider response")
            return answer
        except HTTPError as exc:
            code = f"http_{exc.code}"
            delay = retry_delay(exc.headers.get("Retry-After"))
            exc.close()
            if exc.code == 429:
                raise Failure(code, retryable=delay <= MAX_RETRY_DELAY, retry_after=delay) from None
            raise Failure(code, retryable=not self.external and exc.code >= 500,
                          uncertain=self.external) from None
        except (URLError, OSError, HTTPException) as exc:
            reason = exc.reason if isinstance(exc, URLError) else exc
            code = "timeout" if isinstance(reason, TimeoutError) else "transport_error"
            raise Failure(code, retryable=not self.external, uncertain=self.external) from None
        except (ValueError, KeyError, IndexError, TypeError):
            raise Failure("invalid_response", uncertain=self.external) from None


@dataclass(frozen=True)
class Simulator:
    fault: str = "none"

    def infer(self, claim: Claim) -> str:
        if self.fault == "429-always" or (self.fault == "429-once" and claim.attempt == 1):
            raise Failure("http_429", retryable=True)
        if self.fault == "timeout":
            remote = claim.route == "external"
            raise Failure("timeout", retryable=not remote, uncertain=remote)
        return f"Synthetic completion via {claim.route}."
