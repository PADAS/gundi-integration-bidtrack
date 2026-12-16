"""Client for the Bidtrack REST integration API.

What the API does, from the Gundi v1 connector (cdip-integrations/bidtrack) and a read-only probe of the live API
(cdip-integrations/bidtrack/plan.md, "Probe results", 2026-12-16):

- Log in with OAuth 2's password grant: `POST {api root}token`, form `grant_type=password&username&password`. The
  answer holds `access_token` and `expires_in` (86399 s), and also `userName`, `companyId`, `companyName` and a
  `password` field. Only the token and its lifetime are read from it; nothing else of it is kept or shown.
- `GET {api root}api/vehicles` with `Authorization: Bearer <token>` lists every vehicle on the account with its
  latest position. A missing, unknown or expired token is HTTP 401.
- `lastPosition` is local time in South Africa, `YYYY-MM-DDTHH:MM:SS`, with no offset (all vehicles probed).

This module is independent of Gundi: functions take plain values, return plain values, and raise the exceptions
below. Retries, re-login, pauses and time budgets are the caller's concern. No error holds the password or the
token, and none is raised from an httpx error (which holds the request), so a traceback can't show them either.
"""
import json
import math
from datetime import datetime, timedelta, timezone, tzinfo
from typing import Any, Dict, List, NamedTuple, Optional

import httpx

DEFAULT_TIMEOUT = httpx.Timeout(20.0, connect=3.1)  # as in the v1 connector

# How much of an unreadable vehicle, or of an error message, is kept.
SAMPLE_LENGTH = 200
# OAuth's answer to a wrong username or password (RFC 6749, section 5.2).
INVALID_GRANT = "invalid_grant"


def _local_time_zone() -> tzinfo:
    # v1 reads lastPosition as Johannesburg time (fixed after the 2022 time bug SIK-423). South Africa has kept UTC+2
    # without daylight saving since 1944, so the fixed offset is the same should the image lack the tz database.
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo("Africa/Johannesburg")
    except Exception:
        return timezone(timedelta(hours=2), "SAST")


LOCAL_TIME_ZONE = _local_time_zone()


# Errors

class BidtrackError(Exception):
    """Base class for Bidtrack client errors."""


class BidtrackConnectionError(BidtrackError):
    """Bidtrack could not be reached, or the connection broke before a full answer arrived."""

    def __init__(self, *, what: str, error_type: str, invalid_url: bool = False):
        self.what = what
        self.error_type = error_type  # the httpx error's name only: the error itself holds the request
        self.invalid_url = invalid_url  # the API root can't be sent to at all
        super().__init__(f"Bidtrack couldn't be reached for the {what} request ({error_type})")


class BidtrackRequestRejected(BidtrackError):
    """Bidtrack answered with an HTTP error status that says nothing more specific."""

    def __init__(self, *, what: str, status_code: int):
        self.what = what
        self.status_code = status_code
        kind = "a server error" if status_code >= 500 else "an error"
        super().__init__(f"Bidtrack answered the {what} request with {kind}: HTTP {status_code}")


class BidtrackRateLimited(BidtrackError):
    """Bidtrack refused a request for making too many (HTTP 429)."""

    def __init__(self, *, what: str):
        self.what = what
        self.status_code = 429
        super().__init__(f"Bidtrack is rate limiting the {what} request")


class BidtrackAuthError(BidtrackError):
    """The login was refused: the username or password is wrong, or the account is locked."""

    def __init__(self, *, status_code: int, error: Optional[str], description: Optional[str]):
        self.status_code = status_code
        self.error = error
        self.description = description
        detail = ", ".join(part for part in (error, description) if part)
        super().__init__(f"Bidtrack refused the login (HTTP {status_code}{': ' + detail if detail else ''}). "
                         "Check the username and password.")


class BidtrackTokenRefused(BidtrackError):
    """A data request was refused for its token (HTTP 401): the token has expired, or is unknown."""

    def __init__(self, *, what: str):
        self.what = what
        self.status_code = 401
        super().__init__(f"Bidtrack refused the token for the {what} request (HTTP 401)")


class BidtrackBadResponse(BidtrackError):
    """Bidtrack answered with something that can't be read: not JSON, or not the expected shape."""

    def __init__(self, *, what: str, reason: str):
        self.what = what
        self.reason = reason
        super().__init__(f"Bidtrack sent a {what} response v2 couldn't read: {reason}")


def _short(text: Any) -> Optional[str]:
    if text is None:
        return None
    text = str(text).strip()
    return text[:SAMPLE_LENGTH] or None


# Values

class Token:
    """An access token. It authorises every data request, so it never shows in a repr or a traceback."""

    __slots__ = ("access_token", "expires_in")

    def __init__(self, access_token: str, expires_in: Optional[float] = None):
        self.access_token = access_token
        self.expires_in = expires_in  # seconds, as the login answered; None if it didn't say

    def __repr__(self) -> str:
        return f"Token(access_token='**********', expires_in={self.expires_in!r})"

    def __eq__(self, other) -> bool:
        return isinstance(other, Token) and other.access_token == self.access_token


class Vehicle(NamedTuple):
    id: str
    name: str
    recorded_at: datetime
    timestamp_ms: int
    latitude: float
    longitude: float
    additional: Dict[str, Any]  # the whole vehicle record, as Bidtrack sent it (as v1)


class VehicleList(list):
    """The vehicles of an answer that could be read, and counts of what couldn't."""

    def __init__(self, vehicles=(), *, unreadable: int = 0, no_id: int = 0, sample: Optional[str] = None):
        super().__init__(vehicles)
        self.unreadable = unreadable  # vehicles without a usable position or time
        self.no_id = no_id  # vehicles without a vehicleId: their positions have no device to go to
        self.sample = sample  # the last unreadable vehicle, shortened, for the activity log


# Pure helpers

def parse_time(value: Any) -> Optional[datetime]:
    """A `lastPosition` as a UTC datetime, or None if it can't be read.

    Bidtrack sends `YYYY-MM-DDTHH:MM:SS` in South African time, which is how a time without an offset is read (as
    v1). A `Z` or an offset is honoured (v1 crashed on one), and fractions of a second are read whatever their number
    of decimals (Python 3.10's fromisoformat takes only 3 or 6). Only ISO dates are read: a day-first or month-first
    date is ambiguous (v1's dateparser read 01/02 as 2 January), so it is unreadable rather than guessed.
    """
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if len(text) < 19 or text[4] != "-" or text[7] != "-" or text[10] not in "Tt ":
        return None
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    head, offset = text, ""
    for sign in ("+", "-"):
        at = text.rfind(sign)
        if at > 10:  # past the date's own dashes
            head, offset = text[:at], text[at:]
            break
    if len(offset) == 5 and offset[1:].isdigit():  # +0200: Python 3.10's fromisoformat takes only +02:00
        offset = f"{offset[:3]}:{offset[3:]}"
    elif len(offset) == 3 and offset[1:].isdigit():  # +02, as ISO 8601 allows
        offset = f"{offset}:00"
    head, _, fraction = head.partition(".")
    if fraction and not fraction.isdigit():
        return None
    try:
        moment = datetime.fromisoformat(head + offset)
        if fraction:
            moment = moment.replace(microsecond=int((fraction + "000000")[:6]))
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=LOCAL_TIME_ZONE)
        return moment.astimezone(timezone.utc)
    except (ValueError, OverflowError):  # OverflowError: an offset at either end of the date range
        return None


def _coordinate(value: Any) -> Optional[float]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _id(value: Any) -> Optional[str]:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text or None


def _sample(item: Any) -> str:
    try:
        text = json.dumps(item, default=str)
    except (TypeError, ValueError):
        text = repr(item)
    return text[:SAMPLE_LENGTH]


def parse_vehicles(items: List[Any]) -> VehicleList:
    """The vehicles of an `api/vehicles` answer, counting what can't be read rather than failing on it."""
    vehicles: List[Vehicle] = []
    unreadable = no_id = 0
    sample = None
    for item in items:
        if not isinstance(item, dict):
            unreadable, sample = unreadable + 1, _sample(item)
            continue
        vehicle_id = _id(item.get("vehicleId"))
        if vehicle_id is None:
            no_id += 1
            continue
        recorded_at = parse_time(item.get("lastPosition"))
        latitude, longitude = _coordinate(item.get("latitude")), _coordinate(item.get("longitude"))
        if recorded_at is None or latitude is None or longitude is None:
            unreadable += 1
            sample = _sample({key: item.get(key) for key in ("vehicleId", "lastPosition", "latitude", "longitude")})
            continue
        reg_no = item.get("regNo")
        name = reg_no.strip() if isinstance(reg_no, str) else ""
        vehicles.append(Vehicle(id=vehicle_id, name=name or vehicle_id, recorded_at=recorded_at,
                                timestamp_ms=int(recorded_at.timestamp() * 1000), latitude=latitude,
                                longitude=longitude, additional=dict(item)))
    return VehicleList(vehicles, unreadable=unreadable, no_id=no_id, sample=sample)


# Requests

def _url(endpoint: str, path: str) -> str:
    # v1 appended the path to the stored endpoint as is, so endpoints were stored ending in "/".
    return f"{endpoint.rstrip('/')}/{path}"


async def _send(method: str, url: str, *, what: str, timeout: httpx.Timeout, http: Optional[httpx.AsyncClient],
                **kwargs) -> httpx.Response:
    """One request, on `http` when given, else on a client of its own. Errors never carry the request."""
    try:
        if http is not None:
            return await http.request(method, url, timeout=timeout, **kwargs)
        async with httpx.AsyncClient(timeout=timeout) as client:
            return await client.request(method, url, **kwargs)
    except (httpx.InvalidURL, httpx.UnsupportedProtocol) as e:
        error = BidtrackConnectionError(what=what, error_type=type(e).__name__, invalid_url=True)
    except (httpx.TransportError, httpx.DecodingError) as e:
        error = BidtrackConnectionError(what=what, error_type=type(e).__name__)
    # Raised outside the except blocks, so the httpx error (and its request) isn't chained in as the context.
    raise error


def _json(response: httpx.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return None


def _without(text: Any, secret: str) -> Any:
    """`text`, or None if it holds `secret`, should a server ever echo it."""
    if secret and secret in str(text):
        return None
    return text


async def login(endpoint: str, username: str, password: str, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                http: Optional[httpx.AsyncClient] = None) -> Token:
    """Log in with the password grant and return the token."""
    what = "login"
    response = await _send("POST", _url(endpoint, "token"), what=what, timeout=timeout, http=http,
                           data={"grant_type": "password", "username": username, "password": password})
    status = response.status_code
    if status == 429:
        raise BidtrackRateLimited(what=what)
    body = _json(response)
    if status in (400, 401):
        # Checked for the password before shortening: a cut could leave part of it behind.
        error = _short(_without(body.get("error"), password)) if isinstance(body, dict) else None
        if status == 401 or error == INVALID_GRANT:
            description = body.get("error_description") if isinstance(body, dict) else None
            raise BidtrackAuthError(status_code=status, error=error,
                                    description=_short(_without(description, password)))
    if not 200 <= status < 300:
        # Another OAuth error (unsupported_grant_type, say: not Bidtrack's token endpoint), or a server error.
        raise BidtrackRequestRejected(what=what, status_code=status)
    if body is None:
        raise BidtrackBadResponse(what=what, reason="not JSON")
    access_token = body.get("access_token") if isinstance(body, dict) else None
    if not isinstance(access_token, str) or not access_token.strip():
        # Not a refusal: the login was accepted, but the answer isn't Bidtrack's (a wrong API URL, say).
        raise BidtrackBadResponse(what=what, reason="no access token in the response")
    expires_in = _coordinate(body.get("expires_in"))
    return Token(access_token.strip(), expires_in if expires_in is not None and expires_in > 0 else None)


async def get_vehicles(endpoint: str, token: Token, *, timeout: httpx.Timeout = DEFAULT_TIMEOUT,
                       http: Optional[httpx.AsyncClient] = None) -> VehicleList:
    """Every vehicle on the account, each with its latest position."""
    what = "vehicle list"
    response = await _send("GET", _url(endpoint, "api/vehicles"), what=what, timeout=timeout, http=http,
                           headers={"Authorization": f"Bearer {token.access_token}", "Accept": "application/json"})
    status = response.status_code
    if status == 401:
        raise BidtrackTokenRefused(what=what)
    if status == 429:
        raise BidtrackRateLimited(what=what)
    if not 200 <= status < 300:
        raise BidtrackRequestRejected(what=what, status_code=status)
    body = _json(response)
    if body is None:
        raise BidtrackBadResponse(what=what, reason="not JSON")
    if not isinstance(body, list):
        raise BidtrackBadResponse(what=what, reason="expected a list of vehicles")
    return parse_vehicles(body)
