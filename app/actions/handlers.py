"""Bidtrack actions: check the credentials, and pull each vehicle's latest position into Gundi.

A run makes one data request: Bidtrack's `api/vehicles`, which lists every vehicle on the account with its latest
position. Each vehicle keeps the time of its last position Gundi has answered, so a position is sent once, not on
every run as in v1.
"""
import asyncio
import functools
import hashlib
import logging
import math
import time
from typing import Dict, List, NamedTuple, Optional, Tuple
from urllib.parse import urlparse

import httpx
import pydantic
import stamina
from gundi_client_v2.errors import GundiAPIError
from gundi_core.events import LogLevel
from gundi_core.schemas.v2 import Integration

from app import settings
from app.services.action_scheduler import crontab_schedule
from app.services.activity_logger import activity_logger, ephemeral_run, log_action_activity
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConfigurationError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
    source_status_code,
)
from app.services.gundi import GUNDI_API_RETRY, send_observations_to_gundi
from app.services.retry_policies import is_retryable_failure
from app.services.state import IntegrationStateManager
from app.services.url_policy import validate_outbound_url
from app.services.utils import find_config_for_action

from . import client
from .client import (
    BidtrackAuthError,
    BidtrackBadResponse,
    BidtrackConnectionError,
    BidtrackError,
    BidtrackRateLimited,
    BidtrackRequestRejected,
    BidtrackTokenRefused,
    Token,
    Vehicle,
    VehicleList,
)
from .configurations import DEFAULT_ENDPOINT, AuthenticateConfig, PullObservationsConfig
from .core import action_title

logger = logging.getLogger(__name__)

state_manager = IntegrationStateManager()

PULL_OBSERVATIONS_ACTION_ID = "pull_observations"
# State kept under the pull action, each under its own source_id:
#   VEHICLES_SOURCE_ID        {<vehicleId>: <epoch ms of the vehicle's last position Gundi answered>}
#   PAUSE_SOURCE_ID           {"until": <epoch s>, "reason": <text>}: no run calls Bidtrack before then (a 429)
#   HOLD_SOURCE_ID            the same, after a retryable failure: its redeliveries skip until the next tick. Its
#                             own key, so a hold never replaces a longer rate-limit pause.
#   RUN_LOCK_SOURCE_ID        held while a pull runs, so a slow run is never overlapped by the next one
#   HELD_SOURCE_ID            {<vehicleId>: <epoch ms>}: a position Gundi refused once on weak evidence, sent again
#   UNREADABLE_REPORT_SOURCE_ID / FUTURE_REPORT_SOURCE_ID / REFUSED_REPORT_SOURCE_ID  set for REPORT_EVERY_SECONDS
#                             once published
VEHICLES_SOURCE_ID = "__vehicle_cursors__"
HELD_SOURCE_ID = "__refused_once__"
PAUSE_SOURCE_ID = "__pause__"
HOLD_SOURCE_ID = "__redelivery_hold__"
RUN_LOCK_SOURCE_ID = "__pull_observations_run_lock__"
UNREADABLE_REPORT_SOURCE_ID = "__reported__:unreadable"
FUTURE_REPORT_SOURCE_ID = "__reported__:in_the_future"
REFUSED_REPORT_SOURCE_ID = "__reported__:refused"
# Bidtrack tokens, kept between runs as v1 did (v1 kept them 24 hours in Redis), under a key made from the API root
# and the username: {"access_token": <text>, "expires_at": <epoch s>}.
TOKEN_ACTION_ID = "bidtrack_token"
# A token is kept for the shorter of this and its expires_in (86399 s in the probe), less a margin, so it isn't used
# in its last minute. The template's state manager can't give it a TTL, so the entry itself stays until the next
# login for the same account overwrites it.
TOKEN_MAX_AGE_SECONDS = 24 * 3600
TOKEN_EXPIRY_MARGIN_SECONDS = 60

# After HTTP 429, no run calls Bidtrack for this long. A refused login doesn't
# pause: its run ends with a final status, so it isn't redelivered, and the password is tried once per scheduled run.
# A pause would also keep skipping runs after someone fixed the password.
PAUSE_SECONDS = 15 * 60
# After a failure Pub/Sub redelivers (Bidtrack or Gundi unreachable, a 5xx), its redeliveries are skipped for this
# long: each would fail the same way and add an ERROR row to the Logs tab, up to 5 a tick (the subscription's
# max_delivery_attempts). Shorter than the schedule's 10 minutes, so the next scheduled run tries again: one ERROR
# row a tick during an outage, which cdip marks UNHEALTHY within 30 minutes. The hold ends a minute before the next
# tick even when the run failed late, so that tick isn't skipped too.
REDELIVERY_HOLD_SECONDS = 5 * 60
# The "*/10" schedule of action_pull_observations (ticks on the clock's multiples of 10 minutes), which is also the
# schedule to register in Gundi (`python -m app.register --schedule "pull_observations:*/10 * * * *"`). A test ties
# this to the decorator; change both together.
RUN_EVERY_SECONDS = 10 * 60
HOLD_ENDS_BEFORE_NEXT_RUN_SECONDS = 60
REDELIVERY_HOLD_SAVE_TIMEOUT_SECONDS = 10
# Lists in the Logs tab and the service log are cut to this many entries, with a count of the rest.
LISTED_AT_MOST = 50

# A saved pause ending further ahead than this is damaged, and ignored, so it can't pause the connection for good.
PAUSE_CLOCK_TOLERANCE_SECONDS = 60

# A position dated further ahead than this (a tracker's clock running fast) is skipped and counted, and sets no
# cursor: it would otherwise hold that vehicle back until its time came.
FUTURE_TOLERANCE_SECONDS = 5 * 60
# Clock difference allowed between the instance that saved a cursor and the one reading it.
CURSOR_CLOCK_SKEW_SECONDS = 60

# Retries within a run, for failures that may pass: Bidtrack unreachable, or a server error. Never for HTTP 429,
# which pauses the connection instead.
RETRY_ATTEMPTS = 3
RETRY_WAIT = dict(wait_initial=1.0, wait_max=10.0)
RETRY_BUDGET_SECONDS = RETRY_ATTEMPTS * (client.DEFAULT_TIMEOUT.read + client.DEFAULT_TIMEOUT.connect) + 30

OBSERVATIONS_BATCH_SIZE = 200

# The activity log (the portal's Logs tab) gets at most three warnings a run: one for vehicles that couldn't be
# read, one for vehicles reporting times in the future, one for positions Gundi refused. Each at most once a day,
# so a problem that lasts doesn't flood the tab; the run's result carries the counts every time.
REPORT_EVERY_SECONDS = 24 * 3600
REPORT_STATE_TIMEOUT_SECONDS = 5
REPORT_PUBLISH_TIMEOUT_SECONDS = 10
# Each warning has its own limits, so a slow first one can't cut off the second after it was marked as reported.
REPORT_TIMEOUT_SECONDS = 2 * (2 * REPORT_STATE_TIMEOUT_SECONDS + REPORT_PUBLISH_TIMEOUT_SECONDS)

# No batch is sent to Gundi later than this before the runner's limit (MAX_ACTION_EXECUTION_TIME): room for the
# Gundi retry loop (its timeout plus its longest wait; see app/services/gundi.py), the end-of-run report, and the
# cursor saves. The runner's clock starts before the handler does (the activity logger first publishes the run's
# start, which may take up to its 20 s timeout), so that much more is kept in hand.
ACTION_START_ALLOWANCE_SECONDS = 20
STOP_SENDING_BEFORE_LIMIT_SECONDS = (int(GUNDI_API_RETRY["timeout"] + GUNDI_API_RETRY["wait_max"])
                                     + REPORT_TIMEOUT_SECONDS + ACTION_START_ALLOWANCE_SECONDS + 30)
# No Bidtrack call is started later than this before the runner's limit. A call in flight then ends within one
# retry budget, so well before the limit.
STOP_CALLING_BEFORE_LIMIT_SECONDS = STOP_SENDING_BEFORE_LIMIT_SECONDS + 30
# The lock outlives the runner's limit, after which the runner cancels the run, so a live run's lock never expires
# and a run never releases a lock a later run has taken. It expires before the next tick (540 + 30 < 600 s), so a run
# whose instance was killed, and never released it, doesn't make the next scheduled run skip.
RUN_LOCK_TTL_MARGIN_SECONDS = 30
# Time left for releasing the lock: the Redis retries of the delete wait about 30 s in all.
RUN_LOCK_RELEASE_SECONDS = 45

# Gundi statuses that reject the observations sent rather than the integration. A rejected request is split in
# halves and sent again, so only the observations Gundi refuses are rejected. One refused on its own is skipped and
# counted, and moves its vehicle's cursor: each vehicle sends one position a run, its latest, so the vehicle's next
# position replaces it, and there is nothing to hold. Any other Gundi failure ends the run.
GUNDI_REJECTED_DATA_STATUSES = frozenset({400, 413, 422})
GUNDI_SPLIT_REQUESTS_PER_RUN = 50

# Why a position is not sent, as counted in the run's result.
UNCHANGED, AT_OR_BEFORE, IN_THE_FUTURE, ZERO_POSITION, OUT_OF_RANGE = (
    "unchanged", "at_or_before", "in_the_future", "zero_position", "out_of_range")


def _clock() -> float:
    return time.monotonic()


def _now() -> float:
    return time.time()


@functools.lru_cache(maxsize=None)
def _warn_short_limit(limit: float, kept: float):
    """Logged once per process for each limit, not on every run: the limit only changes per deployment."""
    logger.warning("MAX_ACTION_EXECUTION_TIME (%s s) is short for a pull, which keeps %s s in hand for slow "
                   "calls; keeping %.0f s instead.", limit, STOP_CALLING_BEFORE_LIMIT_SECONDS, kept)


def _deadlines(started_at: float) -> Tuple[float, float]:
    """When a run stops starting Bidtrack calls, and when it stops sending to Gundi."""
    limit = settings.MAX_ACTION_EXECUTION_TIME
    scale = min(1.0, limit / 2 / STOP_CALLING_BEFORE_LIMIT_SECONDS)
    if scale < 1:
        _warn_short_limit(limit, STOP_CALLING_BEFORE_LIMIT_SECONDS * scale)
    return (started_at + limit - STOP_CALLING_BEFORE_LIMIT_SECONDS * scale,
            started_at + limit - STOP_SENDING_BEFORE_LIMIT_SECONDS * scale)


# Settings

class Credentials(NamedTuple):
    endpoint: str
    username: str
    password: pydantic.SecretStr  # unwrapped only for the login call, so a repr or traceback shows it masked


def _endpoint(endpoint: Optional[str]) -> str:
    """The Bidtrack API root, from the Connection URL in the Authentication settings, checked before any request.

    Not the connection's base URL: the portal shows no field for it for this type.
    """
    endpoint = (endpoint or "").strip() or DEFAULT_ENDPOINT
    check = "check the Connection URL in the connection's Authentication settings."
    if "@" in endpoint:
        # A user name or password (user:pass@host): the credentials go in the Username and Password fields.
        # Checked on the whole text, first: urlparse misses them when the password holds "#", "/" or "?", and an
        # API root has no other use for "@". The message doesn't repeat them.
        raise IntegrationConfigurationError(
            "The Bidtrack API URL must not contain a user name or password: set those in the Username and "
            f"Password fields, and {check}")
    parsed = urlparse(endpoint)
    # The login sends the password, and every request the token, so plain http is refused.
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise IntegrationConfigurationError(
            f"The Bidtrack API URL must be a full URL starting with https:// (for example {DEFAULT_ENDPOINT}): "
            f"{check}")
    if parsed.query or parsed.fragment:
        # Request paths are appended to it, so they would land after the query string.
        raise IntegrationConfigurationError(
            f"The Bidtrack API URL must be the API root, without a ?query or #fragment: {check}")
    try:
        port_ok = parsed.port is None or parsed.port > 0  # parsed.port raises on a port that isn't a number
        httpx.URL(endpoint)
    except (ValueError, httpx.InvalidURL):
        port_ok = False
    if not port_ok or not parsed.hostname or any(char.isspace() for char in parsed.hostname):
        # Otherwise httpx refuses it at the first request, as an error no connection test would explain.
        raise IntegrationConfigurationError(f"The Bidtrack API URL has an invalid host or port: {check}")
    return endpoint


def _get_credentials(integration: Integration, auth_config: Optional[AuthenticateConfig] = None) -> Credentials:
    """The API root, username and password for an integration, from its Authentication settings."""
    if auth_config is None:
        stored = find_config_for_action(configurations=integration.configurations, action_id="auth")
        if not stored:
            raise IntegrationConfigurationError(
                "The connection has no Bidtrack credentials: set the username and password in its "
                "Authentication settings.")
        try:
            auth_config = AuthenticateConfig.parse_obj(stored.data)
        except pydantic.ValidationError as e:
            # Name the fields only: the error text can echo the values, the password included.
            fields = sorted({".".join(str(part) for part in error["loc"]) for error in e.errors()})
            raise IntegrationConfigurationError(
                f"The connection's Authentication settings are invalid ({', '.join(fields)}): "
                "correct them in its Authentication settings.") from None
    return Credentials(endpoint=_endpoint(auth_config.endpoint), username=auth_config.username,
                       password=auth_config.password)


# Errors

class _TokenRefused(BidtrackError):
    """Bidtrack refused a token it had just given: logging in again won't help this run."""

    def __init__(self):
        super().__init__("Bidtrack refused the vehicle list with a token from a login made in this run (HTTP 401). "
                         "Check that the account may use Bidtrack's integration API.")


# Pub/Sub redelivers a run that fails with a retryable error (retry_policies.py); a bad response is final only with
# a 4xx status. An answer that will repeat (a refused login, a refused new token, an unreadable response) is given
# 400, so it isn't repeated, with a login each time, 5 times a tick; the next tick tries again anyway.
FINAL_STATUS = 400


def _as_integration_error(error: BidtrackError) -> IntegrationError:
    """The template's error type for a client error, so the portal shows the right category and Pub/Sub retries
    only what may pass."""
    if isinstance(error, BidtrackConnectionError):
        if error.invalid_url:
            return IntegrationConfigurationError(
                "The Bidtrack API URL can't be used: check the Connection URL in the connection's "
                "Authentication settings.")
        return IntegrationConnectionError(str(error))
    if isinstance(error, BidtrackRateLimited):
        return IntegrationRateLimitError(str(error), status_code=error.status_code)
    if isinstance(error, BidtrackAuthError):
        return IntegrationAuthError(str(error), status_code=error.status_code)
    if isinstance(error, BidtrackRequestRejected):
        # A redirect (a wrong path, a login page) repeats like a 4xx, but the retry policy reads a status below 400
        # as retryable.
        return IntegrationBadResponseError(
            str(error), status_code=error.status_code if error.status_code >= 400 else FINAL_STATUS)
    if isinstance(error, (BidtrackTokenRefused, _TokenRefused, BidtrackBadResponse)):
        return IntegrationBadResponseError(str(error), status_code=FINAL_STATUS)
    return IntegrationError(str(error))


def _is_retryable(error: Exception) -> bool:
    if isinstance(error, BidtrackConnectionError):
        return not error.invalid_url  # a bad URL would fail the same way every time
    return isinstance(error, BidtrackRequestRejected) and error.status_code >= 500


async def _with_retries(func, *args, **kwargs):
    async for attempt in stamina.retry_context(on=_is_retryable, attempts=RETRY_ATTEMPTS,
                                               timeout=RETRY_BUDGET_SECONDS, **RETRY_WAIT):
        with attempt:
            return await func(*args, **kwargs)


# Authentication

async def _check_draft_connection_url(endpoint: str):
    """Apply the runner's outbound URL policy for drafts to the Connection URL.

    On a draft (ephemeral) run the runner checks only the draft's base_url, but Bidtrack uses the Connection URL in
    the submitted Authentication settings, which is just as request-controlled, and posts the password to it. Saved
    integrations are left alone, as the runner leaves their base_url. Raises ValueError, with text that names only
    the host and resolved address, when refused.
    """
    if not (ephemeral_run.get() and settings.EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES):
        return
    await validate_outbound_url(endpoint, allowlist=settings.EPHEMERAL_BASE_URL_ALLOWLIST, what="Connection URL")


@action_title("Authentication")
async def action_auth(integration: Integration, action_config: AuthenticateConfig):
    """Check the Bidtrack credentials by logging in, for the portal's connection test.

    Ignores a pause, so someone fixing a wrong password can test it; writes nothing.
    """
    try:
        credentials = _get_credentials(integration, auth_config=action_config)
    except IntegrationConfigurationError as e:
        return {"valid_credentials": False, "error": e.message}
    try:
        await _check_draft_connection_url(credentials.endpoint)
    except ValueError as e:
        return {"valid_credentials": False, "error": str(e)}
    try:
        await client.login(credentials.endpoint, credentials.username, credentials.password.get_secret_value())
    except BidtrackAuthError as e:
        return {"valid_credentials": False, "error": str(e)}
    except BidtrackConnectionError as e:
        if e.invalid_url:
            return {"valid_credentials": False, "error": _as_integration_error(e).message}
        raise _as_integration_error(e) from e
    except BidtrackError as e:
        # Bidtrack could not say either way (rate limited, a server error, an unreadable answer): report the
        # failure rather than call the credentials invalid.
        raise _as_integration_error(e) from e
    return {"valid_credentials": True}


# Saved state, read defensively: older or damaged state may hold anything

def _is_time(value) -> bool:
    """Whether a saved value is an epoch time (a number, not a bool)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


async def _saved_state(integration_id: str, action_id: str, source_id: str) -> dict:
    """A saved state; {} if what's saved isn't an object, or isn't JSON at all (it is then overwritten)."""
    try:
        value = await state_manager.get_state(integration_id, action_id, source_id=source_id)
    except ValueError:  # json.JSONDecodeError: a damaged value would otherwise fail every run
        logger.warning("Ignored saved state that isn't JSON (%s, %s; integration %s)", action_id, source_id,
                       integration_id)
        return {}
    return value if isinstance(value, dict) else {}


async def _save(integration_id: str, action_id: str, state: dict, source_id: str, what: str) -> bool:
    """Save state; a failure is logged, not raised: a cursor not saved only means a position is sent again."""
    try:
        await state_manager.set_state(integration_id, action_id, state, source_id=source_id)
    except Exception:
        logger.exception("Could not save %s (integration %s)", what, integration_id)
        return False
    return True


def _vehicle_cursors(saved: dict, now: float) -> Dict[str, int]:
    """The saved vehicle cursors that can be used.

    A cursor is the time of a position sent, and no position more than FUTURE_TOLERANCE_SECONDS ahead is sent, so a
    cursor later than that (plus a little clock skew between instances) is damaged. It is ignored, not capped: a
    capped cursor would still be after every real position, and hold the vehicle back until its time came.
    """
    limit = int(now * 1000) + (FUTURE_TOLERANCE_SECONDS + CURSOR_CLOCK_SKEW_SECONDS) * 1000
    return {vehicle_id: int(cursor) for vehicle_id, cursor in saved.items()
            if isinstance(vehicle_id, str) and _is_time(cursor) and cursor <= limit}


def _paused_until(saved: dict, now: float) -> Optional[float]:
    """When the saved pause ends, if it hasn't; None if there's none, or it's damaged (too far ahead)."""
    until = saved.get("until")
    if not _is_time(until) or until <= now or until > now + PAUSE_SECONDS + PAUSE_CLOCK_TOLERANCE_SECONDS:
        return None
    return until


def _iso(epoch_s: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch_s))


# Pull observations

class _Paused(Exception):
    """Bidtrack asked the connection to stop for a while: the pause is saved, and the run ends in `error`."""

    def __init__(self, error: IntegrationError):
        self.error = error


class _Session:
    """The Bidtrack token: kept between runs, renewed once a run when refused."""

    def __init__(self, integration_id: str, credentials: Credentials, http: Optional[httpx.AsyncClient] = None):
        self.integration_id = integration_id
        self.credentials = credentials
        self.http = http
        # The key changes with the account or API root, so a token is never used for another account. The
        # password stays out of it: the key is a Redis key name, readable to anyone who can list keys.
        identity = "|".join([credentials.endpoint, credentials.username])
        self.cache_key = hashlib.sha256(identity.encode()).hexdigest()[:32]
        self.token: Optional[Token] = None
        self.logged_in = False  # whether this run's token came from a login this run

    async def get(self) -> Token:
        if self.token is None:
            cached = await _saved_state(self.integration_id, TOKEN_ACTION_ID, self.cache_key)
            access_token, expires_at = cached.get("access_token"), cached.get("expires_at")
            now = _now()
            fresh = (_is_time(expires_at) and now < expires_at <= now + TOKEN_MAX_AGE_SECONDS
                     and isinstance(access_token, str) and access_token.strip())
            if fresh:
                self.token = Token(access_token.strip())
            else:
                await self.login()
        return self.token

    async def login(self):
        self.token = await _with_retries(client.login, self.credentials.endpoint, self.credentials.username,
                                         self.credentials.password.get_secret_value(), http=self.http)
        self.logged_in = True
        lifetime = min(TOKEN_MAX_AGE_SECONDS, self.token.expires_in or TOKEN_MAX_AGE_SECONDS)
        await _save(self.integration_id, TOKEN_ACTION_ID,
                    {"access_token": self.token.access_token,
                     "expires_at": _now() + lifetime - TOKEN_EXPIRY_MARGIN_SECONDS},
                    self.cache_key, "the Bidtrack token for later runs")

    async def vehicles(self, deadline: float) -> VehicleList:
        """The vehicle list; on HTTP 401 with a kept token, log in again once and repeat."""
        token = await self.get()
        try:
            return await _with_retries(client.get_vehicles, self.credentials.endpoint, token, http=self.http)
        except BidtrackTokenRefused:
            if self.logged_in:
                raise _TokenRefused() from None
        logger.info("Bidtrack refused the kept token; logging in again (integration %s)", self.integration_id)
        await self.login()
        if _clock() >= deadline:
            raise IntegrationError("Ran out of time after logging in again; the next run reads the vehicles.")
        try:
            return await _with_retries(client.get_vehicles, self.credentials.endpoint, self.token, http=self.http)
        except BidtrackTokenRefused:
            raise _TokenRefused() from None


def _drop_reason(vehicle: Vehicle, cursor: Optional[int], now_ms: int) -> Optional[str]:
    if cursor is not None and vehicle.timestamp_ms == cursor:
        return UNCHANGED
    if cursor is not None and vehicle.timestamp_ms < cursor:
        return AT_OR_BEFORE
    if vehicle.timestamp_ms > now_ms + FUTURE_TOLERANCE_SECONDS * 1000:
        return IN_THE_FUTURE
    if vehicle.latitude == 0 and vehicle.longitude == 0:
        return ZERO_POSITION
    if not (-90.0 <= vehicle.latitude <= 90.0 and -180.0 <= vehicle.longitude <= 180.0):
        return OUT_OF_RANGE
    return None


def _observation(vehicle: Vehicle, subject_type: str) -> dict:
    """A vehicle's position as a Gundi observation, laid out as v1 sent it, with the subject type v1 got from its
    device-group settings."""
    return {
        "source": vehicle.id,
        "source_name": vehicle.name,
        "subject_type": subject_type,
        "type": "tracking-device",
        "recorded_at": vehicle.recorded_at.isoformat(),
        "location": {"lat": vehicle.latitude, "lon": vehicle.longitude},
        "additional": dict(vehicle.additional),
    }


class _SendTimeUp(Exception):
    """Send-by came before a request to Gundi: the rest is sent next run."""


class _ObservationsPuller:
    def __init__(self, integration_id: str, config: PullObservationsConfig, send_by: float):
        self.integration_id = integration_id
        self.config = config
        self.send_by = send_by
        self.sent = 0
        self.rejected = 0
        self.split_requests_left = GUNDI_SPLIT_REQUESTS_PER_RUN
        self.refusal: Optional[Exception] = None  # Gundi's last refusal of a single observation
        self.dropped = {reason: 0 for reason in (UNCHANGED, AT_OR_BEFORE, IN_THE_FUTURE, ZERO_POSITION,
                                                 OUT_OF_RANGE)}
        self.future_vehicles: Dict[str, str] = {}  # id -> name
        self.refused_vehicles: Dict[str, str] = {}  # id -> name, of positions skipped as Gundi refused them
        self.held = 0  # positions refused once on weak evidence, sent again next run

    async def _post(self, chunk: List[Tuple[Vehicle, dict]], accepted: List[Vehicle],
                    refused: List[Vehicle]) -> None:
        """Post observations, adding each to `accepted`, or to `refused` when Gundi refuses it on its own.

        A request Gundi rejects for its data is split in halves, so only the observations it refuses are skipped.
        """
        if _clock() >= self.send_by:
            raise _SendTimeUp()
        try:
            await send_observations_to_gundi(observations=[observation for _, observation in chunk],
                                             integration_id=self.integration_id)
        except Exception as e:
            status_code = source_status_code(e)
            if status_code not in GUNDI_REJECTED_DATA_STATUSES:
                raise
            if len(chunk) == 1:
                refused.append(chunk[0][0])
                self.refusal = e
                return
            if self.split_requests_left < 2:
                raise
        else:
            self.sent += len(chunk)
            accepted.extend(vehicle for vehicle, _ in chunk)
            return
        # Split outside the except block, so an error in a half never carries Gundi's refusal (and its text, which
        # may quote the observations) as its context.
        self.split_requests_left -= 2
        half = len(chunk) // 2
        await self._post(chunk[:half], accepted, refused)
        await self._post(chunk[half:], accepted, refused)

    async def send(self, vehicles: List[Vehicle], cursors: Dict[str, int]) -> bool:
        """Send the positions in batches, moving each vehicle's cursor once Gundi has answered its position; False if
        send-by came first. Cursors are saved after each batch, and when a send fails partway.

        A position Gundi refuses on its own is skipped (its cursor moves) only on good evidence that the refusal is
        about its data:
        - Gundi accepted other positions of the same batch: skipped now.
        - Gundi accepted only earlier batches of the run (it may have started refusing everything since): held back
          once. Its cursor stays, it is sent again last in the next run, and skipped if Gundi refuses that same
          position again while accepting others.
        - Gundi accepted nothing in the run: likely Gundi's fault (its configuration, say). Nothing is skipped or
          held, and the run ends with Gundi's error.
        """
        saved_held = await _saved_state(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, HELD_SOURCE_ID)
        held = {vehicle_id: at for vehicle_id, at in saved_held.items() if _is_time(at)}
        was_held = {vehicle.id for vehicle in vehicles if held.get(vehicle.id) == vehicle.timestamp_ms}
        # Positions held back last: by then this run has shown whether Gundi accepts anything.
        ordered = sorted(vehicles, key=lambda vehicle: vehicle.id in was_held)
        observations = [(vehicle, _observation(vehicle, self.config.subject_type)) for vehicle in ordered]
        complete = True
        try:
            for start in range(0, len(observations), OBSERVATIONS_BATCH_SIZE):
                batch = observations[start:start + OBSERVATIONS_BATCH_SIZE]
                accepted: List[Vehicle] = []
                refused: List[Vehicle] = []
                try:
                    await self._post(batch, accepted, refused)
                    if refused and not self.sent:
                        raise self.refusal
                finally:
                    answered = list(accepted)
                    skipped = []
                    if refused and self.sent:
                        for vehicle in refused:
                            if accepted or vehicle.id in was_held:
                                skipped.append(vehicle)
                                held.pop(vehicle.id, None)
                            else:
                                held[vehicle.id] = vehicle.timestamp_ms
                                self.held += 1
                    if skipped:
                        self.rejected += len(skipped)
                        self.refused_vehicles.update((vehicle.id, vehicle.name) for vehicle in skipped)
                        logger.warning("Gundi refused the positions of %s; skipped (HTTP %s; integration %s)",
                                       _listed([_label(vehicle.id, vehicle.name) for vehicle in skipped]),
                                       source_status_code(self.refusal), self.integration_id)
                        answered += skipped
                    if answered:
                        for vehicle in answered:
                            cursors[vehicle.id] = max(cursors.get(vehicle.id, vehicle.timestamp_ms),
                                                      vehicle.timestamp_ms)
                            if vehicle.id in held and held[vehicle.id] <= cursors[vehicle.id]:
                                del held[vehicle.id]
                        await _save(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, cursors, VEHICLES_SOURCE_ID,
                                    "the vehicle cursors")
        except _SendTimeUp:
            complete = False
        except (GundiAPIError, httpx.HTTPError) as e:
            raise _without_observations(e) from None
        finally:
            # A held position is dropped once its vehicle has moved on, or has no new position in this run (no longer
            # listed, or its later positions are skipped), so held entries don't pile up.
            listed = {vehicle.id for vehicle in vehicles}
            held = {vehicle_id: at for vehicle_id, at in held.items()
                    if vehicle_id in listed and at > cursors.get(vehicle_id, at - 1)}
            if held != saved_held:
                await _save(self.integration_id, PULL_OBSERVATIONS_ACTION_ID, held, HELD_SOURCE_ID,
                            "the positions held back")
        return complete

    def new_vehicles(self, vehicles: List[Vehicle], cursors: Dict[str, int], now: float) -> List[Vehicle]:
        now_ms = int(now * 1000)
        new: Dict[str, Vehicle] = {}
        for vehicle in vehicles:
            reason = _drop_reason(vehicle, cursors.get(vehicle.id), now_ms)
            if reason == IN_THE_FUTURE:
                self.future_vehicles[vehicle.id] = vehicle.name
            if reason:
                self.dropped[reason] += 1
                continue
            # The API lists each vehicle once; should a vehicleId repeat, its newest position is kept.
            kept = new.get(vehicle.id)
            if kept is None or vehicle.timestamp_ms > kept.timestamp_ms:
                if kept is not None:
                    self.dropped[AT_OR_BEFORE] += 1
                new[vehicle.id] = vehicle
            else:
                self.dropped[AT_OR_BEFORE] += 1
        return sorted(new.values(), key=lambda vehicle: vehicle.timestamp_ms)

    # Reporting: at most three warnings a run, each at most once a day

    async def _due(self, source_id: str) -> bool:
        """Whether a report is due: not published in the last REPORT_EVERY_SECONDS. Reported if Redis fails."""
        try:
            return not await asyncio.wait_for(state_manager.get_state(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=source_id), REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            logger.exception("Could not check when this was last reported (integration %s); reporting it.",
                             self.integration_id)
            return True

    async def _warn(self, source_id: str, title: str, **data):
        """Publish a warning, then mark it reported for REPORT_EVERY_SECONDS. A warning that isn't published stays
        unmarked, so the next run reports it rather than staying silent for a day."""
        logger.warning("%s (integration %s)", title, self.integration_id)
        try:
            await asyncio.wait_for(log_action_activity(
                integration_id=self.integration_id, action_id=PULL_OBSERVATIONS_ACTION_ID, title=title,
                level=LogLevel.WARNING, data=data or None), REPORT_PUBLISH_TIMEOUT_SECONDS)
        except Exception:
            # The warning is in the log above; failing to publish it must not fail the run.
            logger.exception("Could not publish a warning to the activity log (integration %s)", self.integration_id)
            return
        try:
            await asyncio.wait_for(state_manager.set_if_absent(
                self.integration_id, PULL_OBSERVATIONS_ACTION_ID, ttl_seconds=REPORT_EVERY_SECONDS,
                source_id=source_id), REPORT_STATE_TIMEOUT_SECONDS)
        except Exception:
            # At worst the warning is published once more next run.
            logger.exception("Could not mark a warning as reported (integration %s)", self.integration_id)

    async def report(self, vehicles: VehicleList, failing_unreadable: bool = False):
        """Warn about skipped vehicles. Not about unreadable ones when the run fails for them (one row a problem)."""
        unreadable = vehicles.unreadable + vehicles.no_id
        if unreadable and not failing_unreadable and await self._due(UNREADABLE_REPORT_SOURCE_ID):
            await self._warn(
                UNREADABLE_REPORT_SOURCE_ID,
                f"Bidtrack sent {_plural(unreadable, 'vehicle')} v2 couldn't read; they were skipped, and the rest "
                "was sent",
                unreadable_positions=vehicles.unreadable, vehicles_without_id=vehicles.no_id,
                sample=vehicles.sample, reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h")
        if self.future_vehicles and await self._due(FUTURE_REPORT_SOURCE_ID):
            await self._warn(
                FUTURE_REPORT_SOURCE_ID,
                f"{_plural(len(self.future_vehicles), 'vehicle')} can't be pulled: they report times in the "
                "future, and their positions are skipped until their clocks are fixed",
                vehicles=_listed(sorted(_label(vehicle_id, name) for vehicle_id, name in self.future_vehicles.items())),
                action="Check these vehicles' tracker clocks with Bidtrack.",
                reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h")
        if self.refused_vehicles and await self._due(REFUSED_REPORT_SOURCE_ID):
            await self._warn(
                REFUSED_REPORT_SOURCE_ID,
                f"Gundi refused the positions of {_plural(len(self.refused_vehicles), 'vehicle')}; they were "
                "skipped, and the rest was sent",
                vehicles=_listed(sorted(_label(vehicle_id, name)
                                        for vehicle_id, name in self.refused_vehicles.items())),
                reported=f"at most once every {REPORT_EVERY_SECONDS // 3600} h")


def _without_observations(error: Exception) -> Exception:
    """A failed send's error without the request. The template puts a failed request's body (the observations, driver
    names included) and the error text in the portal's Logs tab. Gundi's answer may quote the observations, so it is
    kept to its status; a timeout or connection error keeps its type and message, which name no data. Either way the
    retry verdict is unchanged."""
    if isinstance(error, GundiAPIError):
        return GundiAPIError(status_code=error.status_code)
    if isinstance(error, httpx.HTTPStatusError):
        return GundiAPIError(status_code=error.response.status_code)
    try:
        return type(error)(str(error))
    except Exception:
        return httpx.TransportError(str(error))


def _label(vehicle_id: str, name: str) -> str:
    """A vehicle as people know it, its registration, with the id Gundi uses for it."""
    return vehicle_id if name == vehicle_id else f"{name} ({vehicle_id})"


def _listed(items: List[str]) -> str:
    """A list cut to LISTED_AT_MOST entries, so one bad day can't make a row or a log line huge."""
    shown = ", ".join(items[:LISTED_AT_MOST])
    return shown + (f" and {len(items) - LISTED_AT_MOST} more" if len(items) > LISTED_AT_MOST else "")


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}{'s' * (count != 1)}"


async def _pause(integration_id: str, error: BidtrackError) -> _Paused:
    """Save a pause, before the run raises, so Pub/Sub's redeliveries of this run find it and end quietly."""
    until = _now() + PAUSE_SECONDS
    saved = await _save(integration_id, PULL_OBSERVATIONS_ACTION_ID, {"until": until, "reason": str(error)},
                        PAUSE_SOURCE_ID, "the pause")
    mapped = _as_integration_error(error)
    if not saved:
        # Without the pause, Pub/Sub's redeliveries (a rate limit is always retryable) would call Bidtrack again at
        # once. A final error stops them; the next scheduled run tries again.
        return _Paused(IntegrationBadResponseError(
            f"{mapped.message}, and the pause couldn't be saved. Not retried: the next scheduled run calls Bidtrack "
            "again.", status_code=FINAL_STATUS))
    message = f"{mapped.message}. No run calls Bidtrack until {_iso(until)} ({PAUSE_SECONDS // 60} min)."
    return _Paused(type(mapped)(message, status_code=mapped.status_code))


async def _pull_observations(integration_id: str, credentials: Credentials, config: PullObservationsConfig,
                             deadline: float, send_by: float) -> dict:
    saved = {source_id: await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id)
             for source_id in (PAUSE_SOURCE_ID, HOLD_SOURCE_ID)}
    now = _now()
    active = [(until, pause) for until, pause in ((_paused_until(pause, now), pause) for pause in saved.values())
              if until is not None]
    if active:
        # The run that hit the problem logged it; a scheduled run, a redelivery or "Run now" ends quietly.
        paused_until, pause = max(active, key=lambda item: item[0])
        logger.info("Integration %s is paused until %s; skipping this run.", integration_id, _iso(paused_until))
        return {"skipped": f"Paused until {_iso(paused_until)}: {pause.get('reason') or 'see the earlier error'}",
                "paused_until": _iso(paused_until)}

    puller = _ObservationsPuller(integration_id, config, send_by)
    # A stale pooled connection fails as BidtrackConnectionError, which is retried on a fresh one.
    async with httpx.AsyncClient(timeout=client.DEFAULT_TIMEOUT) as http:
        session = _Session(integration_id, credentials, http)
        try:
            vehicles = await session.vehicles(deadline)
        except BidtrackRateLimited as e:
            raise (await _pause(integration_id, e)).error from e
        except BidtrackError as e:
            raise _as_integration_error(e) from e

    for source_id, pause in saved.items():
        if pause:
            # A run got through, so the pause is over: clear it, so it isn't read again.
            try:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=source_id)
            except Exception:
                logger.exception("Could not clear the ended pause (integration %s)", integration_id)

    saved_cursors = await _saved_state(integration_id, PULL_OBSERVATIONS_ACTION_ID, VEHICLES_SOURCE_ID)
    cursors = _vehicle_cursors(saved_cursors, _now())
    if len(cursors) < len(saved_cursors):
        logger.warning("Ignored %s saved vehicle cursors that aren't times up to now (integration %s)",
                       len(saved_cursors) - len(cursors), integration_id)
    new = puller.new_vehicles(list(vehicles), cursors, _now())
    # Bidtrack lists vehicles and none can be read: the run fails with one ERROR row below, not a warning too.
    reads_nothing = not vehicles and bool(vehicles.unreadable or vehicles.no_id)
    complete = False
    try:
        complete = await puller.send(new, cursors)
    finally:
        try:
            # each step has its own time limit (REPORT_TIMEOUT_SECONDS in all)
            await puller.report(vehicles, failing_unreadable=reads_nothing)
        except Exception:
            # The report is about the run; it must not fail it, or hide the error that ended it.
            logger.exception("Could not report the skipped vehicles (integration %s)", integration_id)
    if reads_nothing:
        # Not a success with a warning once a day: Bidtrack lists vehicles, and none of them can be sent (a changed
        # date format, say). One ERROR row a run, so the connection turns UNHEALTHY and someone looks.
        listed = vehicles.unreadable + vehicles.no_id
        raise IntegrationBadResponseError(
            f"Bidtrack listed {_plural(listed, 'vehicle')} and v2 couldn't read any of them, so nothing was sent "
            f"({vehicles.unreadable} without a readable time or position, {vehicles.no_id} without a vehicleId). "
            f"Sample: {vehicles.sample or 'none'}", status_code=FINAL_STATUS)
    return {
        "vehicles": len(vehicles) + vehicles.unreadable + vehicles.no_id,
        "observations_sent": puller.sent,
        "observations_rejected": puller.rejected,
        "dropped": dict(puller.dropped),
        "unreadable_positions": vehicles.unreadable,
        "vehicles_without_id": vehicles.no_id,
        "positions_left_for_next_run": 0 if complete else len(new) - puller.sent - puller.rejected - puller.held,
        "positions_held_for_retry": puller.held,
    }


async def _hold_redeliveries(integration_id: str, error: Exception):
    """Skip the failed run's redeliveries for REDELIVERY_HOLD_SECONDS, ending before the next scheduled run, which
    tries again."""
    now = _now()
    next_run = (now // RUN_EVERY_SECONDS + 1) * RUN_EVERY_SECONDS
    until = min(now + REDELIVERY_HOLD_SECONDS, next_run - HOLD_ENDS_BEFORE_NEXT_RUN_SECONDS)
    if until <= now:
        return  # failed just before the next run: holding would skip it
    reason = (f"{str(error)[:client.SAMPLE_LENGTH]} The failed run's redeliveries are skipped; the next scheduled run "
              "tries again.")
    try:
        await asyncio.wait_for(_save(integration_id, PULL_OBSERVATIONS_ACTION_ID, {"until": until, "reason": reason},
                                     HOLD_SOURCE_ID, "the redelivery hold"), REDELIVERY_HOLD_SAVE_TIMEOUT_SECONDS)
    except Exception:
        logger.exception("Could not save the redelivery hold (integration %s)", integration_id)


@action_title("Pull Observations")
@crontab_schedule("*/10 * * * *")
@activity_logger()
async def action_pull_observations(integration: Integration, action_config: PullObservationsConfig):
    """Pull the latest position of every vehicle on the Bidtrack account into Gundi."""
    credentials = _get_credentials(integration)
    integration_id = str(integration.id)
    locked_at = _clock()
    # Not run on the ephemeral path: only the Authentication action is (its config model is executable), and the
    # pull's sends would be refused there anyway.
    if not await state_manager.set_if_absent(
            integration_id, PULL_OBSERVATIONS_ACTION_ID, source_id=RUN_LOCK_SOURCE_ID,
            ttl_seconds=settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS):
        logger.info("A previous pull for integration %s is still running; skipping this run.", integration_id)
        return {"skipped": "A previous pull for this integration is still running."}
    try:
        deadline, send_by = _deadlines(locked_at)
        return await _pull_observations(integration_id, credentials, action_config, deadline, send_by)
    except Exception as e:
        # A rate limit has saved its own, longer pause.
        if is_retryable_failure(e) and not isinstance(e, IntegrationRateLimitError):
            await _hold_redeliveries(integration_id, e)
        raise
    finally:
        try:
            # Only release the lock while it can't expire before the delete is done; past that, a later run may
            # hold it, and deleting it would let a third run overlap that one.
            release_by = settings.MAX_ACTION_EXECUTION_TIME + RUN_LOCK_TTL_MARGIN_SECONDS - RUN_LOCK_RELEASE_SECONDS
            if _clock() - locked_at < release_by:
                await state_manager.delete_state(integration_id, PULL_OBSERVATIONS_ACTION_ID,
                                                 source_id=RUN_LOCK_SOURCE_ID)
        except Exception:
            logger.exception("Could not release the pull lock for integration %s; it expires on its own.",
                             integration_id)
