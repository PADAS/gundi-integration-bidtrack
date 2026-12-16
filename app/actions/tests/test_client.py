"""Tests for the Bidtrack client: requests, answers, errors, and the times Bidtrack writes."""
import traceback
from datetime import datetime, timezone

import httpx
import pytest
import respx

from app.actions import client
from app.actions.client import (
    BidtrackAuthError,
    BidtrackBadResponse,
    BidtrackConnectionError,
    BidtrackRateLimited,
    BidtrackRequestRejected,
    BidtrackTokenRefused,
    Token,
)
from app.actions.tests.fake_bidtrack import ENDPOINT, HOST, PASSWORD, USERNAME, FakeBidtrack

TOKEN_URL = f"{ENDPOINT}token"
VEHICLES_URL = f"{ENDPOINT}api/vehicles"
TOKEN = Token("TOKEN-abc-" + "y" * 40, 86399)


@pytest.fixture
def api():
    fake = FakeBidtrack()
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


def utc(*args):
    return datetime(*args, tzinfo=timezone.utc)


# Times

@pytest.mark.parametrize("text, expected", [
    # As Bidtrack sends it: South African time (UTC+2), no offset. As v1 read it.
    ("2026-12-15T10:00:00", utc(2026, 12, 15, 8, 0, 0)),
    (" 2026-12-15T10:00:00 ", utc(2026, 12, 15, 8, 0, 0)),
    ("2026-12-15 10:00:00", utc(2026, 12, 15, 8, 0, 0)),
    ("2026-01-01T01:30:00", utc(2025, 12, 31, 23, 30, 0)),  # across midnight and the year
    # An offset is honoured; v1 crashed on one (ValueError "Not naive datetime").
    ("2026-12-15T08:00:00Z", utc(2026, 12, 15, 8, 0, 0)),
    ("2026-12-15T10:00:00+02:00", utc(2026, 12, 15, 8, 0, 0)),
    ("2026-12-15T05:00:00-03:00", utc(2026, 12, 15, 8, 0, 0)),
    ("2026-12-15T10:00:00+0200", utc(2026, 12, 15, 8, 0, 0)),  # no colon: Python 3.10 needs one added
    ("2026-12-15T10:00:00+02", utc(2026, 12, 15, 8, 0, 0)),  # hours only, as ISO 8601 allows
    ("2026-12-15T05:30:00-02", utc(2026, 12, 15, 7, 30, 0)),
    ("2026-12-15T05:00:00-0300", utc(2026, 12, 15, 8, 0, 0)),
    # Fractions of a second, any number of decimals.
    ("2026-12-15T10:00:00.5", utc(2026, 12, 15, 8, 0, 0, 500000)),
    ("2026-12-15T10:00:00.1234567", utc(2026, 12, 15, 8, 0, 0, 123456)),
])
def test_times_are_read_as_south_african_unless_they_say_otherwise(text, expected):
    assert client.parse_time(text) == expected


@pytest.mark.parametrize("value", [
    None, "", "  ", "never", 1797321600, True,
    # Day or month first is ambiguous: v1's dateparser read 01/02 as 2 January. Bidtrack sends ISO (probe), so
    # anything else is unreadable rather than guessed.
    "01/02/2026 10:00:00", "02-01-2026 10:00:00", "2026-12-15", "2026-13-15T10:00:00", "2026-12-15T10:00:00.x",
    "2026-12-15T25:00:00",
])
def test_anything_else_is_unreadable(value):
    assert client.parse_time(value) is None


def test_the_local_time_zone_is_utc_plus_2_all_year():
    for month in (1, 7):
        assert datetime(2026, month, 1, tzinfo=client.LOCAL_TIME_ZONE).utcoffset().total_seconds() == 7200


# Vehicles

def vehicle(**fields):
    base = {"vehicleId": 101, "regNo": " ABC123GP           ", "lastPosition": "2026-12-15T10:00:00",
            "latitude": -25.7, "longitude": 28.2, "speed": 40}
    base.update(fields)
    return base


def test_a_vehicle_is_read_as_v1_read_it():
    item = vehicle()
    [parsed] = client.parse_vehicles([item])
    assert parsed.id == "101"
    assert parsed.name == "ABC123GP"  # trimmed: Bidtrack pads regNo to 20 characters
    assert parsed.recorded_at == utc(2026, 12, 15, 8, 0, 0)
    assert parsed.timestamp_ms == int(utc(2026, 12, 15, 8).timestamp() * 1000)
    assert (parsed.latitude, parsed.longitude) == (-25.7, 28.2)
    assert parsed.additional == item and parsed.additional is not item  # the whole record, unchanged


@pytest.mark.parametrize("reg_no", [None, "", "   ", 42])
def test_a_vehicle_without_a_reg_no_is_named_after_its_id(reg_no):
    [parsed] = client.parse_vehicles([vehicle(regNo=reg_no)])
    assert parsed.name == "101"


def test_coordinates_sent_as_text_are_read():
    [parsed] = client.parse_vehicles([vehicle(latitude="-25.7", longitude="28.2")])
    assert (parsed.latitude, parsed.longitude) == (-25.7, 28.2)


@pytest.mark.parametrize("fields", [
    {"lastPosition": None}, {"lastPosition": "never"}, {"latitude": None}, {"longitude": "east"},
    {"latitude": float("nan")}, {"latitude": True},
])
def test_a_vehicle_without_a_usable_time_or_position_is_counted_not_fatal(fields):
    parsed = client.parse_vehicles([vehicle(**fields), vehicle(vehicleId=102)])
    assert [v.id for v in parsed] == ["102"]
    assert parsed.unreadable == 1 and parsed.no_id == 0
    assert '"vehicleId": 101' in parsed.sample


@pytest.mark.parametrize("vehicle_id", [None, "", " ", True])
def test_a_vehicle_without_an_id_is_counted(vehicle_id):
    item = vehicle(vehicleId=vehicle_id)
    if vehicle_id is None:
        del item["vehicleId"]
    parsed = client.parse_vehicles([item])
    assert list(parsed) == [] and parsed.no_id == 1 and parsed.unreadable == 0


def test_an_entry_that_isnt_an_object_is_counted():
    parsed = client.parse_vehicles(["oops", vehicle()])
    assert len(parsed) == 1 and parsed.unreadable == 1 and parsed.sample == '"oops"'


def test_the_sample_is_short_and_holds_only_the_fields_that_matter():
    parsed = client.parse_vehicles([vehicle(lastPosition="x" * 1000, driverName="Jo Bloggs")])
    assert len(parsed.sample) <= client.SAMPLE_LENGTH
    assert "Jo Bloggs" not in parsed.sample


# Login

@pytest.mark.asyncio
async def test_login_posts_the_password_grant_form(api):
    token = await client.login(ENDPOINT, USERNAME, PASSWORD)
    assert api.logins == [{"grant_type": "password", "username": USERNAME, "password": PASSWORD}]
    assert token.access_token.startswith("TOKEN-1-") and token.expires_in == 86399


@pytest.mark.asyncio
async def test_the_endpoint_works_without_its_trailing_slash(api):
    await client.login(ENDPOINT.rstrip("/"), USERNAME, PASSWORD)
    assert len(api.logins) == 1


def test_a_token_never_shows_in_a_repr():
    assert TOKEN.access_token not in repr(TOKEN) and "86399" in repr(TOKEN)


@pytest.mark.asyncio
@pytest.mark.parametrize("expires_in", [None, "soon", 0, -5, True])
async def test_a_missing_or_odd_lifetime_is_none(api, expires_in):
    api.expires_in = expires_in
    assert (await client.login(ENDPOINT, USERNAME, PASSWORD)).expires_in is None


@pytest.mark.asyncio
async def test_a_wrong_password_is_an_auth_error(api):
    with pytest.raises(BidtrackAuthError) as info:
        await client.login(ENDPOINT, USERNAME, "wrong")
    assert info.value.error == "invalid_grant" and info.value.status_code == 400
    assert "The user name or password is incorrect." in str(info.value)
    assert "Check the username and password" in str(info.value)


@pytest.mark.asyncio
async def test_a_401_on_the_token_endpoint_is_an_auth_error(api):
    api.login_answers = [httpx.Response(401, text="no")]
    with pytest.raises(BidtrackAuthError):
        await client.login(ENDPOINT, USERNAME, PASSWORD)


@pytest.mark.asyncio
async def test_a_refusal_that_echoes_the_password_doesnt_repeat_it(api):
    api.login_answers = [httpx.Response(400, json={"error": "invalid_grant",
                                                   "error_description": f"bad password {PASSWORD}"})]
    with pytest.raises(BidtrackAuthError) as info:
        await client.login(ENDPOINT, USERNAME, PASSWORD)
    assert PASSWORD not in str(info.value) and info.value.description is None


@pytest.mark.asyncio
async def test_a_password_echoed_across_the_length_limit_leaves_no_part_of_it(api):
    """Shortened first, the description would keep the password's first characters."""
    description = "x" * (client.SAMPLE_LENGTH - 6) + PASSWORD
    api.login_answers = [httpx.Response(400, json={"error": "invalid_grant", "error_description": description})]
    with pytest.raises(BidtrackAuthError) as info:
        await client.login(ENDPOINT, USERNAME, PASSWORD)
    assert PASSWORD[:6] not in str(info.value) and info.value.description is None


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [
    httpx.Response(400, json={"error": "unsupported_grant_type"}),  # not an OAuth password-grant endpoint
    httpx.Response(400, text="<html>bad request</html>"),
    httpx.Response(404, text="not found"),
])
async def test_other_refusals_arent_wrong_credentials(api, answer):
    api.login_answers = [answer]
    with pytest.raises(BidtrackRequestRejected) as info:
        await client.login(ENDPOINT, USERNAME, PASSWORD)
    assert info.value.status_code == answer.status_code


@pytest.mark.asyncio
async def test_a_server_error_says_so(api):
    api.login_answers = [httpx.Response(503, text="down")]
    with pytest.raises(BidtrackRequestRejected, match="server error: HTTP 503"):
        await client.login(ENDPOINT, USERNAME, PASSWORD)


@pytest.mark.asyncio
async def test_a_429_is_a_rate_limit(api):
    api.login_answers = [httpx.Response(429)]
    with pytest.raises(BidtrackRateLimited):
        await client.login(ENDPOINT, USERNAME, PASSWORD)


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, reason", [
    (httpx.Response(200, text="<html>login page</html>"), "not JSON"),
    (httpx.Response(200, json={"token_type": "bearer"}), "no access token"),
    (httpx.Response(200, json={"access_token": "  "}), "no access token"),
    (httpx.Response(200, json=["x"]), "no access token"),
])
async def test_an_accepted_login_without_a_token_is_a_bad_response(api, answer, reason):
    api.login_answers = [answer]
    with pytest.raises(BidtrackBadResponse, match=reason):
        await client.login(ENDPOINT, USERNAME, PASSWORD)


# Vehicles

@pytest.mark.asyncio
async def test_the_vehicle_list_sends_the_bearer_token(api):
    token = await client.login(ENDPOINT, USERNAME, PASSWORD)
    api.add(101, 1797321600 - 60)
    vehicles = await client.get_vehicles(ENDPOINT, token)
    assert api.vehicle_requests == [f"Bearer {token.access_token}"]
    assert [v.id for v in vehicles] == ["101"]


@pytest.mark.asyncio
async def test_an_unknown_token_is_refused(api):
    with pytest.raises(BidtrackTokenRefused):
        await client.get_vehicles(ENDPOINT, TOKEN)


@pytest.mark.asyncio
@pytest.mark.parametrize("status, error", [(429, BidtrackRateLimited), (500, BidtrackRequestRejected),
                                           (403, BidtrackRequestRejected)])
async def test_vehicle_list_errors(api, status, error):
    api.vehicle_answers = [httpx.Response(status, text="no")]
    with pytest.raises(error):
        await client.get_vehicles(ENDPOINT, TOKEN)


@pytest.mark.asyncio
@pytest.mark.parametrize("answer, reason", [
    (httpx.Response(200, text="<html>maintenance</html>"), "not JSON"),
    (httpx.Response(200, json={"vehicles": []}), "expected a list"),
])
async def test_an_unreadable_vehicle_list_is_a_bad_response(api, answer, reason):
    api.vehicle_answers = [answer]
    with pytest.raises(BidtrackBadResponse, match=reason):
        await client.get_vehicles(ENDPOINT, TOKEN)


@pytest.mark.asyncio
async def test_an_empty_list_is_no_vehicles(api):
    api.vehicle_answers = [httpx.Response(200, json=[])]
    vehicles = await client.get_vehicles(ENDPOINT, TOKEN)
    assert list(vehicles) == [] and vehicles.unreadable == 0


# Connection errors carry no request, so no secret

@pytest.mark.asyncio
@pytest.mark.parametrize("call", ["login", "vehicles"])
async def test_connection_errors_hold_no_secret(api, call):
    api.login_answers = [httpx.ConnectTimeout("timed out")]
    api.vehicle_answers = [httpx.ReadTimeout("timed out")]
    with pytest.raises(BidtrackConnectionError) as info:
        if call == "login":
            await client.login(ENDPOINT, USERNAME, PASSWORD)
        else:
            await client.get_vehicles(ENDPOINT, TOKEN)
    assert info.value.__context__ is None and info.value.__cause__ is None
    text = "".join(traceback.format_exception(info.value))
    assert PASSWORD not in text and TOKEN.access_token not in text
    assert not info.value.invalid_url


@pytest.mark.asyncio
async def test_an_unsupported_scheme_says_the_url_is_unusable():
    with pytest.raises(BidtrackConnectionError) as info:
        await client.login("ftp://bidtrack.example.test/", USERNAME, PASSWORD)
    assert info.value.invalid_url


@pytest.mark.asyncio
async def test_an_invalid_url_says_so(api):
    api.login_answers = [httpx.InvalidURL("bad")]
    with pytest.raises(BidtrackConnectionError) as info:
        await client.login(ENDPOINT, USERNAME, PASSWORD)
    assert info.value.invalid_url and info.value.__context__ is None
