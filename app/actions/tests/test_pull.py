"""Tests for the Pull Observations action.

The fake Bidtrack API (fake_bidtrack.py) serves vehicles the way a probe of the live API saw them on 2026-12-16.
"""
import logging
import traceback
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import respx
import stamina
from gundi_client_v2.errors import GundiAPIError

from app.actions import handlers
from app.actions.configurations import PullObservationsConfig
from app.actions.tests.fake_bidtrack import (
    AUTH,
    DAY,
    ENDPOINT,
    HOST,
    MINUTE,
    NOW,
    PASSWORD,
    FakeBidtrack,
    InMemoryState,
    iso,
)
from app.services.errors import (
    IntegrationAuthError,
    IntegrationBadResponseError,
    IntegrationConnectionError,
    IntegrationError,
    IntegrationRateLimitError,
)
from app.services.retry_policies import is_retryable_failure

# Fixtures


@pytest.fixture(autouse=True)
def no_retry_waits():
    stamina.set_testing(True, attempts=3)
    yield
    stamina.set_testing(False)


@pytest.fixture
def api(mocker):
    fake = FakeBidtrack()
    mocker.patch.object(handlers, "_clock", side_effect=lambda: fake.clock)
    mocker.patch.object(handlers, "_now", side_effect=lambda: fake.now)
    with respx.mock(base_url=HOST, assert_all_called=False) as mock:
        mock.route().mock(side_effect=fake.handle)
        yield fake


@pytest.fixture
def state(mocker):
    store = InMemoryState()
    mocker.patch.object(handlers, "state_manager", store)
    return store


@pytest.fixture
def sent(mocker):
    return mocker.patch.object(handlers, "send_observations_to_gundi", new_callable=AsyncMock, return_value={})


@pytest.fixture
def warnings(mocker):
    return mocker.patch.object(handlers, "log_action_activity", new_callable=AsyncMock)


@pytest.fixture(autouse=True)
def activity(mocker):
    return mocker.patch("app.services.activity_logger.publish_event", new_callable=AsyncMock)


@pytest.fixture
def integration():
    return SimpleNamespace(id=uuid.uuid4(), base_url="",
                           configurations=[SimpleNamespace(action=SimpleNamespace(value="auth"), data=dict(AUTH))])


async def pull(integration, **config):
    return await handlers.action_pull_observations(integration=integration,
                                                   action_config=PullObservationsConfig(**config))


def observations(sent):
    return [o for call in sent.call_args_list for o in call.kwargs["observations"]]


def sent_vehicles(sent):
    return [o["source"] for o in observations(sent)]


def titles(warnings):
    return [call.kwargs["title"] for call in warnings.call_args_list]


def gundi_error(status):
    return GundiAPIError(status_code=status, detail=f"HTTP {status}")


def refuse(*ids, status=400):
    """A Gundi that refuses any request holding a position of one of `ids`."""
    async def send(observations, integration_id):
        if any(o["source"] in ids for o in observations):
            raise gundi_error(status)
        return {}
    return send


def cursors(state, integration):
    return state.get(integration, handlers.VEHICLES_SOURCE_ID)


# The observation

@pytest.mark.asyncio
async def test_a_vehicle_becomes_one_observation_as_v1_shaped_it(api, state, sent, warnings, integration):
    api.add(101, "2026-12-15T09:50:00", reg_no=" ABC123GP           ", lat=-25.7, lon=28.2)

    result = await pull(integration)

    [observation] = observations(sent)
    assert observation == {
        "source": "101",
        "source_name": "ABC123GP",
        # v1 got its subject type from Gundi v1's device-group settings; v2 sends the connection's, truck by default.
        "subject_type": "truck",
        "type": "tracking-device",
        # Johannesburg time (UTC+2), as v1 read it.
        "recorded_at": "2026-12-15T07:50:00+00:00",
        "location": {"lat": -25.7, "lon": 28.2},
        # The whole vehicle record, unchanged, as v1.
        "additional": api.vehicles[101],
    }
    assert result["observations_sent"] == 1 and result["vehicles"] == 1
    assert sent.call_args.kwargs["integration_id"] == str(integration.id)
    assert warnings.call_count == 0


@pytest.mark.asyncio
async def test_the_connections_subject_type_is_sent(api, state, sent, warnings, integration):
    api.add(101, NOW - MINUTE)
    await pull(integration, subject_type="Car")
    assert observations(sent)[0]["subject_type"] == "car"


@pytest.mark.asyncio
@pytest.mark.parametrize("reg_no", ["", "   "])
async def test_a_vehicle_without_a_reg_no_is_named_after_its_id(api, state, sent, warnings, integration, reg_no):
    api.add(102, NOW - MINUTE, reg_no=reg_no)
    await pull(integration)
    assert observations(sent)[0]["source_name"] == "102"


@pytest.mark.asyncio
async def test_a_time_with_an_offset_is_read(api, state, sent, warnings, integration):
    api.add(101, "2026-12-15T07:55:00Z")
    api.add(102, "2026-12-15T09:56:00+02:00")
    await pull(integration)
    assert sorted(o["recorded_at"] for o in observations(sent)) == [
        "2026-12-15T07:55:00+00:00", "2026-12-15T07:56:00+00:00"]


# Which positions are sent

@pytest.mark.asyncio
async def test_each_run_sends_each_vehicles_latest_position(api, state, sent, warnings, integration):
    for n in (101, 102, 103):
        api.add(n, NOW - n)
    result = await pull(integration)
    assert sorted(sent_vehicles(sent)) == ["101", "102", "103"] and result["observations_sent"] == 3


@pytest.mark.asyncio
async def test_the_first_run_sends_old_positions_too_as_v1(api, state, sent, warnings, integration):
    """v1 sends every vehicle's latest position, however old; EarthRanger keeps the newest per subject."""
    api.add(101, NOW - 90 * DAY)
    await pull(integration)
    assert sent_vehicles(sent) == ["101"]


@pytest.mark.asyncio
async def test_an_unchanged_position_isnt_sent_again(api, state, sent, warnings, integration):
    api.add(101, NOW - MINUTE)
    await pull(integration)
    api.now = NOW + 10 * MINUTE
    result = await pull(integration)
    assert sent_vehicles(sent) == ["101"]
    assert result["dropped"]["unchanged"] == 1 and result["observations_sent"] == 0


@pytest.mark.asyncio
async def test_a_vehicles_new_position_is_sent_next_run(api, state, sent, warnings, integration):
    api.add(101, NOW - MINUTE)
    api.add(102, NOW - 2 * MINUTE)
    await pull(integration)
    api.now = NOW + 10 * MINUTE
    api.add(101, NOW + 9 * MINUTE, lat=-25.8)
    await pull(integration)
    assert [(o["source"], o["recorded_at"]) for o in observations(sent)] == [
        ("102", iso(NOW - 2 * MINUTE)), ("101", iso(NOW - MINUTE)), ("101", iso(NOW + 9 * MINUTE))]


@pytest.mark.asyncio
async def test_a_position_older_than_the_last_one_sent_is_skipped(api, state, sent, warnings, integration):
    """A tracker whose clock was reset."""
    api.add(101, NOW - MINUTE)
    await pull(integration)
    api.now = NOW + 10 * MINUTE
    api.add(101, NOW - DAY)
    result = await pull(integration)
    assert sent_vehicles(sent) == ["101"] and result["dropped"]["at_or_before"] == 1
    assert cursors(state, integration)["101"] == (NOW - MINUTE) * 1000


@pytest.mark.asyncio
async def test_an_empty_vehicle_list_completes_without_sending(api, state, sent, warnings, integration):
    result = await pull(integration)
    assert sent.call_count == 0
    assert result["vehicles"] == 0 and result["observations_sent"] == 0 and result["positions_left_for_next_run"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("order", ["older first", "newer first"])
async def test_a_repeated_vehicle_id_sends_its_newest_position_once(api, state, sent, warnings, integration,
                                                                   order):
    api.add(101, NOW - 2 * MINUTE)
    older = dict(api.vehicles[101])
    api.add(101, NOW - MINUTE)
    api.raw = [older, api.vehicles[101]] if order == "older first" else [api.vehicles[101], older]
    result = await pull(integration)
    assert [o["recorded_at"] for o in observations(sent)] == [iso(NOW - MINUTE)]
    assert result["dropped"]["at_or_before"] == 1


# Future times

@pytest.mark.asyncio
async def test_a_date_in_the_future_is_skipped_and_doesnt_block_the_vehicle(api, state, sent, warnings, integration):
    api.add(101, NOW + 3 * DAY)
    result = await pull(integration)
    assert sent.call_count == 0 and result["dropped"]["in_the_future"] == 1
    assert "101" not in (cursors(state, integration) or {})  # a future position sets no cursor
    api.now = NOW + 10 * MINUTE
    api.add(101, NOW + 10 * MINUTE)
    await pull(integration)
    assert sent_vehicles(sent) == ["101"]


@pytest.mark.asyncio
async def test_a_position_slightly_ahead_is_sent_but_cant_hold_the_vehicle_back(api, state, sent, warnings,
                                                                               integration):
    api.add(101, NOW + 3 * MINUTE)
    api.add(102, NOW + 5 * MINUTE)
    await pull(integration)
    assert sorted(sent_vehicles(sent)) == ["101", "102"]
    assert cursors(state, integration)["101"] <= (NOW + 5 * MINUTE) * 1000
    # Served again while still ahead of now: not sent twice.
    api.now = NOW + MINUTE
    await pull(integration)
    assert sent.call_count == 1
    # The next position, dated after it, is sent.
    api.add(101, NOW + 4 * MINUTE)
    await pull(integration)
    assert sent_vehicles(sent)[-1] == "101" and observations(sent)[-1]["recorded_at"] == iso(NOW + 4 * MINUTE)


@pytest.mark.asyncio
async def test_a_saved_cursor_beyond_the_tolerance_is_ignored(api, state, sent, warnings, integration):
    """Capped instead, it would still be after every real position and hold the vehicle back."""
    state.put(integration, handlers.VEHICLES_SOURCE_ID, {"101": (NOW + 30 * MINUTE) * 1000,
                                                        "102": (NOW + 6 * MINUTE) * 1000})
    api.add(101, NOW - MINUTE)  # a real position, before the damaged saved time
    api.add(102, NOW + 6 * MINUTE)  # a cursor 6 min ahead was a position within the tolerance then: kept
    await pull(integration)
    assert sent_vehicles(sent) == ["101"]


@pytest.mark.asyncio
@pytest.mark.parametrize("ahead, sent_it", [(5 * MINUTE, True), (5 * MINUTE + 1, False), (6 * MINUTE, False)])
async def test_the_future_tolerance_is_5_minutes(api, state, sent, warnings, integration, ahead, sent_it):
    api.add(101, NOW + ahead)
    result = await pull(integration)
    assert (sent_vehicles(sent) == ["101"]) is sent_it
    assert result["dropped"]["in_the_future"] == (0 if sent_it else 1)


@pytest.mark.asyncio
async def test_vehicles_reporting_future_times_are_warned_about_once_a_day(api, state, sent, warnings, integration):
    api.add(101, NOW + DAY)
    await pull(integration)
    assert titles(warnings) == ["1 vehicle can't be pulled: they report times in the future, and their positions "
                                "are skipped until their clocks are fixed"]
    assert warnings.call_args.kwargs["data"]["vehicles"] == "CA101 (101)"  # its registration, with its id
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert warnings.call_count == 1
    state.expire_reports()
    await pull(integration)
    assert warnings.call_count == 2


# Saved cursors, read defensively

@pytest.mark.asyncio
async def test_damaged_vehicle_cursors_are_ignored(api, state, sent, warnings, integration):
    for n in (101, 102, 103):
        api.add(n, NOW - MINUTE)
    state.put(integration, handlers.VEHICLES_SOURCE_ID, {
        "101": (NOW + 30 * DAY) * 1000,  # far in the future: would hold the vehicle back for a month
        "102": "x",
        "103": (NOW - 10 * MINUTE) * 1000,
    })
    await pull(integration)
    assert sorted(sent_vehicles(sent)) == ["101", "102", "103"]


@pytest.mark.asyncio
@pytest.mark.parametrize("saved", [["junk"], "x", {"101": float("-inf"), "102": float("nan")}, {"101": True}])
async def test_vehicle_cursors_that_cant_be_read_are_ignored(api, state, sent, warnings, integration, saved):
    api.add(101, NOW - MINUTE)
    state.put(integration, handlers.VEHICLES_SOURCE_ID, saved)
    await pull(integration)
    assert sent_vehicles(sent) == ["101"]


# Bad vehicles are skipped, the rest is sent

@pytest.mark.asyncio
@pytest.mark.parametrize("fields, counted", [
    ({"lastPosition": None}, "unreadable_positions"),
    ({"lastPosition": "never"}, "unreadable_positions"),
    ({"lastPosition": "01/02/2026 10:00:00"}, "unreadable_positions"),  # ambiguous: never guessed
    ({"latitude": None}, "unreadable_positions"),
    ({"vehicleId": None}, "vehicles_without_id"),
    ({"regNo": None}, None),  # sent, named after its id
])
async def test_a_bad_vehicle_is_skipped_not_the_whole_run(api, state, sent, warnings, integration, fields, counted):
    for n in (101, 102, 103):
        api.add(n, NOW - MINUTE)
    api.vehicles[102].update(fields)
    result = await pull(integration)
    if counted:
        assert sorted(sent_vehicles(sent)) == ["101", "103"] and result[counted] == 1
    else:
        assert sorted(sent_vehicles(sent)) == ["101", "102", "103"]
    assert result["vehicles"] == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("lat, lon, reason", [
    (0, 0, "zero_position"), (95, 28.2, "out_of_range"), (-25.7, 200, "out_of_range"),
])
async def test_a_bad_position_is_skipped_and_counted(api, state, sent, warnings, integration, lat, lon, reason):
    api.add(102, NOW - MINUTE, lat=lat, lon=lon)
    api.add(101, NOW - MINUTE)
    result = await pull(integration)
    assert sent_vehicles(sent) == ["101"] and result["dropped"][reason] == 1


@pytest.mark.asyncio
async def test_unreadable_vehicles_are_warned_about_once_a_day(api, state, sent, warnings, integration):
    api.add(101, NOW - MINUTE)
    api.add(102, None)
    api.add(103, NOW - MINUTE)
    api.vehicles[103]["vehicleId"] = None
    await pull(integration)
    assert titles(warnings) == ["Bidtrack sent 2 vehicles v2 couldn't read; they were skipped, and the rest was sent"]
    data = warnings.call_args.kwargs["data"]
    assert (data["unreadable_positions"], data["vehicles_without_id"]) == (1, 1)
    assert "Main Rd" not in str(data)  # the sample holds only the fields that matter
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert warnings.call_count == 1


@pytest.mark.asyncio
async def test_a_warning_that_cant_be_published_is_reported_next_run(api, state, sent, warnings, integration,
                                                                     mocker):
    """A slow first warning doesn't cut off the second, and neither stays silent for a day."""
    import asyncio
    mocker.patch.object(handlers, "REPORT_PUBLISH_TIMEOUT_SECONDS", 0.01)
    api.add(101, NOW - MINUTE)
    api.add(102, None)  # unreadable
    api.add(103, NOW + DAY)  # in the future
    calls = []

    async def publish(**kwargs):
        calls.append(kwargs["title"])
        if len(calls) == 1:
            await asyncio.sleep(1)  # the first warning times out
    warnings.side_effect = publish
    await pull(integration)
    assert [title.split()[1] for title in calls] == ["sent", "vehicle"]  # the second was still published
    assert state.get(integration, handlers.UNREADABLE_REPORT_SOURCE_ID) is None  # unmarked
    assert state.get(integration, handlers.FUTURE_REPORT_SOURCE_ID) == 1
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert len(calls) == 3 and calls[2].startswith("Bidtrack sent 1 vehicle")


@pytest.mark.asyncio
async def test_a_warning_is_marked_reported_only_after_it_is_published(api, state, sent, warnings, integration):
    """A run cut off mid-publish (crash, cancel) mustn't silence the warning for a day."""
    import asyncio
    api.add(101, NOW - MINUTE)
    api.add(102, None)  # unreadable
    marked_while_publishing = []

    async def cut_off(**kwargs):
        marked_while_publishing.append(state.get(integration, handlers.UNREADABLE_REPORT_SOURCE_ID))
        raise asyncio.CancelledError
    warnings.side_effect = cut_off
    with pytest.raises(asyncio.CancelledError):
        await pull(integration)
    assert marked_while_publishing == [None]
    assert state.get(integration, handlers.UNREADABLE_REPORT_SOURCE_ID) is None
    warnings.side_effect = None
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert titles(warnings)[-1].startswith("Bidtrack sent 1 vehicle")
    assert state.get(integration, handlers.UNREADABLE_REPORT_SOURCE_ID) == 1


@pytest.mark.asyncio
async def test_a_warning_whose_mark_cant_be_saved_is_still_published(api, state, sent, warnings, integration,
                                                                     mocker):
    api.add(101, NOW - MINUTE)
    api.add(102, None)  # unreadable
    set_if_absent = state.set_if_absent

    async def no_report_marks(integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        if source_id.startswith("__reported__"):
            raise RuntimeError("redis down")
        return await set_if_absent(integration_id, action_id, ttl_seconds=ttl_seconds, source_id=source_id)
    mocker.patch.object(state, "set_if_absent", no_report_marks)
    result = await pull(integration)
    assert titles(warnings) == ["Bidtrack sent 1 vehicle v2 couldn't read; they were skipped, and the rest was sent"]
    assert result["observations_sent"] == 1


@pytest.mark.asyncio
async def test_a_long_list_of_vehicles_is_cut_in_the_warning(api, state, sent, warnings, integration):
    for n in range(60):
        api.add(1000 + n, NOW + DAY)
    await pull(integration)
    listed = warnings.call_args.kwargs["data"]["vehicles"]
    assert listed.endswith(" and 10 more") and listed.count("(") == 50
    assert titles(warnings)[0].startswith("60 vehicles can't be pulled")


@pytest.mark.asyncio
async def test_a_run_that_can_read_no_vehicle_fails_rather_than_succeeding(api, state, sent, warnings, integration):
    """A run that can read nothing must not report success. Here, a changed date format, say."""
    for n in (101, 102, 103):
        api.add(n, "16/12/2026 10:00:00")
    with pytest.raises(IntegrationBadResponseError, match="listed 3 vehicles and v2 couldn't read any") as error:
        await pull(integration)
    assert not is_retryable_failure(error.value) and "16/12/2026" in str(error.value)  # the sample says why
    assert titles(warnings) == []  # the ERROR row says it all: one row a problem, not a warning too
    # Every run fails while it lasts (one ERROR row each, so the connection turns UNHEALTHY).
    api.now = NOW + 10 * MINUTE
    with pytest.raises(IntegrationBadResponseError):
        await pull(integration)
    assert warnings.call_count == 0
    # Once some vehicles can be read again, the rest are warned about.
    api.add(104, NOW + 9 * MINUTE)
    api.now = NOW + 20 * MINUTE
    await pull(integration)
    assert titles(warnings) == ["Bidtrack sent 3 vehicles v2 couldn't read; they were skipped, and the rest was sent"]


@pytest.mark.asyncio
async def test_some_vehicles_unreadable_is_a_warning_not_a_failure(api, state, sent, warnings, integration):
    api.add(101, NOW - MINUTE)
    api.add(102, None)
    result = await pull(integration)
    assert result["observations_sent"] == 1 and warnings.call_count == 1


@pytest.mark.asyncio
async def test_at_most_two_warning_rows_a_run_without_refusals(api, state, sent, warnings, integration):
    """40 vehicles, 15 of them malformed."""
    for n in range(40):
        api.add(1000 + n, NOW - MINUTE)
    for n in range(5):
        api.vehicles[1000 + n]["lastPosition"] = None
        api.vehicles[1010 + n]["vehicleId"] = None
        api.vehicles[1020 + n]["lastPosition"] = "2027-12-15T10:00:00"  # a year ahead
    await pull(integration)
    assert warnings.call_count == 2
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert warnings.call_count == 2


# Gundi refusing observations: split, skip the refused one

@pytest.mark.asyncio
async def test_an_observation_gundi_refuses_is_skipped_and_the_rest_sent(api, state, sent, warnings, integration):
    for n in range(1, 6):
        api.add(n, NOW - n * MINUTE)
    sent.side_effect = refuse("3")

    result = await pull(integration)

    accepted = [o["source"] for call in sent.call_args_list if not any(
        o["source"] == "3" for o in call.kwargs["observations"]) for o in call.kwargs["observations"]]
    assert sorted(accepted) == ["1", "2", "4", "5"]
    assert result["observations_sent"] == 4 and result["observations_rejected"] == 1
    # Refused on its own: its cursor moves, so it isn't refused again every run. Its next position replaces it.
    assert "3" in cursors(state, integration)
    sent.reset_mock()
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert sent.call_count == 0


@pytest.mark.asyncio
async def test_gundi_refusing_every_position_skips_none(api, state, sent, warnings, integration):
    """Likely Gundi's fault (its configuration, say), not the data's: nothing is skipped for good."""
    for n in range(1, 4):
        api.add(n, NOW - n * MINUTE)
    sent.side_effect = gundi_error(400)
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert not cursors(state, integration)
    sent.side_effect = None
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert sorted(sent_vehicles(sent)[-3:]) == ["1", "2", "3"]


@pytest.mark.asyncio
async def test_gundi_refusing_every_position_past_the_split_budget_skips_none(api, state, sent, warnings,
                                                                             integration, mocker):
    mocker.patch.object(handlers, "GUNDI_SPLIT_REQUESTS_PER_RUN", 2)
    for n in range(1, 6):
        api.add(n, NOW - n * MINUTE)
    sent.side_effect = gundi_error(422)
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert not cursors(state, integration)
    assert sent.call_count <= 1 + 2  # the batch, then one split into halves


@pytest.mark.asyncio
async def test_a_lone_position_gundi_refuses_ends_the_run_and_isnt_skipped(api, state, sent, warnings, integration):
    """With cursors, a run often sends one position: if Gundi refuses everything, that one mustn't be lost."""
    api.add(1, NOW - MINUTE)
    sent.side_effect = refuse("1")
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert not cursors(state, integration)
    sent.side_effect = None
    await pull(integration)
    assert sent_vehicles(sent)[-1] == "1"


def accept_then_refuse(accepted_calls):
    """A Gundi that accepts its first `accepted_calls` requests, then refuses every one (a mid-run fault)."""
    calls = []

    async def send(observations, integration_id):
        calls.append(observations)
        if len(calls) > accepted_calls:
            raise gundi_error(400)
        return {}
    return send


@pytest.mark.asyncio
async def test_gundi_refusing_everything_mid_run_loses_no_position(api, state, sent, warnings, integration, mocker):
    """Accepted earlier in the run is weak evidence: the refused positions are held back once, not skipped."""
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 1)
    for n in (1, 2, 3):
        api.add(n, NOW - (4 - n) * MINUTE)  # sent oldest first: 1, then 2 and 3
    sent.side_effect = accept_then_refuse(1)
    result = await pull(integration)
    assert (result["observations_sent"], result["observations_rejected"], result["positions_held_for_retry"]) == \
        (1, 0, 2)
    assert sorted(cursors(state, integration)) == ["1"]
    assert titles(warnings) == []
    sent.side_effect = None  # Gundi is back
    api.now = NOW + 10 * MINUTE
    result = await pull(integration)
    assert sorted(sent_vehicles(sent)[-2:]) == ["2", "3"] and result["observations_rejected"] == 0
    assert sorted(cursors(state, integration)) == ["1", "2", "3"]
    assert not state.get(integration, handlers.HELD_SOURCE_ID)


@pytest.mark.asyncio
async def test_a_position_refused_in_two_runs_is_skipped_and_warned_about(api, state, sent, warnings, integration,
                                                                          mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 1)
    api.add(1, NOW - 2 * MINUTE)
    api.add(2, NOW - MINUTE)
    sent.side_effect = refuse("2")
    result = await pull(integration)
    assert (result["observations_rejected"], result["positions_held_for_retry"]) == (0, 1)
    assert "2" not in cursors(state, integration)
    # Next run: vehicle 1 moved, so Gundi accepts something; vehicle 2's same position is refused again, sent last.
    api.add(1, NOW + 5 * MINUTE)
    api.now = NOW + 10 * MINUTE
    result = await pull(integration)
    assert sent_vehicles(sent)[-2:] == ["1", "2"]
    assert result["observations_rejected"] == 1 and "2" in cursors(state, integration)
    assert titles(warnings) == ["Gundi refused the positions of 1 vehicle; they were skipped, and the rest was sent"]
    assert warnings.call_args.kwargs["data"]["vehicles"] == "CA2 (2)"
    assert not state.get(integration, handlers.HELD_SOURCE_ID)


@pytest.mark.asyncio
async def test_a_held_position_refused_with_nothing_accepted_ends_the_run_and_isnt_skipped(
        api, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 1)
    api.add(1, NOW - 2 * MINUTE)
    api.add(2, NOW - MINUTE)
    sent.side_effect = refuse("2")
    await pull(integration)
    api.now = NOW + 10 * MINUTE  # vehicle 1 unchanged: only the held position is sent
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert "2" not in cursors(state, integration)
    assert list(state.get(integration, handlers.HELD_SOURCE_ID)) == ["2"]  # still held, not skipped


@pytest.mark.asyncio
async def test_a_held_position_is_dropped_once_its_vehicle_moves_on(api, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 1)
    api.add(1, NOW - 2 * MINUTE)
    api.add(2, NOW - MINUTE)
    sent.side_effect = refuse("2")
    await pull(integration)
    assert state.get(integration, handlers.HELD_SOURCE_ID)
    sent.side_effect = None
    api.add(2, NOW + 5 * MINUTE)  # a newer position replaces the held one, and is accepted
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert not state.get(integration, handlers.HELD_SOURCE_ID)
    assert sorted(cursors(state, integration)) == ["1", "2"]


@pytest.mark.asyncio
async def test_a_held_position_is_dropped_once_its_vehicle_isnt_listed(api, state, sent, warnings, integration,
                                                                       mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 1)
    api.add(1, NOW - 2 * MINUTE)
    api.add(2, NOW - MINUTE)
    sent.side_effect = refuse("2")
    await pull(integration)
    assert state.get(integration, handlers.HELD_SOURCE_ID)
    del api.vehicles[2]  # removed from the account
    api.add(1, NOW + 5 * MINUTE)
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert not state.get(integration, handlers.HELD_SOURCE_ID)


def gundi_timeout_with_request(driver):
    """Gundi timing out on every retry: httpx's error, as send_observations_to_gundi re-raises it, holds the request."""
    request = httpx.Request("POST", "https://gundi.example.test/v2/observations/",
                            json=[{"additional": {"driverName": driver}}])
    return httpx.ReadTimeout("timed out", request=request)


@pytest.mark.asyncio
async def test_a_gundi_timeout_puts_no_observation_data_in_the_failure_event(api, state, sent, warnings,
                                                                             integration, mocker):
    from app.services import action_runner
    driver = "Jane Driver"
    api.add(101, NOW - MINUTE, driverName=driver, driverId="D-77")
    sent.side_effect = gundi_timeout_with_request(driver)
    publish = mocker.patch.object(action_runner, "publish_event", AsyncMock())
    with pytest.raises(httpx.ReadTimeout) as raised:
        await pull(integration)
    error = raised.value
    assert is_retryable_failure(error)  # still a connection problem, retried
    try:
        raise error
    except httpx.ReadTimeout as e:
        response = await action_runner._handle_error(e, str(integration.id), "pull_observations")
    published = str([call.kwargs or call.args for call in publish.call_args_list])
    for text in (response.body.decode(), published):
        assert driver not in text and "D-77" not in text


def gundi_error_with_request(status, driver):
    """A GundiAPIError as gundi-client-v2 raises it: chained from httpx's error, which holds the request (the
    observations) and Gundi's answer quoting them."""
    request = httpx.Request("POST", "https://gundi.example.test/v2/observations/",
                            json=[{"additional": {"driverName": driver}}])
    response = httpx.Response(status, request=request, text=f'{{"detail": "bad observation for {driver}"}}')
    try:
        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as cause:
            raise GundiAPIError(status_code=status, detail=response.text) from cause
    except GundiAPIError as error:
        return error


@pytest.mark.asyncio
@pytest.mark.parametrize("status, retryable", [(422, False), (503, True)])
async def test_a_failed_send_puts_no_observation_data_in_the_failure_event(api, state, sent, warnings, integration,
                                                                         mocker, status, retryable):
    from app.services import action_runner
    driver = "Jane Driver"
    api.add(101, NOW - MINUTE, driverName=driver, driverId="D-77")
    sent.side_effect = gundi_error_with_request(status, driver)
    publish = mocker.patch.object(action_runner, "publish_event", AsyncMock())
    with pytest.raises(GundiAPIError) as raised:
        await pull(integration)
    error = raised.value
    assert error.status_code == status and is_retryable_failure(error) is retryable  # the retry verdict is kept
    try:
        raise error
    except GundiAPIError as e:
        response = await action_runner._handle_error(e, str(integration.id), "pull_observations")
    published = str([call.kwargs or call.args for call in publish.call_args_list])
    for text in (response.body.decode(), published, str(error), "".join(traceback.format_exception(
            type(error), error, error.__traceback__))):
        assert driver not in text and "D-77" not in text


@pytest.mark.asyncio
async def test_a_gundi_outage_moves_no_cursor_and_ends_the_run(api, state, sent, warnings, integration):
    api.add(101, NOW - MINUTE)
    sent.side_effect = gundi_error(503)
    with pytest.raises(GundiAPIError):
        await pull(integration)
    assert not cursors(state, integration)
    sent.side_effect = None
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert sent_vehicles(sent)[-1] == "101"


@pytest.mark.asyncio
async def test_a_send_cut_off_by_time_keeps_what_was_answered(api, state, sent, warnings, integration, mocker):
    mocker.patch.object(handlers, "OBSERVATIONS_BATCH_SIZE", 2)
    for n in range(1, 6):
        api.add(n, NOW - n * MINUTE)
    send_by = handlers._deadlines(0.0)[1]

    async def slow(observations, integration_id):
        api.clock = send_by  # the run's time to send is up after this batch
        return {}
    sent.side_effect = slow

    result = await pull(integration)

    assert sent.call_count == 1 and result["positions_left_for_next_run"] == 3
    assert sorted(cursors(state, integration)) == ["4", "5"]  # oldest first
    # The next run sends the rest.
    sent.side_effect = None
    api.clock = 0.0
    api.now = NOW + 10 * MINUTE
    await pull(integration)
    assert sorted(sent_vehicles(sent)[2:]) == ["1", "2", "3"]


# The token

@pytest.mark.asyncio
async def test_login_uses_the_password_grant_and_the_list_the_bearer_token(api, state, sent, warnings, integration):
    await pull(integration)
    assert api.logins == [{"grant_type": "password", "username": "fleet1", "password": PASSWORD}]
    assert api.vehicle_requests == ["Bearer TOKEN-1-" + "x" * 40]


@pytest.mark.asyncio
async def test_the_token_is_kept_between_runs(api, state, sent, warnings, integration):
    await pull(integration)
    api.now = NOW + 2 * 3600
    await pull(integration)
    assert len(api.logins) == 1 and len(api.vehicle_requests) == 2


@pytest.mark.asyncio
async def test_only_the_token_and_its_expiry_are_kept_of_the_login(api, state, sent, warnings, integration):
    """The login's answer echoes the password; none of it but the token is saved."""
    await pull(integration)
    [(key, value)] = [(k, v) for k, v in state.values.items() if k[1] == handlers.TOKEN_ACTION_ID]
    assert set(value) == {"access_token", "expires_at"}
    assert value["expires_at"] == NOW + 86399 - 60
    assert PASSWORD not in str(state.values) and "fleet1" not in key[2]


@pytest.mark.asyncio
@pytest.mark.parametrize("expires_in, kept_for", [(3600, 3600), (172800, 86400), (None, 86400)])
async def test_the_token_is_kept_for_the_shorter_of_a_day_and_its_lifetime(api, state, sent, warnings, integration,
                                                                          expires_in, kept_for):
    api.expires_in = expires_in
    await pull(integration)
    api.now = NOW + kept_for - 61
    await pull(integration)
    assert len(api.logins) == 1
    api.now = NOW + kept_for - 59
    await pull(integration)
    assert len(api.logins) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [{"username": "fleet2"}, {"endpoint": "https://other.example.test/restintegration/"}])
async def test_a_changed_username_or_endpoint_never_reuses_the_old_token(api, state, sent, warnings, integration,
                                                                        change, mocker):
    await pull(integration)
    integration.configurations[0].data = {**AUTH, **change}
    login = mocker.patch.object(handlers.client, "login", new_callable=AsyncMock,
                                return_value=handlers.client.Token("OTHER"))
    mocker.patch.object(handlers.client, "get_vehicles", new_callable=AsyncMock,
                        return_value=handlers.client.VehicleList())
    await pull(integration)
    assert login.call_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("cached", [
    {"access_token": "TOKEN-1-" + "x" * 40, "expires_at": NOW + 3 * DAY},  # further ahead than a token lives
    {"access_token": "TOKEN-1-" + "x" * 40, "expires_at": NOW - 1},
    {"access_token": None, "expires_at": NOW + 3600},
    {"access_token": "  ", "expires_at": NOW + 3600},
    {"access_token": "TOKEN-1-" + "x" * 40, "expires_at": "later"},
    ["junk"],
])
async def test_a_damaged_saved_token_isnt_used(api, state, sent, warnings, integration, cached):
    session = handlers._Session(str(integration.id), handlers._get_credentials(integration))
    state.put(integration, session.cache_key, cached, action_id=handlers.TOKEN_ACTION_ID)
    await pull(integration)
    assert len(api.logins) == 1 and len(api.vehicle_requests) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["token", handlers.VEHICLES_SOURCE_ID, handlers.PAUSE_SOURCE_ID])
async def test_saved_state_that_isnt_json_is_ignored_not_fatal(api, state, sent, warnings, integration, mocker,
                                                              source):
    import json
    read = state.get_state

    async def damaged(integration_id, action_id, source_id="no-source"):
        if source_id == source or (source == "token" and action_id == handlers.TOKEN_ACTION_ID):
            raise json.JSONDecodeError("Expecting value", "{trunc", 1)
        return await read(integration_id, action_id, source_id=source_id)
    mocker.patch.object(state, "get_state", side_effect=damaged)
    api.add(101, NOW - MINUTE)
    result = await pull(integration)
    assert sent_vehicles(sent) == ["101"] and "skipped" not in result


@pytest.mark.asyncio
async def test_an_expired_token_costs_one_login_not_the_run(api, state, sent, warnings, integration):
    """v1 dropped the token and lost the run."""
    api.add(101, NOW - MINUTE)
    await pull(integration)
    api.expire_tokens()
    api.now = NOW + 10 * MINUTE
    api.add(101, NOW + 9 * MINUTE)
    await pull(integration)
    assert len(api.logins) == 2 and len(api.vehicle_requests) == 3
    assert sent_vehicles(sent) == ["101", "101"]


@pytest.mark.asyncio
async def test_a_401_straight_after_a_new_login_ends_the_run_finally(api, state, sent, warnings, integration):
    api.vehicle_answers = [httpx.Response(401, json={"message": "Authorization has been denied for this request."})]
    with pytest.raises(IntegrationBadResponseError) as error:
        await pull(integration)
    assert len(api.logins) == 1 and len(api.vehicle_requests) == 1
    assert error.value.status_code == 400 and not is_retryable_failure(error.value)
    assert "refused the vehicle list" in str(error.value)


@pytest.mark.asyncio
async def test_a_second_401_after_a_new_login_ends_the_run(api, state, sent, warnings, integration):
    await pull(integration)  # a token is kept
    api.now = NOW + 10 * MINUTE
    api.vehicle_answers = [httpx.Response(401)]
    with pytest.raises(IntegrationBadResponseError):
        await pull(integration)
    assert len(api.logins) == 2 and len(api.vehicle_requests) == 3  # one re-login, one repeat, no more


@pytest.mark.asyncio
async def test_no_repeat_after_a_re_login_past_the_deadline(api, state, sent, warnings, integration):
    await pull(integration)
    api.expire_tokens()
    api.now = NOW + 10 * MINUTE

    def late():
        api.clock = handlers._deadlines(0.0)[0]
    api.on_vehicles = late
    with pytest.raises(IntegrationError, match="Ran out of time"):
        await pull(integration)
    assert len(api.vehicle_requests) == 2


# Pauses: HTTP 429 and a refused login

@pytest.mark.asyncio
async def test_a_rate_limited_connection_waits_before_calling_bidtrack_again(api, state, sent, warnings,
                                                                             integration):
    api.vehicle_answers = [httpx.Response(429)]
    with pytest.raises(IntegrationRateLimitError) as error:
        await pull(integration)
    assert is_retryable_failure(error.value)
    assert "until 2026-12-15T08:15:00Z" in str(error.value)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)["until"] == NOW + 15 * MINUTE
    assert len(api.vehicle_requests) == 1  # not retried within the run

    # The run at 10:10 (and any redelivery) ends quietly, without calling Bidtrack.
    api.vehicle_answers = []
    api.now = NOW + 10 * MINUTE
    result = await pull(integration)
    assert result["skipped"].startswith("Paused until 2026-12-15T08:15:00Z")
    assert len(api.vehicle_requests) == 1 and len(api.logins) == 1

    # The run at 10:20 reads normally, and the pause is cleared.
    api.now = NOW + 20 * MINUTE
    await pull(integration)
    assert len(api.vehicle_requests) == 2
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_rate_limit_whose_pause_cant_be_saved_isnt_redelivered(api, state, sent, warnings, integration,
                                                                       mocker):
    """Redelivered, the run would call Bidtrack again at once, while it is rate limiting."""
    save = state.set_state

    async def failing(integration_id, action_id, value, source_id="no-source"):
        if source_id == handlers.PAUSE_SOURCE_ID:
            raise ConnectionError("redis down")
        await save(integration_id, action_id, value, source_id=source_id)
    mocker.patch.object(state, "set_state", side_effect=failing)
    api.vehicle_answers = [httpx.Response(429)]
    with pytest.raises(IntegrationBadResponseError, match="the pause couldn't be saved") as error:
        await pull(integration)
    assert not is_retryable_failure(error.value) and "No run calls" not in str(error.value)


@pytest.mark.asyncio
async def test_a_429_at_login_pauses(api, state, sent, warnings, integration):
    api.login_answers = [httpx.Response(429)]
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)


@pytest.mark.asyncio
async def test_a_refused_login_isnt_redelivered_and_doesnt_pause(api, state, sent, warnings, integration):
    integration.configurations[0].data = {**AUTH, "password": "wrong-pw"}
    with pytest.raises(IntegrationAuthError) as error:
        await pull(integration)
    assert not is_retryable_failure(error.value) and error.value.status_code == 400
    assert "invalid_grant" in str(error.value) and "wrong-pw" not in str(error.value)
    assert len(api.logins) == 1  # not retried within the run
    # No pause: once the password is fixed, the next run (or "Run now") uses it.
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None
    integration.configurations[0].data = dict(AUTH)
    api.now = NOW + 10 * MINUTE
    result = await pull(integration)
    assert "skipped" not in result and len(api.logins) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("pause", [
    {"until": NOW + 2 * 3600},  # further ahead than a pause can be: damaged
    {"until": NOW - 1},
    {"until": "later"},
    ["x"],
])
async def test_a_damaged_or_ended_pause_doesnt_stop_the_run(api, state, sent, warnings, integration, pause):
    state.put(integration, handlers.PAUSE_SOURCE_ID, pause)
    result = await pull(integration)
    assert "skipped" not in result and len(api.vehicle_requests) == 1


# Failures that stop the run, and how Pub/Sub treats them

@pytest.mark.asyncio
async def test_unreachable_is_retried_then_a_retryable_connection_error(api, state, sent, warnings, integration):
    api.login_answers = [httpx.ConnectError("refused")]
    with pytest.raises(IntegrationConnectionError, match="Bidtrack couldn't be reached") as error:
        await pull(integration)
    assert is_retryable_failure(error.value) and len(api.logins) == 3


@pytest.mark.asyncio
async def test_a_server_error_is_retried_then_left_to_pubsub(api, state, sent, warnings, integration):
    api.vehicle_answers = [httpx.Response(500)]
    with pytest.raises(IntegrationBadResponseError, match="server error") as error:
        await pull(integration)
    assert len(api.vehicle_requests) == 3  # stamina's attempts
    assert error.value.status_code == 500 and is_retryable_failure(error.value)


@pytest.mark.asyncio
async def test_a_server_error_that_passes_is_retried_within_the_run(api, state, sent, warnings, integration):
    api.add(101, NOW - MINUTE)
    api.vehicle_answers = [httpx.Response(502), None]
    await pull(integration)
    assert sent_vehicles(sent) == ["101"]


@pytest.mark.asyncio
async def test_an_unreadable_answer_is_final(api, state, sent, warnings, integration):
    api.vehicle_answers = [httpx.Response(200, text="<html>maintenance</html>")]
    with pytest.raises(IntegrationBadResponseError, match="couldn't read") as error:
        await pull(integration)
    assert not is_retryable_failure(error.value) and len(api.vehicle_requests) == 1


@pytest.mark.asyncio
async def test_another_client_error_is_final(api, state, sent, warnings, integration):
    api.vehicle_answers = [httpx.Response(403)]
    with pytest.raises(IntegrationBadResponseError) as error:
        await pull(integration)
    assert error.value.status_code == 403 and not is_retryable_failure(error.value)
    assert len(api.vehicle_requests) == 1  # not retried within the run
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_redirect_is_final(api, state, sent, warnings, integration):
    """A wrong path or a login page: it repeats, and a status below 400 would be redelivered."""
    api.vehicle_answers = [httpx.Response(302, headers={"Location": "/login"})]
    with pytest.raises(IntegrationBadResponseError, match="HTTP 302") as error:
        await pull(integration)
    assert not is_retryable_failure(error.value) and len(api.vehicle_requests) == 1


# Redeliveries: one ERROR row a tick during an outage, not one per redelivery

@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["bidtrack down", "bidtrack 5xx", "gundi 5xx"])
async def test_an_outages_redeliveries_are_skipped_until_the_next_tick(api, state, sent, warnings, integration,
                                                                       failure):
    api.add(101, NOW - MINUTE)
    if failure == "bidtrack down":
        api.vehicle_answers = [httpx.ConnectError("refused")]
    elif failure == "bidtrack 5xx":
        api.vehicle_answers = [httpx.Response(503)]
    else:
        sent.side_effect = gundi_error(503)
    with pytest.raises(Exception) as error:
        await pull(integration)
    assert is_retryable_failure(error.value)
    requests = len(api.vehicle_requests)

    # Pub/Sub's redeliveries, minutes apart: skipped without calling Bidtrack, so no ERROR row each.
    for minutes in (0.2, 1, 3, 4.9):
        api.now = NOW + minutes * MINUTE
        result = await pull(integration)
        assert result["skipped"].startswith("Paused until 2026-12-15T08:05:00Z")
        assert "the next scheduled run tries again" in result["skipped"]
    assert len(api.vehicle_requests) == requests

    # The next scheduled run tries again, and sends.
    api.vehicle_answers = []
    sent.side_effect = None
    api.now = NOW + 10 * MINUTE
    result = await pull(integration)
    assert "skipped" not in result and sent_vehicles(sent)[-1] == "101"
    assert state.get(integration, handlers.HOLD_SOURCE_ID) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("failed_after, held_until", [
    (60, NOW + 6 * MINUTE),  # early: the full 5 minutes
    (400, NOW + 9 * MINUTE),  # late: ends a minute before the next tick, not at 11:40
    (9.5 * MINUTE, None),  # just before the next tick: no hold
])
async def test_a_late_failure_doesnt_skip_the_next_scheduled_run(api, state, sent, warnings, integration,
                                                               failed_after, held_until):
    api.now = NOW + failed_after
    await handlers._hold_redeliveries(str(integration.id), IntegrationConnectionError("Bidtrack couldn't be reached"))
    hold = state.get(integration, handlers.HOLD_SOURCE_ID)
    assert (hold["until"] if hold else None) == held_until
    api.add(101, NOW - MINUTE)
    api.now = NOW + 10 * MINUTE  # the next scheduled run
    result = await pull(integration)
    assert "skipped" not in result and sent_vehicles(sent)[-1] == "101"


@pytest.mark.asyncio
async def test_a_redelivery_failing_between_ticks_holds_only_until_the_next_tick(api, state, sent, warnings,
                                                                                integration):
    api.now = NOW + 7 * MINUTE
    await handlers._hold_redeliveries(str(integration.id), IntegrationConnectionError("Bidtrack couldn't be reached"))
    assert state.get(integration, handlers.HOLD_SOURCE_ID)["until"] == NOW + 9 * MINUTE


@pytest.mark.asyncio
async def test_a_hold_never_shortens_a_rate_limit_pause(api, state, sent, warnings, integration):
    """The hold has its own key: one saved after a 429's pause (a pause read that failed, say) can't replace it."""
    state.put(integration, handlers.PAUSE_SOURCE_ID, {"until": NOW + 15 * MINUTE, "reason": "Rate limited."})
    await handlers._hold_redeliveries(str(integration.id), IntegrationConnectionError("Bidtrack couldn't be reached"))
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)["until"] == NOW + 15 * MINUTE
    api.add(101, NOW - MINUTE)
    api.now = NOW + 10 * MINUTE  # past the hold, inside the pause
    result = await pull(integration)
    assert result["skipped"].startswith("Paused until 2026-12-15T08:15:00Z: Rate limited.")
    assert api.vehicle_requests == []
    api.now = NOW + 16 * MINUTE
    result = await pull(integration)
    assert "skipped" not in result
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None
    assert state.get(integration, handlers.HOLD_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_final_failure_holds_nothing(api, state, sent, warnings, integration):
    """Not redelivered anyway; the next run (or "Run now" after a fix) goes ahead."""
    api.vehicle_answers = [httpx.Response(200, text="<html>")]
    with pytest.raises(IntegrationBadResponseError):
        await pull(integration)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID) is None
    assert state.get(integration, handlers.HOLD_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_a_rate_limit_keeps_its_15_minute_pause(api, state, sent, warnings, integration):
    api.vehicle_answers = [httpx.Response(429)]
    with pytest.raises(IntegrationRateLimitError):
        await pull(integration)
    assert state.get(integration, handlers.PAUSE_SOURCE_ID)["until"] == NOW + 15 * MINUTE


@pytest.mark.asyncio
async def test_a_hold_that_cant_be_saved_still_ends_the_run_with_its_error(api, state, sent, warnings, integration,
                                                                           mocker):
    mocker.patch.object(state, "set_state", side_effect=ConnectionError("redis down"))
    api.vehicle_answers = [httpx.ConnectError("refused")]
    with pytest.raises(IntegrationConnectionError, match="Bidtrack couldn't be reached for the vehicle list"):
        await pull(integration)


# The run lock and the deadline

@pytest.mark.asyncio
async def test_a_run_is_skipped_while_another_holds_the_lock(api, state, sent, warnings, integration):
    state.put(integration, handlers.RUN_LOCK_SOURCE_ID, 1)
    result = await pull(integration)
    assert "skipped" in result and api.logins == [] and api.vehicle_requests == []


@pytest.mark.asyncio
async def test_the_lock_is_released_after_a_run_and_after_a_failure(api, state, sent, warnings, integration):
    await pull(integration)
    assert state.get(integration, handlers.RUN_LOCK_SOURCE_ID) is None
    api.vehicle_answers = [httpx.Response(503)]
    with pytest.raises(IntegrationError):
        await pull(integration)
    assert state.get(integration, handlers.RUN_LOCK_SOURCE_ID) is None


@pytest.mark.asyncio
async def test_the_lock_outlives_the_runners_limit(api, state, sent, warnings, integration):
    seen = {}

    def look():
        seen["ttl"] = state.ttls[(str(integration.id), "pull_observations", handlers.RUN_LOCK_SOURCE_ID)]
    api.on_vehicles = look
    await pull(integration)
    assert seen["ttl"] > handlers.settings.MAX_ACTION_EXECUTION_TIME
    assert seen["ttl"] < handlers.RUN_EVERY_SECONDS  # a killed run's lock is gone by the next tick


@pytest.mark.asyncio
async def test_a_lock_held_past_its_release_time_isnt_deleted(api, state, sent, warnings, integration):
    def slow():
        # Past the time the lock could still be deleted before it expires (and a later run took it).
        api.clock = handlers.settings.MAX_ACTION_EXECUTION_TIME + handlers.RUN_LOCK_TTL_MARGIN_SECONDS
    api.on_vehicles = slow
    await pull(integration)
    assert state.get(integration, handlers.RUN_LOCK_SOURCE_ID) == 1


# Secrets: never in a log, an error or a failure event

def secrets():
    return (PASSWORD, "TOKEN-1-", "TOKEN-2-")


@pytest.mark.asyncio
async def test_no_secret_reaches_the_service_log(api, state, sent, warnings, integration, caplog):
    caplog.set_level(logging.DEBUG)
    api.add(101, NOW - MINUTE)
    await pull(integration)
    api.expire_tokens()
    api.now = NOW + 10 * MINUTE
    await pull(integration)  # a re-login
    api.vehicle_answers = [httpx.ReadTimeout("slow")]
    api.now = NOW + 20 * MINUTE
    with pytest.raises(IntegrationConnectionError):
        await pull(integration)
    assert not [secret for secret in secrets() if secret in caplog.text]
    assert f"HTTP Request: POST {ENDPOINT}token " in caplog.text  # the requests are still logged


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [httpx.Response(500), httpx.ReadTimeout("slow"), httpx.Response(401),
                                    httpx.Response(200, text="not json")])
async def test_no_secret_reaches_a_failure_event(api, state, sent, warnings, integration, activity, mocker, answer):
    """The Failed event carries the whole traceback, chained causes included."""
    from app.services import action_runner
    published = mocker.patch.object(action_runner, "publish_event", new_callable=AsyncMock)
    await pull(integration)  # a token is kept, so the failing run sends it
    api.vehicle_answers = [answer]
    api.now = NOW + 10 * MINUTE
    error = None
    try:
        await pull(integration)
    except Exception as e:  # handled inside the except, as the runner does, so the event carries the traceback
        error = e
        await action_runner._handle_error(e, integration_id=str(integration.id), action_id="pull_observations",
                                          classify_heuristics=True)
    assert error is not None
    events = [call.kwargs["event"].json() for mock in (activity, published) for call in mock.call_args_list]
    traced = "".join(traceback.format_exception(type(error), error, error.__traceback__))
    assert len(published.call_args_list) == 1
    for text in (*events, traced, str(error)):
        assert not [secret for secret in secrets() if secret in text], text


@pytest.mark.asyncio
async def test_a_refused_login_leaks_no_password_to_a_failure_event(api, state, sent, warnings, integration,
                                                                    activity, mocker):
    from app.services import action_runner
    published = mocker.patch.object(action_runner, "publish_event", new_callable=AsyncMock)
    api.login_answers = [httpx.Response(400, json={"error": "invalid_grant",
                                                   "error_description": f"wrong password {PASSWORD}"})]
    try:
        await pull(integration)
    except IntegrationAuthError as e:
        await action_runner._handle_error(e, integration_id=str(integration.id), action_id="pull_observations",
                                          classify_heuristics=True)
    events = [call.kwargs["event"].json() for mock in (activity, published) for call in mock.call_args_list]
    assert events and not [event for event in events if PASSWORD in event]


def test_type_description_defaults_to_the_portal_text():
    from app import settings

    assert settings.INTEGRATION_TYPE_DESCRIPTION == "Vehicle movements from Bidtrack fleet tracking."


def test_the_interval_the_holds_assume_is_the_actions_schedule():
    schedule = handlers.action_pull_observations.crontab_schedule
    every = f"*/{handlers.RUN_EVERY_SECONDS // 60}"
    assert (schedule.minute, schedule.hour, schedule.day_of_month) == (every, "*", "*")


@pytest.mark.asyncio
async def test_an_error_while_splitting_a_refused_batch_doesnt_carry_gundis_refusal(api, state, sent, warnings,
                                                                                    integration):
    """The refusal's text may quote the observations; an error in a half must not carry it as its context, or the
    runner's failure event would print it in the traceback."""
    api.add(101, NOW - MINUTE)
    api.add(102, NOW - MINUTE)
    sent.side_effect = [GundiAPIError(status_code=400, detail="bad observation QUOTED-DATA"), RuntimeError("bug")]
    with pytest.raises(RuntimeError) as raised:
        await pull(integration)
    chain, error = [], raised.value
    while error is not None:
        chain.append(error)
        error = error.__cause__ or error.__context__
    assert not any("QUOTED-DATA" in str(link) for link in chain)
