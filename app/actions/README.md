# Bidtrack connector

Pulls the latest position of every vehicle on a Bidtrack account into Gundi, every 10 minutes. It replaces the Gundi v1
Bidtrack connector. Everything specific to Bidtrack lives in this folder; the rest of the repo is the action-runner
template.

## Settings (portal)

| Action | Field | Notes |
|---|---|---|
| Authentication | Connection URL | Defaults to `https://logins.bidtrack.co.za/restintegration/`. https only, no user name, password, query or fragment. |
| Authentication | Username, Password | Bidtrack's login. The password is a `SecretStr`. |
| Pull Observations | Subject type | Default `truck`, as v1. |

There is no first-run lookback: the API only gives each vehicle's latest position.

## Register the type

```
python -m app.register --slug bidtrack --name "Bidtrack" --schedule "pull_observations:*/10 * * * *"
```

The portal description defaults to the earthranger.com text (`INTEGRATION_TYPE_DESCRIPTION` in `app/settings/base.py`).
The schedule must stay `*/10`: `RUN_EVERY_SECONDS` in `handlers.py` assumes it, and a test checks the two match.

## How a run works

1. Logs in (`POST token`, password grant) only when no saved token is valid. The token is kept for the shorter of its
   lifetime and 24 h, and a refused token costs one new login.
2. Reads `api/vehicles`: one request a run. `lastPosition` is read as South African time and sent as UTC.
3. Sends each vehicle's position only if it is newer than the last one Gundi answered for that vehicle. A position more
   than 5 minutes in the future is skipped.
4. Sends observations to Gundi in batches of 200, saving each vehicle's cursor after each batch.

Every observation carries v1's fields in `additional`, including `driverName` and `driverId` (a team decision).
When a Gundi send fails, the error is re-raised without the request (a Gundi answer with its status only, a timeout
or connection error with its type and message), so observation data never reaches the portal's Logs tab.

## Errors and the Logs tab

- **Bidtrack unreachable or 5xx:** tried 3 times in the run, then the run fails (one ERROR row) and Pub/Sub's
  redeliveries are skipped until a minute before the next tick. An outage is one ERROR row per tick; cdip marks the
  connection unhealthy at 3 in an hour.
- **HTTP 429:** no run calls Bidtrack for 15 minutes.
- **Wrong username or password:** the run fails with a final status (not redelivered, no pause), so a fixed password
  works on the next run.
- **Vehicles that can't be read** (no time, no position, no id): skipped and counted; one warning a day. If no vehicle
  can be read, the run fails instead.
- **Gundi refusing a position:** a refused batch is split to find it. It is skipped at once if Gundi accepted others of
  the same batch; otherwise it is held back once and skipped only if refused again on the next run while others are
  accepted. If Gundi accepts nothing, nothing is skipped and the run fails. Skipped positions get one warning a day.

At most three warnings a run, each at most once a day. The run's result always carries the counts.

## Saved state (Redis, under the integration's keys)

| Key | Holds |
|---|---|
| `bidtrack_token.<hash of URL and username>` | The access token and when it expires |
| `__vehicle_cursors__` | Each vehicle's last position time Gundi answered |
| `__refused_once__` | Positions Gundi refused once, to try again |
| `__pause__` / `__redelivery_hold__` | The 429 pause / the hold after a failed run |
| `__pull_observations_run_lock__` | Held while a pull runs (570 s at most) |
| `__reported__:*` | When each warning was last published (24 h) |

## Known limits

- The draft Test Connection checks the Connection URL against the runner's private-address policy only when
  `EPHEMERAL_BASE_URL_BLOCK_PRIVATE_ADDRESSES` is on in the deployment. Saved connections aren't checked, as the
  runner doesn't check their `base_url` either.
- The access token is saved unencrypted in Redis with no expiry (`set_state` sets no TTL). It is used for at most
  24 h, but stays stored until the next login replaces it, and a changed URL or username leaves the old key behind.
- Cursors of vehicles Bidtrack no longer lists are never removed (a few bytes each).
- Positions held back are sent last, so on an account whose runs keep reaching the send deadline they can wait several
  runs. Nothing is lost: their cursors stay until Gundi answers.
