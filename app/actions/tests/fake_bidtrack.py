"""A fake Bidtrack API, served through respx, the way the API probe of 2026-12-16 saw it."""
import json
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs

import httpx

HOST = "https://bidtrack.example.test"
ENDPOINT = f"{HOST}/restintegration/"
USERNAME = "fleet1"
PASSWORD = "p&ss+w=rd%Zq9"  # characters a form body has to encode
AUTH = {"endpoint": ENDPOINT, "username": USERNAME, "password": PASSWORD}
NOW = 1797321600.0  # 2026-12-15T08:00:00Z
MINUTE = 60
HOUR = 3600
DAY = 24 * HOUR
SAST = timezone(timedelta(hours=2))


def local(epoch_s):
    """An epoch time as Bidtrack writes lastPosition: South African time, no offset."""
    return datetime.fromtimestamp(epoch_s, tz=SAST).strftime("%Y-%m-%dT%H:%M:%S")


def iso(epoch_s):
    return datetime.fromtimestamp(epoch_s, tz=timezone.utc).isoformat()


class FakeBidtrack:
    """The token and api/vehicles endpoints, with failures tests can switch on."""

    def __init__(self):
        self.vehicles = {}  # vehicleId -> the vehicle as the API lists it
        self.raw = None  # a body served as is instead of the vehicles
        self.logins = []  # the form of every login
        self.login_answers = []  # httpx.Response or exception per login, the last repeating; default the real one
        self.vehicle_answers = []  # httpx.Response or exception per vehicles request, the last repeating
        self.tokens = set()
        self.vehicle_requests = []  # the Authorization header of every vehicles request
        self.expires_in = 86399
        self.now = NOW
        self.clock = 0.0
        self.on_vehicles = None

    def add(self, vehicle_id, at, lat=-25.7, lon=28.2, reg_no=None, **extra):
        self.vehicles[vehicle_id] = {
            "vehicleId": vehicle_id,
            "regNo": reg_no if reg_no is not None else f"{'CA' + str(vehicle_id):<20}",
            "description": "Truck", "vehicleCode": "V00001", "groupCode": "G000000001", "status": "Moving",
            "latitude": lat, "longitude": lon, "heading": 90, "speed": 40, "odometer": 1234.5, "fixMode": 3,
            "lastPosition": at if isinstance(at, str) or at is None else local(at),
            "lastODOTime": local(NOW), "location": "Main Rd, Pretoria", "tagId": "", "driverId": None,
            "driverName": "", **extra}

    @staticmethod
    def _next(answers):
        if not answers:
            return None
        return answers.pop(0) if len(answers) > 1 else answers[0]

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/restintegration/token":
            assert request.method == "POST"
            assert request.headers["content-type"] == "application/x-www-form-urlencoded"
            form = {key: values[0] for key, values in parse_qs(request.content.decode()).items()}
            self.logins.append(form)
            answer = self._next(self.login_answers)
            if isinstance(answer, Exception):
                raise answer
            if isinstance(answer, httpx.Response):
                return answer
            if form != {"grant_type": "password", "username": USERNAME, "password": PASSWORD}:
                return httpx.Response(400, json={"error": "invalid_grant",
                                                 "error_description": "The user name or password is incorrect."})
            token = f"TOKEN-{len(self.logins)}-" + "x" * 40
            self.tokens.add(token)
            # As the probe saw it: the answer echoes the account, and holds a password field.
            return httpx.Response(200, json={
                "access_token": token, "token_type": "bearer", "expires_in": self.expires_in,
                "userName": form["username"], "password": form["password"], "companyId": "77",
                "companyName": "Fleet Co", ".issued": "Tue, 15 Dec 2026 08:00:00 GMT",
                ".expires": "Wed, 16 Dec 2026 08:00:00 GMT"})
        assert path == "/restintegration/api/vehicles", path
        assert request.method == "GET"
        authorization = request.headers.get("authorization", "")
        self.vehicle_requests.append(authorization)
        if self.on_vehicles:
            self.on_vehicles()
        answer = self._next(self.vehicle_answers)
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, httpx.Response):
            return answer
        if not authorization.startswith("Bearer ") or authorization[7:] not in self.tokens:
            return httpx.Response(401, json={"message": "Authorization has been denied for this request."},
                                  headers={"WWW-Authenticate": "Bearer"})
        body = self.raw if self.raw is not None else list(self.vehicles.values())
        return httpx.Response(200, json=body)

    def expire_tokens(self):
        self.tokens.clear()


class InMemoryState:
    def __init__(self):
        self.values = {}
        self.ttls = {}

    async def get_state(self, integration_id, action_id, source_id="no-source"):
        return json.loads(json.dumps(self.values.get((integration_id, action_id, source_id), {})))

    async def set_state(self, integration_id, action_id, state, source_id="no-source"):
        self.values[(integration_id, action_id, source_id)] = json.loads(json.dumps(state))

    async def set_if_absent(self, integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in self.values:
            return False
        self.values[key] = 1
        self.ttls[key] = ttl_seconds
        return True

    async def delete_state(self, integration_id, action_id, source_id="no-source"):
        self.values.pop((integration_id, action_id, source_id), None)

    def get(self, integration, source_id, action_id="pull_observations"):
        return self.values.get((str(integration.id), action_id, source_id))

    def put(self, integration, source_id, value, action_id="pull_observations"):
        self.values[(str(integration.id), action_id, source_id)] = value

    def expire_reports(self):
        """What Redis does when the report keys' TTL runs out."""
        self.values = {k: v for k, v in self.values.items() if not k[2].startswith("__reported__")}
