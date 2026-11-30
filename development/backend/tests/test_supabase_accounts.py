"""Offline provider tests + isolated PostgreSQL integration; never real accounts/email."""

import base64
import json
import time
from datetime import timedelta
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from pr22_support import pr22_roles, seed_securities  # noqa: F401  (fixture)
from pydantic import ValidationError
from sqlalchemy import select, text, update
from src.api import account_models as tables
from src.api import accounts
from src.api.supabase_auth import AuthProviderError, SupabaseAuth
from src.db.config import DatabaseConfigError, get_database_url


def jwt(user_id, sid, **changes):
    claims = {
        "sub": str(user_id),
        "session_id": str(sid),
        "iss": "https://example.supabase.co/auth/v1",
        "aud": "authenticated",
        "role": "authenticated",
        "exp": int(time.time()) + 3600,
    }
    claims.update(changes)
    encoded = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
    return f"header.{encoded}.signature"


class FakeProvider:
    """The provider, not the browser, owns identities and codes."""

    def __init__(self):
        self.users = {}
        self.tokens = {}
        self.sent = []
        self.fail = False

    def signup(self, email, password, name):
        if self.fail:
            raise AuthProviderError()
        if email not in self.users:
            self.users[email] = {
                "id": str(uuid4()),
                "email": email,
                "user_metadata": {"full_name": name},
                "email_confirmed_at": None,
                "password": password,
            }

    def check_password(self, email, password):
        user = self.users.get(email)
        if not user or user["password"] != password:
            raise AuthProviderError(401)
        if not user["email_confirmed_at"]:
            raise AuthProviderError(401, "email_not_confirmed")
        return user

    def send_code(self, email, flow):
        if self.fail:
            raise AuthProviderError()
        self.sent.append((email, flow))

    def verify_code(self, email, code, flow):
        if self.fail:
            raise AuthProviderError()
        if code != "123456" or email not in self.users:
            raise AuthProviderError(401)
        user = self.users[email]
        user["email_confirmed_at"] = "2026-10-18T00:00:00Z"
        token = jwt(
            user["id"],
            uuid4(),
            amr=[
                {
                    "method": "otp" if flow == "recovery" else flow,
                    "timestamp": int(time.time()),
                }
            ],
        )
        self.tokens[token] = user
        return {"access_token": token, "refresh_token": token}

    def identity(self, token):
        if token not in self.tokens:
            raise AuthProviderError(401)
        claims = json.loads(base64.urlsafe_b64decode(token.split(".")[1] + "=="))
        from uuid import UUID

        return self.tokens[token], UUID(claims["session_id"])

    def recovery_identity(self, token):
        return SupabaseAuth.recovery_identity(self, token)

    def refresh(self, token):
        self.identity(token)
        return {"access_token": token, "refresh_token": token}

    def logout(self, token, *, scope="global"):
        if self.fail:
            raise AuthProviderError()

    def change_password(self, token, password):
        self.tokens[token]["password"] = password


@pytest.fixture
def api(engine, pr22_roles, monkeypatch):  # noqa: F811
    # Adapted (RB-11, A2): the integrated app runs as a fixture-provisioned API
    # login from API_DATABASE_URL, not the superuser test engine, which the
    # startup check refuses and which bypasses RLS.
    from pr22_support import account_client, integrated_app

    provider = FakeProvider()
    with integrated_app(engine, pr22_roles, monkeypatch) as (integrated, _, _):
        with account_client(integrated, monkeypatch, provider) as (client, _, _):
            yield client, provider, engine


def register(api, email="one@example.com"):
    client, provider, _engine = api
    response = client.post(
        "/v1/auth/signup",
        json={"email": email, "full_name": "Test Person", "password": "Password123"},
    )
    assert response.status_code == 201, response.text
    assert response.json()["verification_method"] == "email_link"
    # Simulate consuming the link at Supabase, not typing a signup OTP in the app.
    link_session = provider.verify_code(email, "123456", "signup")
    confirmed = client.post(
        "/v1/auth/confirm-email", json={"access_token": link_session["access_token"]}
    )
    assert confirmed.status_code == 200, confirmed.text
    assert "access_token" not in confirmed.json()
    response = client.post(
        "/v1/auth/login", json={"email": email, "password": "Password123"}
    )
    challenge = response.json()
    verified = client.post(
        "/v1/auth/verify-otp",
        json={
            "email": email,
            "challenge_id": challenge["challenge_id"],
            "code": "123456",
        },
    )
    assert verified.status_code == 200, verified.text
    body = verified.json()
    return body, {"Authorization": "Bearer " + body["access_token"]}


def test_signup_link_then_login_otp_persistence_and_private_headers(api):
    client, _, engine = api
    body, headers = register(api)
    assert body["user"]["onboarding_completed"] is False
    assert client.get("/v1/me", headers=headers).json()["id"] == body["user"]["id"]
    assert client.get("/v1/me").status_code == 401
    assert client.get("/v1/me", headers=headers).headers["cache-control"] == "no-store"
    with engine.connect() as conn:
        challenges = conn.execute(select(tables.auth_challenges)).mappings().all()
        assert len(challenges) == 2
        assert all(len(row.token_hash) == 64 and row.consumed_at for row in challenges)
    assert "password" not in body and "development_code" not in body


def test_first_login_after_email_confirmation_does_not_wait_for_signup_cooldown(api):
    client, provider, _ = api
    email = "first-login@example.com"
    signup = client.post(
        "/v1/auth/signup",
        json={"email": email, "full_name": "First Login", "password": "Password123"},
    )
    assert signup.status_code == 201
    link = provider.verify_code(email, "123456", "signup")
    assert (
        client.post(
            "/v1/auth/confirm-email", json={"access_token": link["access_token"]}
        ).status_code
        == 200
    )

    login = client.post(
        "/v1/auth/login", json={"email": email, "password": "Password123"}
    )
    assert login.status_code == 200, login.text
    assert login.json()["flow"] == "login"
    assert provider.sent == [(email, "login")]

    repeated = client.post(
        "/v1/auth/login", json={"email": email, "password": "Password123"}
    )
    assert repeated.status_code == 200
    assert provider.sent == [(email, "login"), (email, "login")]
    wrong_password = client.post(
        "/v1/auth/login", json={"email": email, "password": "incorrect"}
    )
    assert wrong_password.status_code == 401


def test_wrong_login_and_unapproved_native_tokens_denied(api):
    client, provider, _engine = api
    body, _ = register(api)
    assert (
        client.post(
            "/v1/auth/login",
            json={"email": "missing@example.com", "password": "random123"},
        ).status_code
        == 401
    )
    assert (
        client.post(
            "/v1/auth/login",
            json={"email": body["user"]["email"], "password": "incorrect"},
        ).status_code
        == 401
    )
    direct = provider.verify_code(body["user"]["email"], "123456", "login")
    assert (
        client.get(
            "/v1/me", headers={"Authorization": "Bearer " + direct["access_token"]}
        ).status_code
        == 401
    )
    assert (
        client.post(
            "/v1/auth/refresh", json={"refresh_token": direct["refresh_token"]}
        ).status_code
        == 401
    )


def test_existing_user_still_needs_otp_then_keeps_onboarding(api):
    client, _, _engine = api
    body, headers = register(api)
    client.put(
        "/v1/me/preferences", headers=headers, json={"sectors": [], "risk_level": None}
    ).raise_for_status()
    challenge = client.post(
        "/v1/auth/login",
        json={"email": body["user"]["email"], "password": "Password123"},
    ).json()
    assert challenge["flow"] == "login" and "access_token" not in challenge
    payload = {
        "email": body["user"]["email"],
        "challenge_id": challenge["challenge_id"],
        "code": "123456",
    }
    result = client.post("/v1/auth/verify-otp", json=payload)
    assert result.json()["user"]["onboarding_completed"] is True
    assert client.post("/v1/auth/verify-otp", json=payload).status_code == 400


def test_unconfirmed_login_explains_email_confirmation(api):
    client, provider, _ = api
    provider.signup("pending@example.com", "Password123", "Pending")
    response = client.post(
        "/v1/auth/login",
        json={"email": "pending@example.com", "password": "Password123"},
    )
    assert response.status_code == 403
    assert "hasn’t been confirmed" in response.json()["detail"]
    assert provider.sent == []


def test_five_failed_attempts_persist_and_block_even_correct_code(api):
    client, _, engine = api
    register(api)
    challenge = client.post(
        "/v1/auth/login",
        json={
            "email": "one@example.com",
            "full_name": "One",
            "password": "Password123",
        },
    ).json()
    payload = {
        "email": "one@example.com",
        "challenge_id": challenge["challenge_id"],
        "code": "000000",
    }
    for _ in range(5):
        assert client.post("/v1/auth/verify-otp", json=payload).status_code == 400
    with engine.connect() as conn:
        assert (
            conn.execute(
                select(tables.auth_challenges.c.attempts)
                .where(tables.auth_challenges.c.flow == "login")
                .order_by(tables.auth_challenges.c.created_at.desc())
                .limit(1)
            ).scalar_one()
            == 5
        )
    payload["code"] = "123456"
    assert client.post("/v1/auth/verify-otp", json=payload).status_code == 400


def test_resend_enforces_sixty_second_cooldown_and_hourly_limit(api):
    from pr22_support import raise_limits

    client, provider, engine = api
    # Adapted (AH-3): 60 resends from one client outrun the credential bucket's
    # default burst of 10, so this test raises the limit; the dependency stays.
    raise_limits(client.app, credential_burst=1000)
    provider.signup("one@example.com", "Password123", "One")
    provider.users["one@example.com"]["email_confirmed_at"] = "2026-10-18T00:00:00Z"
    challenge = client.post(
        "/v1/auth/login", json={"email": "one@example.com", "password": "Password123"}
    ).json()
    assert challenge["resend_after_seconds"] == 60
    payload = {"email": "one@example.com", "challenge_id": challenge["challenge_id"]}
    blocked = client.post("/v1/auth/resend-otp", json=payload)
    assert blocked.status_code == 429
    assert blocked.headers["retry-after"] == "60"
    with engine.begin() as conn:
        conn.execute(
            update(tables.auth_challenges).values(
                last_sent_at=accounts.now() - timedelta(seconds=61)
            )
        )
    resent = client.post("/v1/auth/resend-otp", json=payload)
    assert resent.status_code == 200
    assert resent.json()["resend_after_seconds"] == 60
    for _ in range(accounts.MAX_EMAILS_PER_HOUR - 2):
        with engine.begin() as conn:
            conn.execute(
                update(tables.auth_challenges).values(
                    last_sent_at=accounts.now() - timedelta(seconds=61)
                )
            )
        assert client.post("/v1/auth/resend-otp", json=payload).status_code == 200
    with engine.begin() as conn:
        conn.execute(
            update(tables.auth_challenges).values(
                last_sent_at=accounts.now() - timedelta(seconds=61)
            )
        )
    assert client.post("/v1/auth/resend-otp", json=payload).status_code == 429
    with engine.begin() as conn:
        conn.execute(
            update(tables.auth_challenges).values(
                expires_at=accounts.now() - timedelta(seconds=1)
            )
        )
    assert (
        client.post(
            "/v1/auth/verify-otp", json={**payload, "code": "123456"}
        ).status_code
        == 400
    )


def test_provider_outage_does_not_consume_attempts(api):
    client, provider, engine = api
    register(api)
    challenge = client.post(
        "/v1/auth/login",
        json={
            "email": "one@example.com",
            "full_name": "One",
            "password": "Password123",
        },
    ).json()
    provider.fail = True
    response = client.post(
        "/v1/auth/verify-otp",
        json={
            "email": "one@example.com",
            "challenge_id": challenge["challenge_id"],
            "code": "123456",
        },
    )
    assert response.status_code == 503
    with engine.connect() as conn:
        assert all(
            value == 0
            for value in conn.execute(
                select(tables.auth_challenges.c.attempts)
            ).scalars()
        )


@pytest.mark.parametrize("confirm", [False, True])
def test_duplicate_signup_rejected_without_replacing_password(api, confirm):
    client, provider, _engine = api
    if confirm:
        register(api)
    else:
        client.post(
            "/v1/auth/signup",
            json={
                "email": "one@example.com",
                "full_name": "Original",
                "password": "Password123",
            },
        ).raise_for_status()
    response = client.post(
        "/v1/auth/signup",
        json={
            "email": " ONE@EXAMPLE.COM ",
            "full_name": "Replacement",
            "password": "Different123",
        },
    )
    assert response.status_code == 409
    assert "already registered" in response.json()["detail"]
    assert (
        len(provider.users) == 1
        and provider.users["one@example.com"]["password"] == "Password123"
    )


def test_signup_cannot_verify_with_six_digit_code(api):
    client, provider, engine = api
    body = client.post(
        "/v1/auth/signup",
        json={
            "email": "one@example.com",
            "full_name": "One",
            "password": "Password123",
        },
    ).json()
    response = client.post(
        "/v1/auth/verify-otp",
        json={
            "email": "one@example.com",
            "challenge_id": body["challenge_id"],
            "code": "123456",
        },
    )
    assert response.status_code == 400 and "link" in response.json()["detail"]
    assert provider.users["one@example.com"]["email_confirmed_at"] is None
    with engine.connect() as conn:
        assert conn.execute(select(tables.verified_sessions)).all() == []


def test_email_confirmation_does_not_log_user_in(api):
    client, provider, engine = api
    client.post(
        "/v1/auth/signup",
        json={
            "email": "one@example.com",
            "full_name": "One",
            "password": "Password123",
        },
    ).raise_for_status()
    token = provider.verify_code("one@example.com", "123456", "signup")["access_token"]
    assert (
        client.post(
            "/v1/auth/confirm-email", json={"access_token": "invalid"}
        ).status_code
        == 401
    )
    result = client.post("/v1/auth/confirm-email", json={"access_token": token})
    assert result.json() == {"email_confirmed": True}
    assert (
        client.get("/v1/me", headers={"Authorization": "Bearer " + token}).status_code
        == 401
    )
    with engine.connect() as conn:
        assert conn.execute(select(tables.profiles)).first() is not None
        assert conn.execute(select(tables.verified_sessions)).all() == []


def test_resend_confirmation_keeps_link_flow(api):
    client, provider, _engine = api
    body = client.post(
        "/v1/auth/signup",
        json={
            "email": "one@example.com",
            "full_name": "One",
            "password": "Password123",
        },
    ).json()
    payload = {"email": "one@example.com", "challenge_id": body["challenge_id"]}
    with _engine.begin() as conn:
        conn.execute(
            update(tables.auth_challenges).values(
                last_sent_at=accounts.now() - timedelta(seconds=61)
            )
        )
    response = client.post("/v1/auth/resend-confirmation", json=payload)
    assert (
        response.status_code == 200
        and response.json()["verification_method"] == "email_link"
        and response.json()["resend_after_seconds"] == 60
    )
    assert provider.sent[-1] == ("one@example.com", "signup")


def test_boolean_directory_lookup_has_no_public_or_direct_auth_access(
    engine,
    pr22_roles,  # noqa: F811
):
    from pathlib import Path
    from runpy import run_path

    from sqlalchemy import event
    from sqlalchemy.exc import DBAPIError
    from src.db.session import make_engine

    # Adapted (RB-11, A5): the API role comes from provision_roles.py first
    # (pr22_roles), then provision_api_role.py, which no longer creates it.
    provision = run_path(
        str(Path(__file__).resolve().parents[2] / "database/ops/provision_api_role.py")
    )["provision"]
    role = pr22_roles["api"]
    with engine.begin() as conn:
        assert conn.execute(text("SELECT to_regnamespace('auth')")).scalar_one() is None
        conn.execute(text("CREATE SCHEMA auth"))
        conn.execute(text("CREATE TABLE auth.users (email text PRIMARY KEY)"))
        conn.execute(text("INSERT INTO auth.users VALUES ('existing@example.com')"))
        provision(conn.connection.driver_connection, role, owner=pr22_roles["owner"])
    restricted = make_engine(engine.url, connect_args={"hostaddr": "127.0.0.1"})

    @event.listens_for(restricted, "connect")
    def select_role(connection, _record):
        connection.execute(f"SET ROLE {role}")
        connection.commit()

    try:
        with restricted.connect() as conn:
            assert accounts.email_is_registered(conn, "EXISTING@example.com") is True
            assert accounts.email_is_registered(conn, "missing@example.com") is False
        with pytest.raises(DBAPIError), restricted.begin() as conn:
            conn.execute(text("SELECT * FROM auth.users"))
    finally:
        restricted.dispose()
        with engine.begin() as conn:  # the role itself is pr22_roles' to drop
            conn.execute(text("DROP TABLE auth.users"))
            conn.execute(text("DROP SCHEMA auth RESTRICT"))


def test_signup_provider_detects_sanitized_duplicate_and_sets_callback(monkeypatch):
    provider = SupabaseAuth("https://example.supabase.co", "test")
    monkeypatch.setenv("AUTH_EMAIL_REDIRECT_URL", "http://127.0.0.1:5173/auth/confirm")
    with patch.object(provider, "request", return_value={"identities": []}) as request:
        with pytest.raises(AuthProviderError) as error:
            provider.signup("one@example.com", "Password123", "One")
        assert error.value.status == 409
        assert (
            "redirect_to=http%3A%2F%2F127.0.0.1%3A5173%2Fauth%2Fconfirm"
            in request.call_args.args[1]
        )


def test_two_accounts_preferences_watchlists_settings_are_separate(api):
    client, _, engine = api
    seed_securities(
        engine, "AAPL"
    )  # Adapted (RB-11, A3): watchlist keys are securities
    _, first = register(api)
    _, second = register(api, "two@example.com")
    assert (
        client.put(
            "/v1/me/preferences",
            headers=first,
            json={"sectors": ["Technology"], "risk_level": "High"},
        ).status_code
        == 200
    )
    assert (
        client.put(
            "/v1/me/notifications",
            headers=first,
            json={"confidence_score_enabled": False},
        ).status_code
        == 200
    )
    assert (
        client.post(
            "/v1/me/watchlist", headers=first, json={"ticker": "aapl"}
        ).status_code
        == 201
    )
    assert client.get("/v1/me/preferences", headers=second).json()["sectors"] == []
    assert (
        client.get("/v1/me/notifications", headers=second).json()[
            "confidence_score_enabled"
        ]
        is True
    )
    assert client.get("/v1/me/watchlist", headers=second).json() == []
    assert client.delete("/v1/me/watchlist/AAPL", headers=second).status_code == 204
    assert client.get("/v1/me/watchlist", headers=first).json() == [{"ticker": "AAPL"}]
    assert (
        client.put(
            "/v1/me/preferences", headers=first, json={"sectors": ["not a sector"]}
        ).status_code
        == 422
    )


@pytest.mark.parametrize("action", ["logout", "password"])
def test_revocation_blocks_access_and_refresh(api, action):
    client, provider, engine = api
    body, headers = register(api)
    pending = client.post(
        "/v1/auth/login",
        json={"email": body["user"]["email"], "password": "Password123"},
    ).json()
    if action == "password":
        assert (
            client.put(
                "/v1/me/password",
                headers=headers,
                json={"old_password": "incorrect", "new_password": "Newpassword123"},
            ).status_code
            == 400  # S3-07: a wrong current password is not an expired session
        )
        response = client.put(
            "/v1/me/password",
            headers=headers,
            json={"old_password": "Password123", "new_password": "Newpassword123"},
        )
    else:
        provider.fail = True  # Local revocation must work even during provider outage.
        response = client.post("/v1/auth/logout", headers=headers)
    assert response.status_code in (200, 204)
    assert (
        client.post(
            "/v1/auth/verify-otp",
            json={
                "email": body["user"]["email"],
                "challenge_id": pending["challenge_id"],
                "code": "123456",
            },
        ).status_code
        == 400
    )
    assert client.get("/v1/me", headers=headers).status_code == 401
    assert (
        client.post(
            "/v1/auth/refresh", json={"refresh_token": body["refresh_token"]}
        ).status_code
        == 401
    )


def test_recovery_session_cannot_read_data_and_resets_password(api):
    client, provider, engine = api
    body, normal = register(api)
    assert (
        client.post(
            "/v1/auth/reset-password",
            headers=normal,
            json={"new_password": "Newpassword123"},
        ).status_code
        == 403
    )
    provider.sent.clear()
    request = client.post(
        "/v1/auth/forgot-password", json={"email": body["user"]["email"]}
    )
    assert request.status_code == 200
    assert request.json() == {
        "message": "If an account exists for this email, password reset instructions will be sent."
    }
    assert provider.sent == [(body["user"]["email"], "recovery")]
    assert (
        client.post(
            "/v1/auth/accept-recovery-link", json={"access_token": body["access_token"]}
        ).status_code
        == 400
    )  # An ordinary login JWT cannot approve password recovery.
    stale_link = jwt(
        body["user"]["id"],
        uuid4(),
        amr=[{"method": "otp", "timestamp": int(time.time()) - 120}],
    )
    provider.tokens[stale_link] = provider.users[body["user"]["email"]]
    assert (
        client.post(
            "/v1/auth/accept-recovery-link", json={"access_token": stale_link}
        ).status_code
        == 400
    )
    link = provider.verify_code(body["user"]["email"], "123456", "recovery")
    recovery = client.post(
        "/v1/auth/accept-recovery-link", json={"access_token": link["access_token"]}
    )
    assert recovery.status_code == 200 and recovery.json() == {"recovery_ready": True}
    assert (
        client.post(
            "/v1/auth/accept-recovery-link", json={"access_token": link["access_token"]}
        ).status_code
        == 400
    )  # The link is single-use in the app.
    headers = {"Authorization": "Bearer " + link["access_token"]}
    assert client.get("/v1/me/preferences", headers=headers).status_code == 401
    assert (
        client.post(
            "/v1/auth/reset-password",
            headers=headers,
            json={"new_password": "Newpassword123"},
        ).status_code
        == 200
    )
    assert client.get("/v1/me", headers=normal).status_code == 401


def test_forgot_password_does_not_disclose_unknown_email_or_send_email(api):
    client, provider, _engine = api
    body, _headers = register(api)
    provider.sent.clear()
    known = client.post(
        "/v1/auth/forgot-password", json={"email": body["user"]["email"]}
    )
    unknown = client.post(
        "/v1/auth/forgot-password", json={"email": "not-registered@example.com"}
    )
    expected = {
        "message": "If an account exists for this email, password reset instructions will be sent."
    }
    assert known.status_code == unknown.status_code == 200
    assert known.json() == unknown.json() == expected
    assert provider.sent == [(body["user"]["email"], "recovery")]


def test_rls_for_non_owner_even_without_where_clause(api):
    # Adapted (RB-11, A6): the policies now name only the API role (change 6,
    # RB-8e), so the subject part runs as that role. Any other NOBYPASSRLS role
    # with SELECT sees no rows, even with a subject set. The "no subject sees
    # nothing" and "pool context does not leak" halves are kept.
    client, _, engine = api
    api_role = client.app.state.api_role
    first, _ = register(api)
    register(api, "two@example.com")
    role = "auth_test_" + uuid4().hex[:12]
    with engine.begin() as conn:
        conn.execute(text(f"CREATE ROLE {role} NOLOGIN NOBYPASSRLS"))
        conn.execute(text(f"GRANT USAGE ON SCHEMA app TO {role}"))
        conn.execute(text(f"GRANT SELECT ON app.profiles TO {role}"))
    try:
        with engine.begin() as conn:
            conn.execute(text(f'SET LOCAL ROLE "{api_role}"'))
            assert conn.execute(select(tables.profiles)).all() == []
            conn.execute(
                text("SELECT set_config('request.jwt.claim.sub', :id, true)"),
                {"id": first["user"]["id"]},
            )
            assert [str(row.id) for row in conn.execute(select(tables.profiles))] == [
                first["user"]["id"]
            ]
        with engine.begin() as conn:
            conn.execute(text(f'SET LOCAL ROLE "{api_role}"'))
            assert (
                conn.execute(select(tables.profiles)).all() == []
            )  # Pool context did not leak.
        with engine.begin() as conn:
            conn.execute(text(f"SET LOCAL ROLE {role}"))
            conn.execute(
                text("SELECT set_config('request.jwt.claim.sub', :id, true)"),
                {"id": first["user"]["id"]},
            )
            assert conn.execute(select(tables.profiles)).all() == []  # not the API role
    finally:
        with engine.begin() as conn:
            conn.execute(text(f"DROP OWNED BY {role}"))
            conn.execute(text(f"DROP ROLE {role}"))


def test_full_flow_with_restricted_api_group(api):
    # Adapted (RB-11, A4): the fixture's app already runs as the restricted API
    # login, so this uses its engine instead of provisioning a second role with
    # SET ROLE; the dropped legacy perennial.users check becomes source_batches.
    from sqlalchemy.exc import DBAPIError

    client, _, engine = api
    seed_securities(engine, "MSFT")  # A3
    restricted = client.app.state.engine
    _, headers = register(api)
    assert (
        client.put(
            "/v1/me/preferences", headers=headers, json={"sectors": ["Technology"]}
        ).status_code
        == 200
    )
    assert (
        client.post(
            "/v1/me/watchlist", headers=headers, json={"ticker": "MSFT"}
        ).status_code
        == 201
    )
    assert client.get("/v1/me/watchlist", headers=headers).json() == [
        {"ticker": "MSFT"}
    ]
    with restricted.begin() as conn:
        assert conn.execute(select(tables.profiles)).all() == []
    with pytest.raises(DBAPIError), restricted.begin() as conn:
        conn.execute(text("DELETE FROM perennial.publications"))
    with pytest.raises(DBAPIError), restricted.begin() as conn:
        conn.execute(text("SELECT * FROM perennial.source_batches"))


def test_invalid_fields_never_echo_passwords(api):
    client, _, _ = api
    response = client.post(
        "/v1/auth/login", json={"email": "invalid", "password": "secret"}
    )
    assert response.status_code == 422
    assert "secret" not in response.text
    assert response.json()["field_errors"] == {
        "email": "Enter a valid email address in the format name@domain.com.",
        "password": "Use at least 8 characters for your password.",
    }


def test_signup_field_errors_are_specific_and_do_not_create_accounts(api):
    client, provider, _ = api
    response = client.post(
        "/v1/auth/signup",
        json={"email": "invalid", "full_name": "   ", "password": "secret"},
    )
    assert response.status_code == 422
    assert set(response.json()["field_errors"]) == {"email", "full_name", "password"}
    assert response.json()["code"] == "invalid_fields"
    assert "secret" not in response.text
    assert not provider.users


@pytest.mark.parametrize(
    "model,payload",
    [
        (
            accounts.SignupRequest,
            {
                "email": "new@example.com",
                "full_name": "New User",
                "password": "password123",
            },
        ),
        (accounts.NewPassword, {"new_password": "password123"}),
        (
            accounts.SignupRequest,
            {
                "email": "new@example.com",
                "full_name": "New User",
                "password": "PASSWORD123",
            },
        ),
        (accounts.NewPassword, {"new_password": "PASSWORD123"}),
        (
            accounts.SignupRequest,
            {
                "email": "new@example.com",
                "full_name": "New User",
                "password": "Passwordabc",
            },
        ),
        (accounts.NewPassword, {"new_password": "Passwordabc"}),
    ],
)
def test_signup_and_reset_reject_passwords_missing_character_types(model, payload):
    with pytest.raises(ValidationError):
        model.model_validate(payload)


def test_provider_field_errors_reach_the_client(api):
    client, provider, _ = api
    with patch.object(
        provider, "signup", side_effect=AuthProviderError(422, "weak_password")
    ):
        response = client.post(
            "/v1/auth/signup",
            json={
                "email": "new@example.com",
                "full_name": "Ád",
                "password": "Password123",
            },
        )
    assert response.status_code == 422
    assert response.json()["code"] == "weak_password"
    assert "password" in response.json()["field_errors"]
    assert "Password123" not in response.text
    assert not provider.users


@pytest.mark.parametrize(
    "code,status,field,expected",
    [
        ("weak_password", 422, "password", "longer, unique password"),
        ("email_address_invalid", 422, "email", "another valid email"),
        ("email_exists", 409, "email", "already registered"),
        ("user_already_exists", 409, "email", "already registered"),
        ("email_address_not_authorized", 503, None, "isn't fully set up"),
        ("email_provider_disabled", 503, None, "registration is currently unavailable"),
        ("signup_disabled", 503, None, "registration is currently unavailable"),
        ("over_email_send_rate_limit", 429, None, "can't send another email"),
        ("validation_failed", 422, None, "couldn't validate"),
        (
            "same_password",
            422,
            "new_password",
            "different from your current password",
        ),
        ("unknown-secret-sentinel", 401, None, "Invalid email, password, or session"),
        ({"secret": "sentinel"}, 401, None, "Invalid email, password, or session"),
    ],
)
def test_provider_codes_have_safe_actionable_messages(code, status, field, expected):
    provider = SupabaseAuth("https://example.supabase.co", "secret-sentinel")
    response = MagicMock(status_code=429 if status == 429 else 422)
    response.json.return_value = {"error_code": code, "msg": "secret-sentinel"}
    response.__enter__.return_value = response
    with (
        patch("requests.request", return_value=response),
        pytest.raises(AuthProviderError) as error,
    ):
        provider.request("POST", "signup", {"password": "secret-sentinel"})
    result = error.value
    assert result.status == status
    assert expected in result.message
    assert set(result.field_errors) == ({field} if field else set())
    assert "secret-sentinel" not in str(result)
    assert "secret-sentinel" not in result.code


@pytest.mark.parametrize(
    "reasons,expected",
    [
        (["length"], "Choose a longer password."),
        (["characters"], "uppercase and lowercase letters, a number, and a symbol"),
        (["pwned"], "known to be compromised"),
        (["length", "secret-sentinel", {"unsafe": True}], "Choose a longer password."),
        ("secret-sentinel", "longer, unique password"),
    ],
)
def test_weak_password_reasons_are_allowlisted(reasons, expected):
    provider = SupabaseAuth("https://example.supabase.co", "test")
    response = MagicMock(status_code=422)
    response.json.return_value = {
        "error_code": "weak_password",
        "msg": "secret-sentinel",
        "weak_password": {"reasons": reasons},
    }
    response.__enter__.return_value = response
    with (
        patch("requests.request", return_value=response),
        pytest.raises(AuthProviderError) as error,
    ):
        provider.request("POST", "signup")
    assert expected in error.value.field_errors["password"]
    assert "secret-sentinel" not in str(error.value)


def test_db_password_placeholder_is_encoded_and_never_logged(tmp_path):
    env = tmp_path / ".env"
    env.write_text(
        'DATABASE_URL=postgresql://postgres.example:[YOUR-PASSWORD]@localhost:5432/postgres\nSUPABASE_DB_PASSWORD="a@b:/?#%"\n'
    )
    assert get_database_url({}, env).password == "a@b:/?#%"
    assert (
        get_database_url({"SUPABASE_DB_PASSWORD": "override"}, env).password
        == "override"
    )
    with pytest.raises(DatabaseConfigError, match="SUPABASE_DB_PASSWORD"):
        get_database_url(
            {"DATABASE_URL": "postgresql://user:[YOUR-PASSWORD]@localhost/postgres"},
            tmp_path / "missing",
        )


def test_provider_never_creates_users_for_login_otp():
    provider = SupabaseAuth("https://example.supabase.co", "test")
    with patch.object(provider, "request", return_value={}) as request:
        provider.send_code("one@example.com", "login")
        request.assert_called_once_with(
            "POST", "otp", {"email": "one@example.com", "create_user": False}
        )


def test_password_check_discards_native_session():
    provider = SupabaseAuth("https://example.supabase.co", "test")
    with patch.object(
        provider,
        "request",
        side_effect=[{"access_token": "temporary", "user": {"id": "one"}}, {}],
    ) as request:
        assert provider.check_password("one@example.com", "Password123") == {
            "id": "one"
        }
        assert request.call_args_list[1].args == ("POST", "logout?scope=local")


@pytest.mark.parametrize(
    "changes",
    [
        {"exp": 1},
        {"exp": True},
        {"exp": float("nan")},
        {"iss": "https://wrong.example/auth/v1"},
        {"aud": "anon"},
        {"role": "service_role"},
        {"session_id": "invalid"},
        {"nbf": time.time() + 9999},
    ],
)
def test_invalid_claims_denied_after_provider_verification(changes):
    uid, sid = uuid4(), uuid4()
    provider = SupabaseAuth("https://example.supabase.co", "test")
    with patch.object(
        provider,
        "request",
        return_value={
            "id": str(uid),
            "email": "one@example.com",
            "email_confirmed_at": "yes",
        },
    ):
        with pytest.raises(AuthProviderError):
            provider.identity(jwt(uid, sid, **changes))


def test_signature_validation_is_authoritative_and_provider_errors_sanitized():
    provider = SupabaseAuth("https://example.supabase.co", "secret-sentinel")
    response = MagicMock(status_code=401)
    response.json.return_value = {"message": "secret-sentinel should never be exposed"}
    response.__enter__.return_value = response
    with patch("requests.request", return_value=response) as request:
        with pytest.raises(AuthProviderError) as error:
            provider.identity(jwt(uuid4(), uuid4()))
        assert error.value.status == 401
        assert "secret-sentinel" not in str(error.value)
        assert request.call_args.kwargs["allow_redirects"] is False


def test_confirmations_disabled_fails_closed():
    provider = SupabaseAuth("https://example.supabase.co", "test")
    with patch.object(
        provider, "request", side_effect=[{"access_token": "temporary"}, {}]
    ):
        with pytest.raises(AuthProviderError):
            provider.signup("one@example.com", "Password123", "One")
