"""S3-07: PUT /v1/me/password answers each case with the message the page shows.

* AC 1: the right current password and a valid new one change it.
* AC 2: a new password equal to the current one is refused, and nothing changes.
* AC 3: a wrong current password is 400 "Invalid current password." on old_password,
  never a 401, which the browser treats as an expired session. Nothing changes and
  the session stays signed in.
* AC 4: Supabase asking for a fresh sign-in is 403 reauthentication_needed.
"""

import pytest
from pr22_support import pr22_roles  # noqa: F401  (fixture)
from src.api.supabase_auth import AuthProviderError
from test_supabase_accounts import api, register  # noqa: F401  (api is a fixture)

EMAIL = "one@example.com"


def change(api, headers, old, new):  # noqa: F811
    client, _provider, _engine = api
    return client.put(
        "/v1/me/password", headers=headers, json={"old_password": old, "new_password": new}
    )


def stored_password(api):  # noqa: F811
    return api[1].users[EMAIL]["password"]


@pytest.mark.db
def test_the_right_current_password_changes_it(api):  # noqa: F811
    _body, headers = register(api)
    response = change(api, headers, "Password123", "Newpassword123")
    assert response.status_code == 200
    assert response.json() == {"message": "Password changed successfully"}
    assert stored_password(api) == "Newpassword123"


@pytest.mark.db
def test_a_wrong_current_password_is_a_400_on_old_password(api):  # noqa: F811
    _body, headers = register(api)
    response = change(api, headers, "Wrongpassword1", "Newpassword123")
    assert response.status_code == 400
    assert response.json() == {
        "detail": "Invalid current password.",
        "code": "invalid_current_password",
        "field_errors": {"old_password": "Invalid current password."},
    }
    assert stored_password(api) == "Password123"


@pytest.mark.db
def test_a_wrong_current_password_leaves_the_session_signed_in(api):  # noqa: F811
    client, _provider, _engine = api
    _body, headers = register(api)
    change(api, headers, "Wrongpassword1", "Newpassword123")
    assert client.get("/v1/me", headers=headers).status_code == 200


@pytest.mark.db
def test_the_same_password_is_refused_and_nothing_changes(api):  # noqa: F811
    _body, headers = register(api)
    response = change(api, headers, "Password123", "Password123")
    assert response.status_code == 400
    assert response.json()["detail"] == "New password must differ from your current password."
    assert stored_password(api) == "Password123"


@pytest.mark.db
def test_a_fresh_sign_in_request_is_a_403(api, monkeypatch):  # noqa: F811
    _body, headers = register(api)

    def needs_reauthentication(_token, _password):
        raise AuthProviderError(403, "reauthentication_needed")

    monkeypatch.setattr(api[1], "change_password", needs_reauthentication)
    response = change(api, headers, "Password123", "Newpassword123")
    assert response.status_code == 403
    assert response.json()["code"] == "reauthentication_needed"
    assert response.json()["detail"] == "Sign in again to change your password."


@pytest.mark.db
def test_a_provider_outage_while_checking_is_not_called_a_wrong_password(api, monkeypatch):  # noqa: F811
    _body, headers = register(api)

    def unavailable(_email, _password):
        raise AuthProviderError()

    monkeypatch.setattr(api[1], "check_password", unavailable)
    response = change(api, headers, "Password123", "Newpassword123")
    assert response.status_code == 503
    assert response.json()["code"] == "unavailable"
