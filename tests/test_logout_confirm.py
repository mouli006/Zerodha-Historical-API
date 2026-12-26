"""The Kite log out asks first (task #244): GET /logout shows a question page and changes nothing,
POST /logout ends the session as before. No network, no real .env (save_env / kite_client stubbed)."""
import re

import pytest

import auth
import dashboard
import dhan
from app import app

TOKEN = "SECRET-ACCESS-TOKEN-244"
EMAIL = "demo.user@example.com"


@pytest.fixture
def calls(monkeypatch):
    seen = {"save": [], "invalidate": 0}

    class FakeKite:
        def invalidate_access_token(self):
            seen["invalidate"] += 1

    monkeypatch.setattr(auth, "save_env", lambda updates: seen["save"].append(updates))
    monkeypatch.setattr(auth, "kite_client", lambda: FakeKite())
    monkeypatch.setattr(auth, "credentials", lambda: ("", ""))
    for mod in (dhan, dashboard):
        monkeypatch.setattr(mod, "load_env", lambda: {})
        monkeypatch.setattr(mod, "save_env", lambda updates: None)
        monkeypatch.setattr(mod, "keep_zero_volume", lambda: False)
        monkeypatch.setattr(mod, "data_dir", lambda: "C:/data")
    monkeypatch.setattr(dhan, "dhan_credentials", lambda: ("", ""))
    monkeypatch.setattr(dashboard, "credentials", lambda: ("", ""))
    return seen


@pytest.fixture
def client(calls):
    return app.test_client()


def kite_session(c, token=TOKEN, email=EMAIL):
    with c.session_transaction() as s:
        s["access_token"] = token
        s["user"] = {"user_id": "AB1234", "user_name": "Demo User", "email": email, "broker": "ZERODHA", "login_time": ""}


def form_of(html):
    return re.search(r"<form[^>]*>", html).group(0)


def test_get_signed_in_shows_the_question(client, calls):
    kite_session(client)
    r = client.get("/logout")
    assert r.status_code == 200
    html = r.get_data(as_text=True)
    assert "Log out of Kite?" in html
    assert "The next morning" in html
    assert "Kite 1-minute update will not run until you sign in again." in html
    assert "A running Kite download will stop." in html
    assert "On a market day the AWS recorder stops recording, because it uses the same Kite session." in html
    assert "Stay signed in" in html and 'href="/"' in html
    assert "Log out</button>" in html
    form = form_of(html)
    assert 'method="post"' in form and 'action="/logout"' in form


def test_get_changes_nothing(client, calls):
    kite_session(client)
    r = client.get("/logout")
    assert r.status_code == 200
    assert calls["save"] == [] and calls["invalidate"] == 0
    with client.session_transaction() as s:
        assert s["access_token"] == TOKEN
        assert s["user"]["email"] == EMAIL


def test_head_changes_nothing(client, calls):
    kite_session(client)
    r = client.head("/logout")
    assert r.status_code == 200
    assert calls["save"] == [] and calls["invalidate"] == 0
    with client.session_transaction() as s:
        assert s["access_token"] == TOKEN


def test_post_logs_out(client, calls):
    kite_session(client)
    r = client.post("/logout")
    assert r.status_code == 302
    assert r.headers["Location"] == "/"
    assert calls["invalidate"] == 1
    assert calls["save"] == [{"KITE_ACCESS_TOKEN": None}]
    with client.session_transaction() as s:
        assert len(s) == 0


def test_post_still_clears_when_invalidate_raises(client, calls, monkeypatch):
    class BrokenKite:
        def invalidate_access_token(self):
            calls["invalidate"] += 1
            raise RuntimeError("Kite is down")

    monkeypatch.setattr(auth, "kite_client", lambda: BrokenKite())
    kite_session(client)
    r = client.post("/logout")
    assert r.status_code == 302
    assert r.headers["Location"] == "/"
    assert calls["invalidate"] == 1
    assert calls["save"] == [{"KITE_ACCESS_TOKEN": None}]
    with client.session_transaction() as s:
        assert len(s) == 0


def test_get_signed_out_shows_the_question_and_changes_nothing(client, calls):
    r = client.get("/logout")
    assert r.status_code == 200
    assert "Log out of Kite?" in r.get_data(as_text=True)
    assert calls["save"] == [] and calls["invalidate"] == 0
    with client.session_transaction() as s:
        assert len(s) == 0


def test_page_never_shows_token_or_email(client, calls):
    kite_session(client)
    html = client.get("/logout").get_data(as_text=True)
    assert TOKEN not in html
    assert EMAIL not in html


def test_dashboard_still_links_to_logout(client, calls):
    kite_session(client)
    r = client.get("/success")
    assert r.status_code == 200
    html = r.get_data(as_text=True)
    assert '"logout": "/logout"' in html
    assert "href=${U.logout}>Log out</a>" in html


def test_dhan_logout_still_works_by_get(client, calls, monkeypatch):
    saves = []
    monkeypatch.setattr(dhan, "save_env", lambda updates: saves.append(updates))
    with client.session_transaction() as s:
        s["dhan_user"] = {"client_id": "1", "data_plan": ""}
    r = client.get("/dhan/logout")
    assert r.status_code == 302
    assert r.headers["Location"] == "/dhan"
    assert saves == [{"DHAN_ACCESS_TOKEN": None, "DHAN_TOKEN_EXPIRY": None}]
    with client.session_transaction() as s:
        assert "dhan_user" not in s
