"""prompt_and_save_login: skip on Enter, save only after a successful login."""

from types import SimpleNamespace

from dotenv import dotenv_values

from scripts.common import login_checks


def test_enter_skips_without_saving(tmp_path, monkeypatch):
    creds_file = tmp_path / "credentials.env"
    monkeypatch.setattr("builtins.input", lambda _: "")
    assert login_checks.prompt_and_save_login(creds_file, {}) is False
    assert not creds_file.exists()


def test_saves_after_successful_login(tmp_path, monkeypatch):
    creds_file = tmp_path / "credentials.env"
    monkeypatch.setattr("builtins.input", lambda _: "me@example.com")
    monkeypatch.setattr(login_checks.getpass, "getpass", lambda _: "pw")
    monkeypatch.setattr(login_checks, "_run_login", lambda e, p: SimpleNamespace(returncode=0))
    monkeypatch.setattr(login_checks, "check_confluent_login", lambda: True)
    creds: dict = {}
    assert login_checks.prompt_and_save_login(creds_file, creds) is True
    assert dotenv_values(creds_file) == {"CONFLUENT_EMAIL": "me@example.com", "CONFLUENT_PASSWORD": "pw"}


def test_failed_login_is_never_saved(tmp_path, monkeypatch):
    creds_file = tmp_path / "credentials.env"
    monkeypatch.setattr("builtins.input", lambda _: "me@example.com")
    monkeypatch.setattr(login_checks.getpass, "getpass", lambda _: "typo")
    monkeypatch.setattr(login_checks, "_run_login", lambda e, p: SimpleNamespace(returncode=1))
    assert login_checks.prompt_and_save_login(creds_file, {}) is False
    assert not creds_file.exists()
