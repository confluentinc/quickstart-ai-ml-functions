"""prompt_and_save_login: skip on Enter, save only after a successful login."""

import subprocess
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


def test_login_timeout_stops_without_saving(tmp_path, monkeypatch):
    creds_file = tmp_path / "credentials.env"
    monkeypatch.setattr("builtins.input", lambda _: "me@example.com")
    monkeypatch.setattr(login_checks.getpass, "getpass", lambda _: "pw")

    def hang(e, p):
        raise subprocess.TimeoutExpired("confluent login", login_checks.LOGIN_TIMEOUT_SECONDS)

    monkeypatch.setattr(login_checks, "_run_login", hang)
    assert login_checks.prompt_and_save_login(creds_file, {}) is False
    assert not creds_file.exists()


def test_password_with_dollar_braces_reads_back_unchanged(tmp_path, monkeypatch):
    creds_file = tmp_path / "credentials.env"
    monkeypatch.setattr("builtins.input", lambda _: "me@example.com")
    monkeypatch.setattr(login_checks.getpass, "getpass", lambda _: "a${HOME}b$c")
    monkeypatch.setattr(login_checks, "_run_login", lambda e, p: SimpleNamespace(returncode=0))
    monkeypatch.setattr(login_checks, "check_confluent_login", lambda: True)
    assert login_checks.prompt_and_save_login(creds_file, {}) is True
    assert dotenv_values(creds_file, interpolate=False)["CONFLUENT_PASSWORD"] == "a${HOME}b$c"


def test_auto_login_timeout_skips_the_password_prompt(tmp_path, monkeypatch):
    def hang(e, p):
        raise subprocess.TimeoutExpired("confluent login", login_checks.LOGIN_TIMEOUT_SECONDS)

    monkeypatch.setattr(login_checks, "check_confluent_login", lambda: False)
    monkeypatch.setattr(login_checks, "_run_login", hang)
    monkeypatch.setattr("builtins.input", lambda _: (_ for _ in ()).throw(AssertionError("prompted")))
    creds = {"CONFLUENT_EMAIL": "me@example.com", "CONFLUENT_PASSWORD": "pw"}
    try:
        login_checks.ensure_confluent_login(creds, tmp_path / "credentials.env", interactive=True)
    except SystemExit as e:
        assert e.code == 1
    else:
        raise AssertionError("expected exit")
