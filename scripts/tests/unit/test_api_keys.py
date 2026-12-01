"""Unit tests for creating or reusing the deploy key. confluent is always mocked."""

import json
import subprocess

import pytest

from scripts.common import api_keys, credentials

SAVED = {"TF_VAR_confluent_cloud_api_key": "SAVEDKEY", "TF_VAR_confluent_cloud_api_secret": "saved-secret"}


def _fail_if_asked(*_args, **_kwargs):
    pytest.fail("should not prompt")


def _proc(returncode=0, stdout="", stderr=""):
    return subprocess.CompletedProcess([], returncode, stdout, stderr)


def test_a_saved_key_is_reused_without_creating_one(monkeypatch):
    monkeypatch.setattr(api_keys, "key_in_signed_in_account", lambda key: True)
    monkeypatch.setattr(api_keys, "generate_confluent_api_keys", lambda: pytest.fail("should not create"))
    monkeypatch.setattr(api_keys, "prompt_with_default", _fail_if_asked)
    assert api_keys.cloud_api_key(SAVED, deployed=False, email="a@b.com") == ("SAVEDKEY", "saved-secret")


def test_without_a_saved_key_one_is_created_without_asking(monkeypatch):
    monkeypatch.setattr(api_keys, "generate_confluent_api_keys", lambda: ("NEWKEY", "new-secret"))
    monkeypatch.setattr(api_keys, "prompt_with_default", _fail_if_asked)
    assert api_keys.cloud_api_key({}, False, "a@b.com") == ("NEWKEY", "new-secret")


def test_when_creating_fails_it_asks_for_a_key(monkeypatch):
    monkeypatch.setattr(api_keys, "generate_confluent_api_keys", lambda: (None, None))
    answers = iter(["TYPEDKEY", "typed-secret"])
    monkeypatch.setattr(api_keys, "prompt_with_default", lambda *a, **k: next(answers))
    assert api_keys.cloud_api_key({}, False, "a@b.com") == ("TYPEDKEY", "typed-secret")


def test_a_key_from_another_account_is_replaced_when_nothing_is_deployed(monkeypatch):
    monkeypatch.setattr(api_keys, "key_in_signed_in_account", lambda key: False)
    monkeypatch.setattr(api_keys, "generate_confluent_api_keys", lambda: ("NEWKEY", "new-secret"))
    creds = SAVED | {"CONFLUENT_DEPLOYED_AS": "old@b.com"}
    assert api_keys.cloud_api_key(creds, False, "a@b.com") == ("NEWKEY", "new-secret")


def test_a_key_from_another_account_stops_deploy_when_core_is_deployed(monkeypatch):
    monkeypatch.setattr(api_keys, "key_in_signed_in_account", lambda key: False)
    monkeypatch.setattr(api_keys, "generate_confluent_api_keys", lambda: pytest.fail("should not create"))
    creds = SAVED | {"CONFLUENT_DEPLOYED_AS": "old@b.com"}
    with pytest.raises(SystemExit, match=r"old@b\.com"):
        api_keys.cloud_api_key(creds, True, "a@b.com")


def test_a_network_error_while_checking_stops_deploy(monkeypatch):
    monkeypatch.setattr(api_keys.subprocess, "run", lambda *a, **k: _proc(1, stderr="connection reset"))
    with pytest.raises(SystemExit, match="Check your connection"):
        api_keys.key_in_signed_in_account("SAVEDKEY")


def test_forbidden_means_not_in_this_account(monkeypatch):
    monkeypatch.setattr(api_keys.subprocess, "run", lambda *a, **k: _proc(1, stderr="Forbidden Access"))
    assert api_keys.key_in_signed_in_account("SAVEDKEY") is False


def test_key_limit_prints_how_to_delete_one(monkeypatch, capsys):
    stderr = "Error: you have reached the limit of 10 api keys per user"
    monkeypatch.setattr(credentials.subprocess, "run", lambda *a, **k: _proc(1, stderr=stderr))
    assert credentials.generate_confluent_api_keys() == (None, None)
    assert "confluent api-key list --current-user" in capsys.readouterr().out


def test_created_key_uses_the_deploy_description(monkeypatch):
    seen = []

    def fake_run(argv, **_kwargs):
        seen.append(argv)
        return _proc(0, stdout=json.dumps({"api_key": "NEWKEY", "api_secret": "new-secret"}))

    monkeypatch.setattr(credentials.subprocess, "run", fake_run)
    assert credentials.generate_confluent_api_keys() == ("NEWKEY", "new-secret")
    argv = seen[0]
    assert argv[argv.index("--description") + 1] == "confluent-ai-ml deploy key"
    assert "--service-account" not in argv


def test_mask_hides_all_but_four_characters():
    assert api_keys.mask("ABCDEFGH") == "ABCD****"
    assert api_keys.mask("") == ""


@pytest.mark.parametrize("owner,email", [("", "a@b.com"), ("old@b.com", ""), ("", "")])
def test_an_unconfirmed_owner_stops_deploy_when_the_key_is_not_visible(monkeypatch, owner, email):
    monkeypatch.setattr(api_keys, "key_in_signed_in_account", lambda key: False)
    monkeypatch.setattr(api_keys, "generate_confluent_api_keys", lambda: pytest.fail("should not create"))
    creds = SAVED | ({"CONFLUENT_DEPLOYED_AS": owner} if owner else {})
    with pytest.raises(SystemExit, match="saved API key no longer works"):
        api_keys.cloud_api_key(creds, True, email)


def test_a_confirmed_owner_with_a_deleted_key_gets_a_new_one(monkeypatch):
    monkeypatch.setattr(api_keys, "key_in_signed_in_account", lambda key: False)
    monkeypatch.setattr(api_keys, "generate_confluent_api_keys", lambda: ("NEWKEY", "new-secret"))
    creds = SAVED | {"CONFLUENT_DEPLOYED_AS": "A@B.com"}
    assert api_keys.cloud_api_key(creds, True, "a@b.com") == ("NEWKEY", "new-secret")


def test_replacing_a_key_prints_the_full_id_and_how_to_delete_it(monkeypatch, capsys):
    monkeypatch.setattr(api_keys, "key_in_signed_in_account", lambda key: False)
    monkeypatch.setattr(api_keys, "generate_confluent_api_keys", lambda: ("NEWKEY", "new-secret"))
    api_keys.cloud_api_key(SAVED, False, "a@b.com")
    assert "confluent api-key delete SAVEDKEY" in capsys.readouterr().out


def test_the_fallback_secret_prompt_does_not_echo(monkeypatch):
    monkeypatch.setattr(api_keys, "generate_confluent_api_keys", lambda: (None, None))
    calls = []
    monkeypatch.setattr(api_keys, "prompt_with_default", lambda *a, **k: calls.append(k.get("secret")) or "x")
    api_keys.cloud_api_key({}, False, "a@b.com")
    assert calls == [None, True]


def test_prompt_with_default_secret_uses_getpass_and_reprompts(monkeypatch):
    from scripts.common import ui

    answers = iter(["", "s3cret"])
    monkeypatch.setattr(ui.getpass, "getpass", lambda *_: next(answers))
    monkeypatch.setattr("builtins.input", lambda *_: pytest.fail("should not echo"))
    assert ui.prompt_with_default("Secret", "", secret=True) == "s3cret"


def test_a_create_timeout_or_missing_cli_returns_none(monkeypatch, capsys):
    seen = {}

    def boom(*_a, **kwargs):
        seen.update(kwargs)
        raise subprocess.TimeoutExpired("confluent", 60)

    monkeypatch.setattr(credentials.subprocess, "run", boom)
    assert credentials.generate_confluent_api_keys() == (None, None)
    assert seen["timeout"] == 60
    assert "Error creating the API key" in capsys.readouterr().out
    monkeypatch.setattr(credentials.subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(FileNotFoundError("x")))
    assert credentials.generate_confluent_api_keys() == (None, None)
