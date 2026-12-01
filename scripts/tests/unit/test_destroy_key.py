"""Unit tests for destroy deleting the deploy key. No network, no real confluent."""

import subprocess

from dotenv import dotenv_values

from scripts.common import api_keys, destroy
from scripts.common.processes import exe

KEY, SECRET = "TF_VAR_confluent_cloud_api_key", "TF_VAR_confluent_cloud_api_secret"


def _creds(tmp_path):
    f = tmp_path / "credentials.env"
    f.write_text(f"{KEY}=SAVEDKEY\n{SECRET}=saved-secret\nCONFLUENT_DEPLOYED_AS=a@b.com\n")
    return f


def _fake_iam(monkeypatch, get, delete=(204, {})):
    calls = []

    def fake(method, key, secret):
        calls.append(method)
        return get if method == "GET" else delete

    monkeypatch.setattr(api_keys, "iam_api_key", fake)
    return calls


def test_a_deploy_key_deletes_itself_and_is_forgotten(tmp_path, monkeypatch):
    f = _creds(tmp_path)
    calls = _fake_iam(monkeypatch, (200, {"spec": {"description": "confluent-ai-ml deploy key"}}))
    api_keys.delete_deploy_key(f)
    assert calls == ["GET", "DELETE"]
    assert KEY not in dotenv_values(f)
    assert SECRET not in dotenv_values(f)


def test_a_key_without_the_deploy_description_is_kept(tmp_path, monkeypatch, capsys):
    f = _creds(tmp_path)
    calls = _fake_iam(monkeypatch, (200, {"spec": {"description": "confluent-ai-ml setup key"}}))
    api_keys.delete_deploy_key(f)
    assert "DELETE" not in calls
    assert dotenv_values(f)[KEY] == "SAVEDKEY"
    assert "confluent api-key delete SAVEDKEY" in capsys.readouterr().out


def test_the_cli_deletes_it_when_the_api_is_unreachable(tmp_path, monkeypatch):
    f = _creds(tmp_path)
    _fake_iam(monkeypatch, (None, {}))
    monkeypatch.setattr(api_keys, "cli_json", lambda *a: {"description": "x deploy key"})
    argv = []

    def fake_run(cmd, **kw):
        argv.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(api_keys.subprocess, "run", fake_run)
    api_keys.delete_deploy_key(f)
    assert argv == [[exe("confluent"), "api-key", "delete", "SAVEDKEY", "--force"]]
    assert KEY not in dotenv_values(f)


def test_the_cli_leaves_a_non_deploy_key_alone(tmp_path, monkeypatch):
    f = _creds(tmp_path)
    _fake_iam(monkeypatch, (None, {}))
    monkeypatch.setattr(api_keys, "cli_json", lambda *a: {"description": "setup key"})
    monkeypatch.setattr(api_keys.subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(AssertionError))
    api_keys.delete_deploy_key(f)
    assert dotenv_values(f)[KEY] == "SAVEDKEY"


def test_it_says_how_to_delete_by_hand_when_both_fail(tmp_path, monkeypatch, capsys):
    f = _creds(tmp_path)
    _fake_iam(monkeypatch, (None, {}))
    monkeypatch.setattr(api_keys, "cli_json", lambda *a: None)
    api_keys.delete_deploy_key(f)
    assert "confluent api-key delete SAVEDKEY" in capsys.readouterr().out
    assert dotenv_values(f)[KEY] == "SAVEDKEY"


def test_it_says_how_to_delete_by_hand_when_the_cli_delete_fails(tmp_path, monkeypatch, capsys):
    f = _creds(tmp_path)
    _fake_iam(monkeypatch, (None, {}))
    monkeypatch.setattr(api_keys, "cli_json", lambda *a: {"description": "x deploy key"})
    monkeypatch.setattr(api_keys.subprocess, "run", lambda c, **k: subprocess.CompletedProcess(c, 1, "", "no"))
    api_keys.delete_deploy_key(f)
    assert "confluent api-key delete SAVEDKEY" in capsys.readouterr().out


def test_edit_env_sets_and_removes(tmp_path):
    f = _creds(tmp_path)
    assert api_keys.edit_env(f, {"NEW": "1", "CONFLUENT_DEPLOYED_AS": None, "MISSING": None})
    values = dotenv_values(f)
    assert values["NEW"] == "1"
    assert "CONFLUENT_DEPLOYED_AS" not in values


def _root(tmp_path, core_state):
    _creds(tmp_path)
    core = tmp_path / "terraform" / "core"
    core.mkdir(parents=True)
    if core_state:
        (core / "terraform.tfstate").write_text("{}")
    return tmp_path


def test_destroy_keeps_the_key_when_core_was_not_destroyed(tmp_path, monkeypatch):
    root = _root(tmp_path, core_state=True)
    monkeypatch.setattr(destroy, "delete_deploy_key", lambda f: (_ for _ in ()).throw(AssertionError))
    monkeypatch.setattr("builtins.input", lambda *_: (_ for _ in ()).throw(AssertionError))
    destroy.finish_destroy(root, testing=False, all_destroyed=True)
    assert (root / "credentials.env").exists()


def test_a_failed_lab_destroy_keeps_the_key_and_does_not_prompt(tmp_path, monkeypatch):
    root = _root(tmp_path, core_state=False)  # core is gone, but a lab destroy failed
    monkeypatch.setattr(destroy, "delete_deploy_key", lambda f: (_ for _ in ()).throw(AssertionError))
    monkeypatch.setattr("builtins.input", lambda *_: (_ for _ in ()).throw(AssertionError))
    destroy.finish_destroy(root, testing=False, all_destroyed=False)
    assert dotenv_values(root / "credentials.env")[KEY] == "SAVEDKEY"


def test_testing_mode_never_deletes_or_prompts(tmp_path, monkeypatch):
    root = _root(tmp_path, core_state=False)
    monkeypatch.setattr(destroy, "delete_deploy_key", lambda f: (_ for _ in ()).throw(AssertionError))
    monkeypatch.setattr("builtins.input", lambda *_: (_ for _ in ()).throw(AssertionError))
    destroy.finish_destroy(root, testing=True, all_destroyed=True)
    assert dotenv_values(root / "credentials.env")["CONFLUENT_DEPLOYED_AS"] == "a@b.com"


def test_destroy_asks_before_deleting_credentials_env(tmp_path, monkeypatch):
    root = _root(tmp_path, core_state=False)
    deleted = []
    monkeypatch.setattr(destroy, "delete_deploy_key", deleted.append)
    monkeypatch.setattr("builtins.input", lambda *_: "")
    destroy.finish_destroy(root, testing=False, all_destroyed=True)
    assert len(deleted) == 1
    assert (root / "credentials.env").exists()
    assert "CONFLUENT_DEPLOYED_AS" not in dotenv_values(root / "credentials.env")
    monkeypatch.setattr("builtins.input", lambda *_: "y")
    destroy.finish_destroy(root, testing=False, all_destroyed=True)
    assert not (root / "credentials.env").exists()


def test_the_cli_path_says_when_it_keeps_a_non_deploy_key(tmp_path, monkeypatch, capsys):
    f = _creds(tmp_path)
    _fake_iam(monkeypatch, (None, {}))
    monkeypatch.setattr(api_keys, "cli_json", lambda *a: {"description": "mine"})
    api_keys.delete_deploy_key(f)
    assert "Kept API key SAVEDKEY (not created by deploy)" in capsys.readouterr().out


def test_a_leftover_core_state_is_explained_and_not_called_complete(tmp_path, monkeypatch, capsys):
    root = _root(tmp_path, core_state=True)
    monkeypatch.setattr("builtins.input", lambda *_: (_ for _ in ()).throw(AssertionError))
    destroy.finish_destroy(root, testing=False, all_destroyed=True)
    out = capsys.readouterr().out
    assert "couldn't be removed" in out
    assert "Destroy process completed" not in out


def test_an_eof_on_the_credentials_question_means_no(tmp_path, monkeypatch):
    root = _root(tmp_path, core_state=False)
    monkeypatch.setattr(destroy, "delete_deploy_key", lambda f: None)
    monkeypatch.setattr("builtins.input", lambda *_: (_ for _ in ()).throw(EOFError))
    destroy.finish_destroy(root, testing=False, all_destroyed=True)
    assert (root / "credentials.env").exists()


def test_a_locked_credentials_file_is_reported(tmp_path, monkeypatch, capsys):
    root = _root(tmp_path, core_state=False)
    monkeypatch.setattr(destroy, "delete_deploy_key", lambda f: None)
    monkeypatch.setattr("builtins.input", lambda *_: "y")

    def locked(self, *a, **k):
        raise PermissionError("locked")

    monkeypatch.setattr(destroy.Path, "unlink", locked)
    destroy.finish_destroy(root, testing=False, all_destroyed=True)
    assert "Couldn't delete credentials.env" in capsys.readouterr().out
