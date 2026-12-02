"""Offline tests for the Windows-safe Confluent CLI helpers."""

import subprocess

from scripts.common import processes


def _fake_run(returncode, stdout):
    def run(*args, **kwargs):
        return subprocess.CompletedProcess(args, returncode, stdout=stdout, stderr="")

    return run


def test_exe_returns_full_path_for_a_cmd_shim_on_windows(monkeypatch):
    monkeypatch.setattr(processes, "WINDOWS", True)
    monkeypatch.setattr(processes.shutil, "which", lambda n: r"C:\tools\confluent.cmd")
    assert processes.exe("confluent") == r"C:\tools\confluent.cmd"


def test_exe_keeps_bare_name_for_a_real_exe(monkeypatch):
    monkeypatch.setattr(processes, "WINDOWS", True)
    monkeypatch.setattr(processes.shutil, "which", lambda n: r"C:\tools\confluent.exe")
    assert processes.exe("confluent") == "confluent"


def test_cli_json_skips_a_notice_before_the_json(monkeypatch):
    monkeypatch.setattr(processes.subprocess, "run", _fake_run(0, 'Update available\n{"name": "x"}'))
    assert processes.cli_json("context", "describe") == {"name": "x"}


def test_cli_json_returns_none_on_failure(monkeypatch):
    monkeypatch.setattr(processes.subprocess, "run", _fake_run(1, '{"name": "x"}'))
    assert processes.cli_json("context", "describe") is None


def test_signed_in_email_reads_the_context_name(monkeypatch):
    monkeypatch.setattr(processes, "cli_json", lambda *a: {"name": "login-a@b.com-https://confluent.cloud"})
    assert processes.signed_in_email() == "a@b.com"


def test_signed_in_email_is_empty_when_unreadable(monkeypatch):
    monkeypatch.setattr(processes, "cli_json", lambda *a: None)
    assert processes.signed_in_email() == ""
