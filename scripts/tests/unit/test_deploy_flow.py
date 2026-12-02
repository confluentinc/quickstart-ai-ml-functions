import pytest

from scripts import deploy


def test_a_lab_on_the_command_line_skips_the_menu(monkeypatch):
    monkeypatch.setattr(deploy, "prompt_choice", lambda *a: pytest.fail("asked"))
    assert deploy.choose_labs("lab2") == ["lab2"]


def test_all_labs_deploys_every_lab(monkeypatch):
    monkeypatch.setattr(deploy, "prompt_choice", lambda text, options: options[0])
    assert deploy.choose_labs(None) == deploy.ALL_LABS


def test_the_menu_lists_all_then_each_lab(monkeypatch):
    seen = {}
    monkeypatch.setattr(deploy, "prompt_choice", lambda text, options: seen.setdefault("o", options)[1])
    assert deploy.choose_labs(None) == [deploy.ALL_LABS[0]]
    assert seen["o"] == ["All labs", *(deploy.LAB_NAMES.get(lab, lab) for lab in deploy.ALL_LABS)]


def test_summary_never_shows_a_secret():
    lines = deploy.summary_lines(
        {
            "TF_VAR_confluent_cloud_api_key": "ABCDEFGH",
            "TF_VAR_confluent_cloud_api_secret": "s3cr3tvalue",
            "CONFLUENT_PASSWORD": "pw123456",
        }
    )
    assert not any("s3cr3tvalue" in line or "pw123456" in line for line in lines)
    assert any("ABCD****" in line for line in lines)
