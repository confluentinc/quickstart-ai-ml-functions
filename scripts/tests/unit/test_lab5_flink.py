from unittest.mock import Mock

from scripts.common import terraform
from scripts.lab5 import lab5_flink


def test_create_pipeline_resumes_existing_table_without_waiting_for_an_incident(tmp_path, monkeypatch):
    state = tmp_path / "terraform" / "core" / "terraform.tfstate"
    state.parent.mkdir(parents=True)
    state.touch()
    monkeypatch.setattr(lab5_flink, "get_project_root", lambda: tmp_path)
    monkeypatch.setattr(
        lab5_flink,
        "run_terraform_output",
        lambda _: {
            "confluent_environment_id": "env-test",
            "confluent_flink_compute_pool_id": "lfcp-test",
            "confluent_kafka_cluster_display_name": "test-cluster",
            "confluent_kafka_cluster_id": "lkc-test",
            "cloud_provider": "aws",
            "cloud_region": "us-east-1",
        },
    )
    creds = {}
    monkeypatch.setattr(terraform, "extract_kafka_credentials", lambda *_: creds)
    monkeypatch.setattr(
        lab5_flink,
        "pipeline_statements",
        lambda _: [
            ("zone_anomalies", "CREATE MATERIALIZED TABLE zone_anomalies AS SELECT 1"),
            ("zone_incidents", "CREATE MATERIALIZED TABLE zone_incidents AS SELECT 1"),
        ],
    )
    monkeypatch.setattr(
        lab5_flink, "materialized_table", lambda table, _: {"stopped": True} if table == "zone_incidents" else None
    )

    submit = Mock()
    resume = Mock()
    wait = Mock()
    monkeypatch.setattr(lab5_flink, "submit", submit)
    monkeypatch.setattr(lab5_flink, "resume", resume)
    monkeypatch.setattr(lab5_flink, "end_offset", lambda *_: 0)
    monkeypatch.setattr(lab5_flink, "wait_for_new_result", wait)

    lab5_flink.create_pipeline()

    assert submit.call_args.args[:2] == (
        "lab5-zone-incidents",
        "CREATE OR ALTER MATERIALIZED TABLE zone_incidents AS SELECT 1",
    )
    resume.assert_called_once_with("zone_incidents", submit.call_args.args[2])
    wait.assert_called_once_with("zone_anomalies", creds, 0)
