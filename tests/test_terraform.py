from __future__ import annotations

from pathlib import Path


def test_expensive_resources_default_off(project_root: Path) -> None:
    variables = (project_root / "terraform" / "variables.tf").read_text(encoding="utf-8")
    example = (project_root / "terraform" / "terraform.tfvars.example").read_text(encoding="utf-8")
    for flag in ("enable_kinesis", "enable_msk", "enable_msf", "enable_opensearch"):
        assert flag in variables
        assert f"{flag} = false" in example or f"{flag}     = false" in example or f"{flag}  = false" in example
    assert "default     = false" in variables


def test_iam_trusts_kinesisanalytics(project_root: Path) -> None:
    iam = (project_root / "terraform" / "main.tf").read_text(encoding="utf-8")
    assert "kinesisanalytics.amazonaws.com" in iam
    msf = (project_root / "terraform" / "msf.tf").read_text(encoding="utf-8")
    assert "aws_kinesisanalyticsv2_application" in msf
    assert "FLINK-1_18" in msf
