"""Shared fixtures for unit tests. Unit tests never touch real AWS."""

import pytest


@pytest.fixture(autouse=True)
def fake_aws_credentials(monkeypatch):
    """Force dummy credentials so that moto is the only thing boto3 can talk to."""
    for key, value in {
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_SESSION_TOKEN": "testing",
        "AWS_SECURITY_TOKEN": "testing",
        "AWS_DEFAULT_REGION": "ap-south-1",
        "AWS_REGION": "ap-south-1",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
