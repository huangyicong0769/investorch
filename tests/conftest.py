"""Allow independent clients to share a test instance, then retire only test-owned services."""

import pytest

from investorch.api import Client


@pytest.fixture(autouse=True)
def stop_test_services(tmp_path):
    yield
    for path in tmp_path.rglob(".investorch-service/endpoint.json"):
        root = path.parent.parent
        if root.resolve().is_relative_to(tmp_path.resolve()):
            client = Client(root)
            if client.service.status()["state"] in {"running", "version_mismatch", "stopping"}:
                client.service.stop(force=True)
