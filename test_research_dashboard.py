from fastapi.testclient import TestClient

import app as application


def test_infrastructure_dashboard_html():
    client = TestClient(application.app)
    response = client.get("/research/infrastructure")
    assert response.status_code == 200
    assert "Research infrastructure" in response.text
    assert "/system/research-capacity" in response.text