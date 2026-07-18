from __future__ import annotations

import time

from fastapi.testclient import TestClient

from replay_engine.app.core.config import Settings
from replay_engine.app.main import create_app


def test_health_dataset_lifecycle_and_websocket_disconnect(
    settings: Settings, csv_writer: object
) -> None:
    csv_writer(  # type: ignore[operator]
        "API_5minute.csv",
        [
            "2025-06-02 09:15:00,100,102,99,101,10,NSE",
            "2025-06-02 09:20:00,101,103,100,102,12,NSE",
        ],
    )
    with TestClient(create_app(settings)) as client:
        assert client.get("/health").json() == {
            "status": "ok",
            "service": "stockpilot-replay",
        }
        scan = client.post("/api/v1/datasets/scan", json={})
        assert scan.status_code == 200
        normalized = client.post("/api/v1/datasets/normalize", json={})
        assert normalized.status_code == 201, normalized.text
        dataset_id = normalized.json()[0]["dataset_id"]
        created = client.post(
            "/api/v1/replays", json={"dataset_ids": [dataset_id], "mode": "maximum"}
        )
        assert created.status_code == 201
        replay_id = created.json()["replay_id"]
        with client.websocket_connect(f"/api/v1/replays/{replay_id}/stream") as websocket:
            assert client.post(f"/api/v1/replays/{replay_id}/start").status_code == 202
            assert websocket.receive_json()["event_type"] == "replay.started"
            assert websocket.receive_json()["event_type"] == "candle.closed"
        for _ in range(100):
            state = client.get(f"/api/v1/replays/{replay_id}").json()["state"]
            if state == "completed":
                break
            time.sleep(0.005)
        assert state == "completed"


def test_structured_validation_and_not_found_errors(settings: Settings) -> None:
    with TestClient(create_app(settings)) as client:
        invalid = client.post("/api/v1/replays", json={"dataset_ids": []})
        assert invalid.status_code == 422
        assert invalid.json()["error"]["code"] == "validation_error"
        missing = client.get("/api/v1/datasets/not-an-id")
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "not_found"
