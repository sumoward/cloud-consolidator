from __future__ import annotations

import asyncio
from pathlib import Path

from fastapi.testclient import TestClient

from cloud_consolidator.config import Settings
from cloud_consolidator.web.app import create_app


def test_web_api_providers_preflight_and_job(tmp_path: Path) -> None:
    src = tmp_path / "src"
    dst = tmp_path / "dst"
    src.mkdir()
    dst.mkdir()
    (src / "hello.txt").write_text("hello cloud", encoding="utf-8")

    settings = Settings(data_dir=str(tmp_path / "data"))
    app = create_app(settings)

    with TestClient(app) as client:
        assert client.get("/api/health").json() == {"status": "ok"}
        assert "Cloud Consolidator" in client.get("/").text

        providers = client.get("/api/providers").json()
        ids = {p["id"] for p in providers}
        assert {"onedrive", "gdrive", "dropbox", "local"} <= ids

        pf = client.post(
            "/api/preflight",
            json={
                "source_provider": "local",
                "source_path": str(src),
                "dest_provider": "local",
                "dest_path": str(dst),
            },
        )
        assert pf.status_code == 200
        body = pf.json()
        assert body["source_inventory"]["total_files"] == 1
        assert body["estimated_transfer_files"] == 1

        start = client.post(
            "/api/jobs",
            json={
                "source_provider": "local",
                "source_path": str(src),
                "dest_provider": "local",
                "dest_path": str(dst),
                "dry_run": False,
            },
        )
        assert start.status_code == 200
        job_id = start.json()["id"]

        # Wait briefly for background task to complete
        for _ in range(30):
            job_resp = client.get(f"/api/jobs/{job_id}").json()
            if job_resp["status"] == "completed":
                break
            asyncio.run(asyncio.sleep(0.05))

        assert job_resp["status"] == "completed"
        assert job_resp["completed_files"] == 1
        assert (dst / "hello.txt").read_text(encoding="utf-8") == "hello cloud"

        items = client.get(f"/api/jobs/{job_id}/items").json()
        assert len(items) == 1
        assert items[0]["status"] == "completed"
        assert items[0]["sha256"]
