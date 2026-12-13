from __future__ import annotations

import secrets
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import BaseModel

from cloud_consolidator.config import Settings, TokenStore
from cloud_consolidator.engine import MigrationEngine
from cloud_consolidator.models import (
    JobItemRecord,
    MigrationJob,
    PreflightReport,
    ProviderDescriptor,
    TransferStatus,
)
from cloud_consolidator.providers.base import ProviderError, generate_pkce_pair
from cloud_consolidator.providers.registry import ProviderRegistry
from cloud_consolidator.state import StateStore

STATIC_DIR = Path(__file__).parent / "static"


class PreflightRequest(BaseModel):
    source_provider: str
    source_path: str = "/"
    dest_provider: str
    dest_path: str = "/"


class StartMigrationRequest(BaseModel):
    source_provider: str
    source_path: str = "/"
    dest_provider: str
    dest_path: str = "/"
    dry_run: bool = False


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or Settings()
    tokens = TokenStore(cfg.tokens_path)
    registry = ProviderRegistry(cfg, tokens)
    store = StateStore(cfg.db_path)
    engine = MigrationEngine(cfg, registry, store)
    oauth_states: dict[str, tuple[str, str]] = {}

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await store.initialize()
        try:
            yield
        finally:
            await store.close()

    app = FastAPI(
        title="Cloud Consolidator",
        description="Non-destructive cloud-to-cloud migration & consolidation dashboard",
        version="0.1.0",
        lifespan=lifespan,
    )

    @app.get("/", response_class=HTMLResponse)
    async def index() -> HTMLResponse:
        html_path = STATIC_DIR / "index.html"
        return HTMLResponse(html_path.read_text(encoding="utf-8"))

    @app.get("/api/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/providers", response_model=list[ProviderDescriptor])
    async def list_providers() -> list[ProviderDescriptor]:
        return registry.list_descriptors()

    @app.get("/oauth/start/{provider_id}")
    async def oauth_start(provider_id: str) -> RedirectResponse:
        try:
            provider = registry.get(provider_id)
            verifier, challenge = generate_pkce_pair()
            state = secrets.token_urlsafe(24)
            oauth_states[state] = (provider_id, verifier)
            url = provider.get_authorize_url(state=state, code_challenge=challenge)
            return RedirectResponse(url)
        except (ProviderError, NotImplementedError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/oauth/callback/{provider_id}")
    async def oauth_callback(
        provider_id: str,
        code: str = Query(...),
        state: str = Query(...),
    ) -> RedirectResponse:
        saved = oauth_states.pop(state, None)
        if saved is None or saved[0] != provider_id:
            raise HTTPException(status_code=400, detail="Invalid or expired OAuth state")
        _, verifier = saved
        try:
            provider = registry.get(provider_id)
            await provider.exchange_code(code=code, code_verifier=verifier)
            return RedirectResponse("/?connected=" + provider_id)
        except ProviderError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/providers/{provider_id}/disconnect")
    async def disconnect_provider(provider_id: str) -> dict[str, str]:
        try:
            provider = registry.get(provider_id)
            await provider.disconnect()
            return {"status": "disconnected", "provider": provider_id}
        except ProviderError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/preflight", response_model=PreflightReport)
    async def run_preflight(req: PreflightRequest) -> PreflightReport:
        try:
            return await engine.preflight(
                req.source_provider,
                req.source_path,
                req.dest_provider,
                req.dest_path,
            )
        except ProviderError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/jobs", response_model=MigrationJob)
    async def start_migration(req: StartMigrationRequest) -> MigrationJob:
        try:
            registry.get(req.source_provider)
            registry.get(req.dest_provider)
        except ProviderError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        job_id = uuid.uuid4().hex[:12]
        job = await store.create_job(
            job_id=job_id,
            source_provider=req.source_provider,
            source_path=req.source_path,
            dest_provider=req.dest_provider,
            dest_path=req.dest_path,
            dry_run=req.dry_run,
        )
        engine.start_job_background(job_id=job_id)
        return job

    @app.get("/api/jobs", response_model=list[MigrationJob])
    async def list_jobs() -> list[MigrationJob]:
        return await store.list_jobs()

    @app.get("/api/jobs/{job_id}", response_model=MigrationJob)
    async def get_job(job_id: str) -> MigrationJob:
        job = await store.get_job(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Job not found")
        return job

    @app.get("/api/jobs/{job_id}/items", response_model=list[JobItemRecord])
    async def get_job_items(
        job_id: str,
        status: TransferStatus | None = None,
        limit: int = Query(default=200, ge=1, le=2000),
    ) -> list[JobItemRecord]:
        return await store.get_items(job_id, status=status, limit=limit)

    @app.post("/api/jobs/{job_id}/pause")
    async def pause_job(job_id: str) -> dict[str, str]:
        engine.request_pause(job_id)
        return {"status": "pausing", "job_id": job_id}

    @app.post("/api/jobs/{job_id}/resume", response_model=MigrationJob)
    async def resume_job(job_id: str) -> MigrationJob:
        job = await store.get_job(job_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Job not found")
        if not engine.is_running(job_id):
            engine.start_job_background(job_id=job_id)
        return job

    return app
