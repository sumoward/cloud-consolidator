from __future__ import annotations

import asyncio
import webbrowser
from typing import Annotated

import typer
import uvicorn
from rich.console import Console
from rich.panel import Panel
from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn
from rich.table import Table

from cloud_consolidator.config import Settings, TokenStore
from cloud_consolidator.engine import MigrationEngine
from cloud_consolidator.providers.registry import ProviderRegistry
from cloud_consolidator.state import StateStore

app = typer.Typer(
    name="cloud-consolidator",
    help="Non-destructive cloud-to-cloud migration & consolidation tool.",
    no_args_is_help=True,
)
console = Console()


def _fmt_bytes(num: int | None) -> str:
    if num is None:
        return "Unlimited / Unknown"
    value = float(num)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(value) < 1024.0:
            return f"{value:.2f} {unit}"
        value /= 1024.0
    return f"{value:.2f} PiB"


def _build_runtime() -> tuple[Settings, ProviderRegistry, StateStore, MigrationEngine]:
    settings = Settings()
    tokens = TokenStore(settings.tokens_path)
    registry = ProviderRegistry(settings, tokens)
    store = StateStore(settings.db_path)
    engine = MigrationEngine(settings, registry, store)
    return settings, registry, store, engine


@app.command()
def providers() -> None:
    """List supported cloud providers and their connection status."""
    _, registry, _, _ = _build_runtime()
    table = Table(title="Supported Cloud Providers")
    table.add_column("ID", style="cyan", no_wrap=True)
    table.add_column("Name", style="bold")
    table.add_column("Configured")
    table.add_column("Connected")
    table.add_column("Account")
    for p in registry.list_descriptors():
        table.add_row(
            p.id,
            p.name,
            "Yes" if p.configured else "No (.env)",
            "[green]Connected[/green]" if p.connected else "Not connected",
            p.account_label or "-",
        )
    console.print(table)


@app.command()
def preflight(
    source: Annotated[str, typer.Option("--source", "-s", help="Source provider ID")],
    source_path: Annotated[str, typer.Option("--source-path", help="Source folder path")] = "/",
    dest: Annotated[str, typer.Option("--dest", "-d", help="Destination provider ID")] = "gdrive",
    dest_path: Annotated[str, typer.Option("--dest-path", help="Destination folder path")] = "/",
) -> None:
    """Inspect source inventory, destination quota, and estimated duplicates before migrating."""
    _, _, store, engine = _build_runtime()

    async def _run() -> None:
        await store.initialize()
        try:
            with console.status("Scanning source inventory and destination quota..."):
                report = await engine.preflight(source, source_path, dest, dest_path)

            inv = report.source_inventory
            quota = report.dest_quota
            summary = Table(title="Pre-flight Inventory & Quota Report", show_header=False)
            summary.add_column("Metric", style="bold cyan")
            summary.add_column("Value")
            summary.add_row("Source", f"{inv.provider}:{inv.root_path}")
            summary.add_row(
                "Source files / folders",
                f"{inv.total_files:,} files in {inv.total_folders:,} folders",
            )
            summary.add_row("Source total size", _fmt_bytes(inv.total_bytes))
            summary.add_row(
                "Photos / Videos", f"{inv.photo_count:,} photos, {inv.video_count:,} videos"
            )
            summary.add_row(
                "Destination",
                f"{quota.provider}:{dest_path} ({quota.account_label or 'connected'})",
            )
            summary.add_row("Destination free space", _fmt_bytes(quota.free_bytes))
            summary.add_row(
                "Estimated exact duplicates", f"{report.estimated_duplicates:,} (will skip)"
            )
            summary.add_row(
                "Estimated transfer",
                f"{report.estimated_transfer_files:,} files ({_fmt_bytes(report.estimated_transfer_bytes)})",
            )
            space_text = (
                "[green]Yes[/green]"
                if report.enough_space
                else "[red]No[/red]"
                if report.enough_space is False
                else "Unknown"
            )
            summary.add_row("Enough destination space?", space_text)
            if report.estimated_days_at_daily_cap is not None:
                summary.add_row(
                    "Est. days at daily cap", f"{report.estimated_days_at_daily_cap:.2f} day(s)"
                )
            console.print(summary)

            if report.warnings:
                console.print(
                    Panel(
                        "\n".join(f"- {w}" for w in report.warnings),
                        title="Warnings",
                        border_style="yellow",
                    )
                )
        finally:
            await store.close()

    asyncio.run(_run())


@app.command()
def migrate(
    source: Annotated[str, typer.Option("--source", "-s", help="Source provider ID")],
    source_path: Annotated[str, typer.Option("--source-path", help="Source folder path")] = "/",
    dest: Annotated[str, typer.Option("--dest", "-d", help="Destination provider ID")] = "gdrive",
    dest_path: Annotated[str, typer.Option("--dest-path", help="Destination folder path")] = "/",
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="Plan and dedupe without uploading")
    ] = False,
) -> None:
    """Run a non-destructive migration from source to destination."""
    _, _, store, engine = _build_runtime()

    async def _run() -> None:
        await store.initialize()
        try:
            with Progress(
                SpinnerColumn(),
                TextColumn("[progress.description]{task.description}"),
                BarColumn(),
                TextColumn("{task.completed}/{task.total}"),
                console=console,
            ) as progress:
                task_id = progress.add_task("Planning migration...", total=None)

                def _on_progress(job_state: object) -> None:
                    done = (
                        job_state.completed_files  # type: ignore[attr-defined]
                        + job_state.skipped_duplicates  # type: ignore[attr-defined]
                        + job_state.skipped_special  # type: ignore[attr-defined]
                        + job_state.failed_files  # type: ignore[attr-defined]
                    )
                    total = max(1, job_state.total_files)  # type: ignore[attr-defined]
                    progress.update(
                        task_id,
                        total=total,
                        completed=done,
                        description=f"Job {job_state.id} ({job_state.status.value})",  # type: ignore[attr-defined]
                    )

                job = await engine.start_job(
                    source_provider_id=source,
                    source_path=source_path,
                    dest_provider_id=dest,
                    dest_path=dest_path,
                    dry_run=dry_run,
                    on_progress=_on_progress,
                )

            verb = "would transfer" if job.dry_run else "transferred"
            suffix_verb = "would keep as suffixed copies" if job.dry_run else "kept as suffixed copies"
            console.print(
                f"[bold green]Job {job.id} finished ({job.status.value})[/bold green]: "
                f"{job.completed_files} {verb} ({_fmt_bytes(job.completed_bytes)}), "
                f"{job.skipped_duplicates} exact duplicates skipped, "
                f"{job.kept_with_suffix} {suffix_verb}, "
                f"{job.failed_files} failed."
            )
        finally:
            await store.close()

    asyncio.run(_run())


@app.command()
def resume(job_id: Annotated[str, typer.Argument(help="Job ID to resume")]) -> None:
    """Resume a paused or interrupted migration job."""
    _, _, store, engine = _build_runtime()

    async def _run() -> None:
        await store.initialize()
        try:
            job = await engine.execute_job(job_id)
            console.print(
                f"Job {job.id} -> {job.status.value} "
                f"({job.completed_files}/{job.total_files} transferred, {job.failed_files} failed)"
            )
        finally:
            await store.close()

    asyncio.run(_run())


@app.command()
def jobs() -> None:
    """Show recent migration jobs and their status."""
    _, _, store, _ = _build_runtime()

    async def _run() -> None:
        await store.initialize()
        try:
            items = await store.list_jobs()
            table = Table(title="Migration Jobs")
            table.add_column("ID", style="cyan")
            table.add_column("Route")
            table.add_column("Status")
            table.add_column("Transferred")
            table.add_column("Dupes Skipped")
            table.add_column("Failed")
            for j in items:
                table.add_row(
                    j.id,
                    f"{j.source_provider}:{j.source_path} -> {j.dest_provider}:{j.dest_path}",
                    j.status.value + (" (dry-run)" if j.dry_run else ""),
                    f"{j.completed_files}/{j.total_files}",
                    str(j.skipped_duplicates),
                    str(j.failed_files),
                )
            console.print(table)
        finally:
            await store.close()

    asyncio.run(_run())


@app.command()
def ui(
    host: Annotated[str, typer.Option("--host", help="Bind host")] = "127.0.0.1",
    port: Annotated[int, typer.Option("--port", help="Bind port")] = 8765,
    open_browser: Annotated[
        bool, typer.Option("--open/--no-open", help="Open browser automatically")
    ] = False,
) -> None:
    """Start the local web dashboard."""
    url = f"http://{host}:{port}"
    console.print(f"Starting Cloud Consolidator Web UI at [bold cyan]{url}[/bold cyan]")
    if open_browser:
        webbrowser.open(url)
    uvicorn.run("cloud_consolidator.web.app:create_app", factory=True, host=host, port=port)


if __name__ == "__main__":
    app()
