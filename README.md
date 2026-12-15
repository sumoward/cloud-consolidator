# Cloud Consolidator

[![CI](https://github.com/sumoward/cloud-consolidator/actions/workflows/ci.yml/badge.svg)](https://github.com/sumoward/cloud-consolidator/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-1f7a4c.svg)](LICENSE)
[![Python](https://img.shields.io/badge/Python-uv-3776ab.svg)](pyproject.toml)

Open-source, non-destructive cloud-to-cloud migration and consolidation tool. Move and consolidate large libraries across **OneDrive**, **Google Drive**, **Dropbox**, and **Local Folders / Exports** (including Samsung Smart Switch & Google Takeout exports) with pre-flight inventory/quota checks, resumable chunked streaming, safe deduplication, and a local web UI.

## Core Guarantees

- **Read-only on source:** Source providers never delete, move, or modify your original files.
- **Bias toward safety on duplicates:** When duplicate detection is uncertain, the tool keeps both copies (suffixing the new copy) rather than risking data loss.
- **Zero-disk streaming:** Files stream in chunks directly from source to destination resumable upload sessions.
- **Resumable by design:** Every file, folder mapping, and transfer checkpoint is stored in SQLite so multi-day runs survive network drops, rate limits, and restarts.

## Features

- **Pre-flight inventory & quota check:** Counts files, total size, folder structure, and special/unexportable items (e.g., OneNote notebooks) on the source and compares against destination free quota before transferring a single byte.
- **Multi-tier safe deduplication:**
  1. Exact content hash (`sha256`, `sha1`, `md5`, `quickXorHash`, Dropbox `content_hash`)
  2. Exact relative path + byte size match (when hashes are unavailable across providers)
  3. Photo EXIF check (`DateTimeOriginal` + image dimensions + byte size)
  4. Conflict fallback: upload with a deterministic conflict suffix (`_copy`) so nothing is ever silently dropped
- **Performance optimizations for large libraries:**
  - Separate concurrency pools for small files vs. large files
  - Pre-created & cached destination folder-ID tree (avoids per-file path lookups)
  - Adaptive backoff honoring HTTP `429` / `Retry-After` and automatic OAuth token refresh
  - On-the-fly SHA-256 computation during streaming for cross-provider verification
- **Local Web UI & CLI:** Run from your browser (`http://127.0.0.1:8765`) or script via CLI.

## Quick Start (Local / PyCharm)

```bash
git clone https://github.com/sumoward/cloud-consolidator.git
cd cloud-consolidator

# Using uv (recommended)
uv sync --extra dev

# Or standard venv + pip
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### Launch the Local Web UI

```bash
uv run cloud-consolidator ui
# Opens http://127.0.0.1:8765
```

### CLI Examples

```bash
# List supported providers and auth status
uv run cloud-consolidator providers

# Pre-flight inventory & quota check (example with local folders)
uv run cloud-consolidator preflight \
  --source local --source-path /path/to/source \
  --dest local --dest-path /path/to/dest

# Run a migration (dry-run first)
uv run cloud-consolidator migrate \
  --source onedrive --source-path /Pictures \
  --dest gdrive --dest-path /Migrated/OneDrive/Pictures \
  --dry-run

# Resume an interrupted job
uv run cloud-consolidator resume <job-id>
```

## OAuth Setup (OneDrive / Google Drive / Dropbox)

Copy `.env.example` to `.env` and add your OAuth app credentials:

1. **Microsoft OneDrive:** Create an Azure App Registration (Personal Microsoft accounts / `consumers`), add redirect URI `http://127.0.0.1:8765/oauth/callback/onedrive`, and set `CLOUD_CONSOLIDATOR_ONEDRIVE_CLIENT_ID`.
2. **Google Drive:** In Google Cloud Console, enable the Google Drive API, create an OAuth 2.0 Client ID with redirect URI `http://127.0.0.1:8765/oauth/callback/gdrive`, and set `CLOUD_CONSOLIDATOR_GDRIVE_CLIENT_ID` and `CLOUD_CONSOLIDATOR_GDRIVE_CLIENT_SECRET`.
3. **Dropbox:** In the Dropbox App Console, create a Scoped App with `files.metadata.read`, `files.content.read`, `files.content.write`, `account_info.read`, add redirect URI `http://127.0.0.1:8765/oauth/callback/dropbox`, and set `CLOUD_CONSOLIDATOR_DROPBOX_CLIENT_ID` and `CLOUD_CONSOLIDATOR_DROPBOX_CLIENT_SECRET`.

> **Note on Samsung Cloud:** Samsung Cloud does not provide a public third-party API and migrated Gallery/Drive sync to OneDrive. Consolidate Samsung data by connecting **OneDrive** or importing a **Local Folder** (Smart Switch / takeout export).

## Running Tests

```bash
uv run pytest
uv run ruff check src tests
```

## License

MIT

## Documentation

- [Wiki](https://github.com/sumoward/cloud-consolidator/wiki) — project notes and AI lessons learned. In-repo seed pages are under [`wiki/`](wiki/Home.md) until published to the GitHub wiki.
- [Contributing](CONTRIBUTING.md)
- [Security](SECURITY.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)
- Licence: MIT — see [`LICENSE`](LICENSE).
