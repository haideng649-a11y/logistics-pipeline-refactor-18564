# License and Data Provenance (`logistics-pipeline-refactor-18564`)

- **SPDX-License-Identifier (Original Source Code & Scripts)**: `MIT`
- **SPDX-License-Identifier (Synthetic Logistics Datasets, Schemas & Documentation)**: `CC0-1.0`

## 1. Originality & Zero-PII Synthetic Data Attestation
All task instructions (`instruction.md`), legacy multi-tier hub logistics ingestion and dispatch pipeline modules (`workspace/ingest/`, `workspace/pipeline/`, `workspace/dispatch_api/`, `workspace/common/`), SQL migrations (`workspace/migrations/`), deterministic synthetic waybill and scanner stream generator (`workspace/seed_data.py`, `seed=18564`), initial corrupted snapshot (`workspace/S0/`), reference refactored implementation (`solution/`), five-node milestone DAG and checkpoint scripts (`milestones/`), black-box grading tests (`tests/`), and verification/audit harnesses (`scripts/`) in `logistics-pipeline-refactor-18564` were **100% originally authored from scratch** for Ultra-Long-Horizon engineering benchmark evaluation (never created by stripping commits or specifications from an existing open-source repository).

- **100% Synthetic Logistics Data Guarantee (`seed=18564`)**: Every transit hub identifier (`HUB-SH`, `HUB-SZ`, `HUB-LAX`), wave identifier (`W01`..`W23`), fleet truck identifier (`TRK-01`..`TRK-99`, including boundary truck `TRK-07` and overflow trucks `TRK-08`, `TRK-09`), waybill number (`12,000` deterministic synthetic waybills including pinned public cases `WB-9551-A`, `WB-9551-B`, `WB-9551-C`, `WB-9551-D`, boundary waybills `WB-9551-T07A`, `WB-9551-T07B`, and dynamically generated hidden prefix `WB-HID-*` waybills), and scan event (`36,000` deterministic raw scan events covering normal `SCAN_IN`, scanner-jitter duplicate resends, out-of-order arrivals, cross-midnight late arrivals, conflicting payload quarantine probes, and `SCAN_VOID` pallet deductions) is generated algorithmically from `random.Random(18564)`.
- **Zero Real PII / Zero Live Secrets / Zero Host Path Leaks**: No real enterprise logistics records, carrier bills of lading, customer names, phone numbers, street addresses, workstation paths, or production API keys/credentials exist anywhere in this repository. All database and service credentials in `compose.yaml` (`pipe_rw` / `verifier_ro`) are strictly local synthetic container-only placeholders operating on an isolated `internal: true` bridge network.

## 2. Explicit Perpetual AI Model Evaluation, Research & Authorized Post-Training Grant
Permission is hereby granted to authorized licensees, free of charge, on a **perpetual, worldwide, irrevocable, royalty-free, transferable, and sublicensable** basis, to use, copy, modify, adapt, rewrite, translate, redistribute, benchmark, evaluate, and incorporate all original materials in this repository—including source code, task specifications, synthetic datasets, schemas, milestone graphs, and execution traces—into **AI model evaluation benchmarks, authorized private AI model training / post-training / reinforcement learning (RL) pipelines, and commercial or non-commercial derivative works**. Note: `task.toml` retains the standard `harbor-canary` anti-web-scraping sentinel solely to prevent accidental ingestion by public third-party web crawlers and preserve benchmark evaluation integrity.

## 3. Upstream Third-Party Runtime & Container SPDX Summary
All upstream container images and Python wheel packages cached in `vendor/` retain their original upstream open-source licenses without modification (documented 1-to-1 by wheel filename in `THIRD_PARTY_NOTICES.md`):

| Component | Locked Version / Digest | SPDX License Identifier |
| :--- | :--- | :--- |
| Python Base Image (`python:3.12.8-slim-bookworm`) | `sha256:2199a62885a12290dc9c5be3ca0681d367576ab7bf037da120e564723292a2f0` | `PSF-2.0` |
| PostgreSQL 16 (`postgres:16.6-alpine3.20`) | `sha256:1e59919c179e296eaf3cc701f4d50bab5c393d7ed9746c188c9d519489c998dc` | `PostgreSQL` |
| Redis 7.2 (`redis:7.2-alpine`) | `sha256:2f66de68111e64c3927859f158f8e666066dae2b97d9f82770a6f37a5aa1c335` | `BSD-3-Clause` |
| FastAPI / Starlette / Uvicorn / Pydantic / SQLAlchemy / Alembic / Pytest / Mutmut | `requirements.lock` & `vendor/SHA256SUMS` | `MIT` / `BSD-3-Clause` / `Apache-2.0` |
| Psycopg 3 (`psycopg`, `psycopg-binary`) | `3.2.3` (`vendor/SHA256SUMS`) | `LGPL-3.0-only` |
| Certifi (`certifi`) | `2026.11.20` (`vendor/SHA256SUMS`) | `MPL-2.0` |
| Redis-py (`redis`) | `5.2.1` (`vendor/SHA256SUMS`) | `MIT` |

## 4. Full MIT License Text (Original Code)
MIT License

Copyright (c) 2026 Task Authors

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.

## 5. CC0-1.0 Universal Public Domain Dedication Summary (Synthetic Data & Documentation)
To the extent possible under law, the authors have waived all copyright and related or neighboring rights to the synthetic logistics waybill datasets (`seed=18564`), initial snapshots (`S0`), and benchmark documentation in `logistics-pipeline-refactor-18564` under the **Creative Commons CC0 1.0 Universal (`CC0-1.0`)** Public Domain Dedication (`https://creativecommons.org/publicdomain/zero/1.0/`).
