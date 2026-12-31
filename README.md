# Logistics Dispatch Data Pipeline Refactor (`#09551` / Order `#18564`)

Offline-reproducible **Harbor v1.4 (`B4` Ultra-Long-Horizon Data Pipeline Refactoring · Hard)** benchmark task reproducing a multi-tier transit hub (`HUB-SH -> HUB-SZ -> HUB-LAX`) concurrent real-time sorting and cross-midnight backfill incident.

## 1. Repository Layout

```text
logistics-pipeline-refactor-18564/
├── README.md
├── LICENSE_AND_PROVENANCE.md          # Original code MIT; synthetic data & docs CC0-1.0 + AI training grant
├── THIRD_PARTY_NOTICES.md             # 1:1 SPDX notices for all 39 dual-arch offline wheels in vendor/
├── task.toml                          # Harbor schema_version = "1.4" (difficulty = "hard", no-network)
├── instruction.md                     # Candidate problem statement, whole-waybill rules & invariants
├── Dockerfile                         # Multi-stage (base -> candidate / verifier), UID 1000, offline vendor/
├── compose.yaml / docker-compose.yml  # PostgreSQL 16 + Redis 7.2 + pipe_rw / verifier_ro, internal: true
├── versions.txt                       # Multi-arch RepoDigests, package versions & canonical seed SHA-256
├── requirements.lock                  # Exact dependency lockfile installed from vendor/SHA256SUMS
├── vendor/                            # 39 offline wheels (x86_64 + aarch64 cp312 + pure-Python) + SHA256SUMS
├── workspace/                         # Starter broken workspace (nop reward = 0, zero solution leakage)
│   ├── common/                        # Dual-backend DB (PostgreSQL 16 / SQLite 3) & StreamBroker
│   ├── ingest/                        # Real-time scanner packet ingestion
│   ├── pipeline/                      # Wave reducer, truck allocator & stream backfill worker
│   ├── dispatch_api/                  # GET /api/v1/dispatch/manifest HTTP service
│   ├── migrations/                    # init_roles.sql + 001..003 ANSI SQL migrations
│   ├── S0/                            # Corrupted baseline snapshot s0_corrupted_manifest.json
│   └── seed_data.py                   # Deterministic generator (seed=18564: 12,000 waybills, 36,000 events)
├── solution/                          # Physically isolated reference solution & solve.sh
├── tests/                             # Independent black-box verifier suite (test.sh, E01..E05, verifier_ro)
├── milestones/                        # 5-node diamond DAG (dag.json, dag.mmd, checkpoints.json, check_m1..m5.sh)
├── scripts/                           # verify.sh, reproduce_all.py, run_mutation.py, run_anticheat.py, etc.
└── audit/                             # index.json SHA-256 manifest, E01..E06 reports, cold_runs.json & logs/
```

## 2. Offline Container Reproduction (PostgreSQL 16 + Redis 7.2, `internal: true`)

```bash
# 1. Build airgapped candidate & verifier images (verifies vendor/SHA256SUMS offline as UID 1000)
docker compose build

# 2. Verify unmodified starter workspace fails black-box grading (expected: HARBOR_REWARD=0, exit 1)
docker compose up -d postgres redis
docker compose run --rm ingest
docker compose run --rm pipeline-worker
docker compose up -d dispatch-api
docker compose run --rm -e HARBOR_USE_EXTERNAL_SERVICES=1 verifier

# 3. Verify reference solution passes 100% against PostgreSQL 16 + Redis 7.2 (expected: HARBOR_REWARD=1, exit 0)
docker compose --profile oracle run --rm oracle_verifier

# 4. Run full E01..E06 verification matrix inside oracle container against PostgreSQL 16 + Redis 7.2
docker compose --profile oracle run --rm oracle_verifier bash scripts/verify.sh --seed 18564
```

## 3. Local Airgapped Python Sandbox Reproduction

When running in an environment without a Docker daemon, `common/db.py` and `common/streams.py` transparently execute the identical ANSI SQL migrations, enforced read-only `verifier_ro` (`mode=ro` + `PRAGMA query_only=ON`), real multi-threaded HTTP `GET /api/v1/dispatch/manifest`, and OS `SIGKILL` (`-9`) worker subprocess crash-resume tests against file-backed SQLite WAL databases:

```bash
# Run complete E01..E06 matrix, 3x cold starts, 30-mutant assertion-only campaign, 7 anti-cheat probes & SHA-256 manifest
bash scripts/verify.sh --seed 18564

# Run an individual verification stage (e01..e06)
bash scripts/verify.sh --seed 18564 --stage e01

# Re-verify cryptographic SHA-256 integrity of all tracked files in audit/index.json
bash scripts/verify.sh --verify-only
```
