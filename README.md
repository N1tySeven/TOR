# e-GP / DBD Data Pipeline

Portable Apache Airflow development stack with three independently triggered DAGs:

- `egp_batch_pipeline`: monthly CSV collection, cleaning, publishing and identifier registration.
- `dbd_pipeline`: reads the common JP No. registry and publishes DBD observations.
- `rss_pipeline`: reads the common department registry and publishes announcements.

The Common Identifier Registry supports JP No., DeptCode and SubDeptCode, with
deduplication, source provenance and manifest-based handoff through MinIO.

## Start locally

Install Docker Desktop (Linux containers), Docker Compose v2 and Python 3.11+.
From the repository root, run:

```powershell
cd .\airflow_local
powershell -NoProfile -ExecutionPolicy Bypass -File .\start_local.ps1
```

The setup generates local environment files and internal secrets. Default login
values are for local fixture testing only; do not expose them to the network.
Live collection and schedules are disabled by default.

## Documentation

- [คู่มือติดตั้งและทดสอบทั้ง 3 DAG](README_TH.md)
- [คู่มือเพิ่ม Data Source เข้าสู่ Common Identifier Registry](ADD_SOURCE_TH.md)

This repository is intended for source code and synthetic test fixtures only.
Do not commit real input data, generated outputs, databases, Docker volumes,
logs or local credentials.
