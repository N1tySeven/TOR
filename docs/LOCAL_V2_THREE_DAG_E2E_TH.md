# ผล integration สาม DAG — SILO local แยก

## ขอบเขตและสถานะ

ทดสอบผ่านบนสำเนา `TOR_artifact_v2_isolated` โดยใช้ DAG จริงในเชิง Airflow execution
(`airflow dags test`) แยกสาม DAG ไม่ใช่ fixture DAG รวมตัวเดิม:

- `egp_batch_pipeline`: collect fixture catalog → Cleaner เดิม → Artifact v2 → Identifier Registry → verify
- `dbd_pipeline`: pin JP จาก Registry → fetch/checkpoint เดิม (HTTP/PDF renderer จำลอง) → raw + SQLite → Artifact v2 → verify
- `rss_pipeline`: pin Dept จาก Registry → RSS collector/checkpoint เดิม (feed/download fixture) → connector loader เดิม → Artifact v2 → verify

ไฟล์ DAG: `airflow_local/local_v2_dags/three_pipelines.py`
Entry point: `airflow_local/pipeline/local_v2_runner.py`

นี่คือ integration สำหรับ local fixture sources เท่านั้น ไม่ใช่การย้าย production DAG
หรือการทดสอบ API ต้นทางจริง ไม่เปิด schedule และยังไม่ merge/commit/push งานนี้

## Isolation

- Compose project: `egp-local-v2-isolated`
- SILO: pin `pgsty/silo:RELEASE.2026-12-26T00-00-00Z`
- API/console: `127.0.0.1:39200` / `127.0.0.1:39201`
- network `egp-local-v2-isolated_isolated` เป็น `internal: true` ไม่มี upstream internet route
- volume ใหม่: `egp-local-v2-isolated_silo-data`, `egp-local-v2-isolated_test-work`
- ไม่มี production env, runtime, Airflow metadata DB หรือ volume mount จาก TOR ตัวเดิม
- credentials ใน Compose เป็น fixture-only ห้ามนำไปใช้ production
- Airflow metadata อยู่ใน disposable test container; checkpoints/receipts อยู่ใน dedicated test-work volume

DBD production ตรวจแบบ read-only ล่าสุดยัง `running` attempt 16 และ log เดินหน้า
ไม่ได้ retry, clear task, restart container หรือแก้ไฟล์ที่ production mount

## ผล E2E และ inventory

Cold rerun หลังแก้ Registry provenance 2026-12-29 23:03–23:04 UTC: ทั้งสาม DAG success, DAG ละ 4 tasks รวม 12 tasks

| DAG | Record manifests | Unique blobs | Artifact occurrences | Warm uploads |
|---|---:|---:|---:|---:|
| e-GP | 1 ชุดข้อมูล cleaned | 9 | 9 | 0 |
| DBD | 2 บริษัท + 1 SQLite | 8 | 9 | 0 |
| RSS | 2 ประกาศ | 1 | 2 | 0 |

DBD fixture มี 3 เลขที่เลือก: 2 รายพบข้อมูล อีก 1 ราย no exact match ถูกข้ามด้วย flow เดิม
RSS สองประกาศมี bytes เหมือนกันจึงใช้ blob ร่วมกัน โดยยังมี manifests แยก
dedupe มีขอบเขตภายใน bucket ไม่ใช่ข้าม bucket

Buckets: `local-v2-current-egp`, `local-v2-current-dbd`, `local-v2-current-rss`, `local-v2-current-registry`
Registry provenance 6 แถวถูกตรวจว่าอ้าง blob key ซึ่งมีอยู่จริงและอ่านกลับแล้ว SHA-256 ตรง
ใช้ namespace ใหม่หลังพบว่าการประกอบ prefix+ชื่อ CSV ไม่ตรงกับ content-addressed blob layout
โครงสร้าง artifact กลาง:

```
records/{source}/{partition}/{record_id}/{version}/manifest.json
blobs/sha256/{prefix2}/{sha256}
```

แต่ละ occurrence เก็บชื่อไฟล์เดิมและ logical key ไว้ ไม่ใช้ชื่อไฟล์ไทยเป็น schema role
DBD ใช้ `jp_no`; RSS คง source record identity และ project/dept/type ใน source metadata
e-GP เป็นชุด CSV หลายโครงการ ไม่สร้าง project ID ปลอมให้ dataset

## Checkpoint / hash / verification

1. Warm E2E รันทั้งสาม DAG ด้วย runtime และ receipt เดิม: upload blob ใหม่ 0 ทั้งสาม DAG
2. Independent audit เทียบ inventory+ETag, stage hashes, DBD group checkpoints,
   RSS query/download request-attempt counts ก่อนและหลัง: ไม่เปลี่ยน
3. Fault injection บน SILO local สำหรับ staged output ของทั้งสาม source:
   ให้ manifest PUT ล้มเหลวก่อน commit → receipt เป็น partial → resume ด้วย receipt เดิมสำเร็จ
   โดยไม่ PUT blob เพิ่ม; warm resume อีกรอบก็ upload 0
4. จำลอง object ใต้ SHA key ที่อ้างว่าถูกต้องแต่ bytes ต่างกันและขนาดเท่ากัน:
   ทุก source ถูกปฏิเสธ ไม่ overwrite object เดิม และไม่มี record manifest ใน fault bucket
   ไม่ใช่การสร้าง SHA-256 collision จริง
5. Verify task อ่าน receipt identity/proofs, remote manifest และ streaming bytes กลับมาเทียบ
   ไม่ upload หรือ repair object; completion marker ออกหลัง verify ครบ
6. Unit regression ตรวจ verify โดยไม่มี receipt ต้อง fail และไม่มี writes/marker
7. แก้ upload stream ให้ close แม้เกิด exception ป้องกัน file-handle leak

Fault probes เก็บไว้ใน buckets `local-v2-fault-*` เท่านั้น ไม่แตะ object ชุดหลักหรือ production
Raw fixture และหลักฐานถูกเก็บไว้ ยังไม่เปิด automatic raw cleanup ใน DAG ใหม่

## ผลชุดทดสอบ

`airflow_local/pipeline` unittest discovery: 113 tests, OK (skipped=3)
เป็นขอบเขต pipeline suite ไม่ใช่ทุก test ใน repository
พบและแก้ระหว่าง E2E: image ทดสอบขาด `defusedxml`; เพิ่มใน image แยกแล้ว rerun ผ่าน

## รันซ้ำจาก PowerShell

เปิดที่ root ของ **สำเนาแยก** เท่านั้น:

```powershell
cd 'D:\Senior Project\egp_pipeline\TOR_artifact_v2_isolated'
docker compose -f .\airflow_local\local_v2.compose.yaml build test
docker compose -f .\airflow_local\local_v2.compose.yaml up -d silo
# สำหรับ volume ใหม่ครั้งแรกเท่านั้น
docker compose -f .\airflow_local\local_v2.compose.yaml run --rm --user 0 --entrypoint /bin/bash test -lc 'mkdir -p /home/airflow/local-v2 && chown -R 50000:0 /home/airflow/local-v2'
docker compose -f .\airflow_local\local_v2.compose.yaml run --rm test
docker compose -f .\airflow_local\local_v2.compose.yaml run --rm test 'python -B /opt/repo/airflow_local/pipeline/local_v2_audit.py before'
docker compose -f .\airflow_local\local_v2.compose.yaml run --rm test
docker compose -f .\airflow_local\local_v2.compose.yaml run --rm test 'python -B /opt/repo/airflow_local/pipeline/local_v2_audit.py after && python -B /opt/repo/airflow_local/pipeline/local_v2_faults.py'
```

ห้ามใช้ `down -v` จนกว่าจะอนุมัติลบหลักฐาน/checkpoints
หยุดเฉพาะชุดนี้ด้วย `docker compose -f .\airflow_local\local_v2.compose.yaml stop silo`

## ก่อนนำไป production

ต้องแยกอนุมัติ migration/routing ของ production DAG, consumer compatibility กับ manifest v2,
receipt namespace ใหม่, canary และ cleanup policy ก่อน
ผล local fixture ไม่ได้พิสูจน์ live upstream availability, ปริมาณจริง, sudden OS kill หรือ production network throughput

Logs ที่คัดลอกไว้ใน `experiments/local_v2_evidence/` เป็นข้อมูลทดสอบ ไม่ควรส่งขึ้น Git
