# Airflow_Testing — ชุดทดสอบ Artifact v2 แยกจาก production

ชุดทดสอบนี้พัฒนาบน `Airflow_Testing` และนำมารวมกับ `Nine` โดยยังแยกจาก
runtime, checkpoint, credentials และ storage ของ production การรวม source
ไม่ได้เปิด schedule หรือย้ายข้อมูลโดยอัตโนมัติ

## ชุดทดสอบที่มี

| ชุด | Compose | DAGs | SILO API / Console |
|---|---|---|---|
| Fixture integration สาม source | `airflow_local/local_v2.compose.yaml` | `egp_batch_pipeline`, `dbd_pipeline`, `rss_pipeline` | 39200 / 39201 |
| Live-source E2E แบบจำกัดขอบเขต | `airflow_local/live_v2.compose.yaml` | ชื่อเดียวกัน แต่โหลดจาก `live_v2_dags` | 39300 / 39301 |
| Artifact publisher lab | `airflow_local/artifact_v2_lab.compose.yaml` | `artifact_v2_fixture_e2e` | 39100 / 39101 |

ทั้งสามชุดเป็น manual DAGs (`schedule=None`) แยก Docker project, network และ volume
จาก production ห้ามนำ Compose ไปชี้ endpoint หรือ mount runtime ของ production
ชื่อ DAG เหมือนกันไม่ได้หมายความว่าใช้ Airflow metadata database เดียวกัน

## ส่วนสำคัญใน source

- `airflow_local/pipeline/artifact_v2*.py`: โมเดล artifact, adapter และ fixture materialization
- `artifact_publisher_v2.py`, `artifact_batch_v2.py`: publish แบบ parallel ที่ storage,
  streaming verification, receipt และ resume โดยคงการตรวจ hash/size
- `local_v2_runner.py`: integration กับ Cleaner, Registry, DBD และ RSS เดิมโดยใช้ fixture sources
- `live_v2_runner.py`: live-source mode, checkpoint และขอบเขต DBD/RSS สูงสุดอย่างละ 1,000 รายการ
- `DBD/src/dbd_pipeline/storage.py`, `s3_timing.py`: timeout retry และ timing ของ PUT/STAT/GET
- `airflow_local/pipeline/test_*.py`: regression tests รวมกรณี resume, wrong bytes และ verification gates

Blob storage ใช้ `blobs/sha256/{prefix2}/{sha256}` และ manifest แยกตาม source/partition/record/version
ชื่อไฟล์ต้นฉบับและ project/registration context อยู่ใน manifest/metadata แยกจาก blob identity
Wrong-byte tests ไม่ใช่การสร้าง SHA-256 collision จริง

## ไฟล์ที่ไม่ส่งขึ้น Git

ไม่รวม `.env`, credentials ของ production, raw/downloaded data, SQLite databases,
logs, checkpoints, receipts, output และ evidence จากการรันจริง
เก็บเฉพาะ source, test fixtures และ runbooks

ค่าที่ฝังใน Compose local เป็น **บัญชีทดสอบที่เปิดเผยได้เท่านั้น** ไม่ใช่บัญชี production
พอร์ต storage bind เฉพาะ loopback ห้ามนำรหัสตัวอย่างนี้ไปใช้กับ production หรือเปิดสู่ public network

## สร้าง image บนเครื่องใหม่

รันจาก root ของ checkout นี้ โดยติดตั้ง Docker Engine/Compose ก่อน:

```powershell
docker build -f .\airflow_local\portable\Dockerfile -t egp-airflow-portable-worker:3.4.1 .
docker build -f .\airflow_local\artifact_v2_lab.Dockerfile -t egp-artifact-v2-airflow-test:3.4.1 .
docker compose -f .\airflow_local\local_v2.compose.yaml build test
```

เมื่อสร้าง Docker volume `test-work` ใหม่ หาก task แจ้ง `PermissionError` ที่
`/home/airflow/local-v2/current` ให้เตรียมสิทธิ์เฉพาะ volume ทดสอบของ Compose นี้ก่อน:

```powershell
docker compose -f .\airflow_local\local_v2.compose.yaml run --rm --no-deps --user root --entrypoint /bin/sh test -c 'mkdir -p /home/airflow/local-v2/current && chown 50000:0 /home/airflow/local-v2/current'
```

อย่าใช้คำสั่งนี้กับ volume production หรือเปลี่ยนสิทธิ์แบบ recursive

ขั้น build ต้องใช้อินเทอร์เน็ตเพื่อดึง base images และ dependencies
จากนั้นเริ่มด้วย fixture integration ก่อน ตาม
[`LOCAL_V2_THREE_DAG_E2E_TH.md`](LOCAL_V2_THREE_DAG_E2E_TH.md)
คำสั่งนี้ไม่เริ่ม live-source collection และไม่เปิด schedule

## รอบ live 30 ธันวาคม 2569 เวลา 17:05

ตัวเริ่มบนเครื่องเดิมคือ `airflow_local/Start-LiveV2E2E.ps1`
ยังผูก path/worktree และ safety gates ของเครื่องเดิมอย่างตั้งใจ
การ clone branch ไปเครื่องอื่น **ไม่ย้ายและไม่สร้าง automation 17:05 ให้เอง**
ห้ามใช้ starter โดยแก้ผ่าน gate เพื่อให้รันบนเครื่องอื่นโดยไม่ตรวจ isolation ใหม่

อ่านขอบเขตและข้อจำกัดใน [`LIVE_E2E_20261230_RUNBOOK_TH.md`](LIVE_E2E_20261230_RUNBOOK_TH.md)
ผล fixture ที่เคยผ่านไม่ใช่หลักฐานว่า live E2E สำเร็จแล้ว ต้องรอผลจริงและตรวจ inventory/SQLite/receipts
ก่อนสรุป รวมถึงแยก selected, successful, no-match, failed, deferred, coverage gap และ shortfall

## สถานะการส่งต่อ

Branch นี้เป็น testing snapshot ไม่ใช่ production release และยังไม่ได้ migrate ข้อมูลเดิม
ก่อน merge กลับ `Nine` ต้องทบทวน live E2E, consumer compatibility, migration และ cleanup policy แยก

### ตรวจซ้ำก่อน commit วันที่ 30 ธันวาคม 2569

- Pipeline unittest discovery: 128 tests, OK (skipped=3 เพราะ virtual environment ไม่มี Airflow SDK)
- e-GP batch suite: 22 tests, OK
- RSS suite: 4 tests, OK; กำหนดเวลาจำลองใน request-format test และเพิ่ม closed-window test
- Airflow policy: 3 tests ที่ข้ามข้างต้น รันแยกด้วย Python ที่มี Airflow SDK และ mount DAG ครบ: OK
- รวม 154 tests ที่ได้ execute ผ่าน โดยไม่มีการติดต่อ upstream หรือ production storage
- ตรวจ Compose ของ fixture/live ผ่าน `config --quiet`
- ตรวจ staged paths และค่า production secrets ก่อน push ไม่รวมข้อมูล/credentials จริง

รอบแรกของการตรวจพบ setup ผิด (ใช้ Python นอก venv และไม่ได้ mount DAG) และ RSS test เดิมอิงเวลาจริง
แก้เฉพาะ test environment/fixture clock แล้วรันใหม่ตามรายการข้างต้น ไม่แก้ source time-window gate
ผลนี้เป็น unit/regression verification ไม่แทนผล live E2E ที่นัด 17:05
