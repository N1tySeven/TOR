# Runbook: ทดสอบ Artifact v2 บน SILO Local แยกจาก Live

## ขอบเขต

ชุดนี้ใช้ข้อมูลจำลองเท่านั้น ประกอบด้วย e-GP Batch Cleaner/Identifier Registry, DBD materializer + SQLite exporter, RSS connector loader และ Artifact v2 publisher/receipt/verification ใช้ SILO ที่ bind เฉพาะ `127.0.0.1:39100` และ Airflow fixture DAG ที่ไม่มี schedule

ห้ามใส่ live `.env`, credentials ของ SILO production, input จริง หรือ path/receipt ของ Airflow production ชุดนี้ไม่เรียก e-GP/DBD/RSS API และไม่แก้ checkpoint หรือ object ใน storage จริง

## ตั้งค่าและรัน

สร้าง env file สำหรับ lab แยกต่างหาก โดยใส่เฉพาะ endpoint/credentials ของ local SILO และกำหนด bucket prefix `artifact-v2-e2e-` จากนั้นเปิด PowerShell ที่ root ของ repository:

```powershell
$env:ARTIFACT_V2_LAB_ENV = 'C:\path\to\artifact-v2-lab.env'
docker compose --env-file $env:ARTIFACT_V2_LAB_ENV -f .\airflow_local\artifact_v2_lab.compose.yaml up -d object-store

$env:ARTIFACT_V2_TEST_BUCKET = 'artifact-v2-e2e-airflow-mytest'
$env:ARTIFACT_V2_E2E_ROOT = '/home/airflow/artifact-v2-e2e/mytest'
docker compose --env-file $env:ARTIFACT_V2_LAB_ENV -f .\airflow_local\artifact_v2_lab.compose.yaml --profile airflow-test run --rm `
  -e ARTIFACT_V2_TEST_BUCKET=$env:ARTIFACT_V2_TEST_BUCKET `
  -e ARTIFACT_V2_E2E_ROOT=$env:ARTIFACT_V2_E2E_ROOT airflow-test
```

เลือก bucket/root ใหม่สำหรับการทดสอบสะอาดแต่ละครั้ง ถ้าต้องการทดสอบ warm resume ให้ใช้ bucket และ root เดิมซ้ำโดยไม่ลบ receipt; การเปลี่ยน manifest/schema จะต้องใช้ namespace ทดสอบใหม่

## เกณฑ์ผ่าน

- DAG `artifact_v2_fixture_e2e` ผ่าน 6 task ตามลำดับ: prepare/clean, Registry, materialize ไฟล์ของทุก source และ structured SQLite ให้เสร็จ, parallel publish, verify และ gated cleanup
- รอบแรกมี source records สำหรับ e-GP batch, DBD raw, DBD structured SQLite และ RSS; remote manifests กับ blobs ต้องอ่านกลับได้และ SHA-256/size ตรงกับ fixture
- รอบ resume ต้อง publish ได้โดยไม่ upload blob ซ้ำ และต้อง verify receipt ที่ผูก bucket, target และ input fingerprint เดิม
- cleanup ลบได้เฉพาะ generated fixture ใต้ root ที่กำหนด หลัง completion marker และ receipt ตรงกันเท่านั้น

## หยุด/ย้อนกลับชุดทดสอบ

- การหยุดทดสอบไม่ต้อง rollback source data: ไม่มีการเปลี่ยน DAG production, live checkpoint หรือ production objects
- หยุดเฉพาะ local SILO lab เมื่อไม่มีการทดสอบอยู่:

```powershell
docker compose --env-file $env:ARTIFACT_V2_LAB_ENV -f .\airflow_local\artifact_v2_lab.compose.yaml stop object-store
```

- อย่าใช้ `docker compose down -v`; volume ของ SILO lab เป็นหลักฐานทดสอบและควรเก็บไว้จนกว่าจะมีคำสั่งให้ลบโดยชัดเจน
- DAG production ทั้งสามยังคงใช้ flow/storage/checkpoint เดิม จนกว่าจะมีแผน migration และอนุมัติแยก
