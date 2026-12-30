# Data Pipeline — 3 DAG + Common Identifier Registry

สำหรับ branch **Airflow_Testing** ให้อ่าน [คู่มือชุดทดสอบ Artifact v2 แยก](docs/AIRFLOW_TESTING_BRANCH_TH.md) ก่อน
ชุด fixture/live แยกจาก runtime เดิมด้านล่าง และยังไม่ถือว่า live E2E ผ่านจนกว่าจะตรวจผลจริงครบ

ชุดสำหรับ transfer และทดสอบบนเครื่อง Windows เครื่องอื่น ใช้ Docker Desktop แบบ Linux containers, Docker Compose v2 และ Python 3.11 ขึ้นไป ไม่รวมฐานข้อมูล, volume, log, output, ผลทดสอบจากเครื่องเดิม หรือ credentials จริง

## 1. เริ่มต้น

แตก ZIP แล้วเปิด PowerShell ในโฟลเดอร์ที่แตก:

```powershell
cd .\egp-3dag-registry-portable-20261222\airflow_local
powershell -NoProfile -ExecutionPolicy Bypass -File .\start_local.ps1
```

หรือทำทีละคำสั่ง (ต้องเปิด Docker Desktop ก่อน):

```powershell
py -3.11 .\portable\setup_local_env.py
docker compose -f docker-compose.yaml -f portable/compose.yaml build airflow-worker
docker compose -f docker-compose.yaml -f portable/compose.yaml run --rm airflow-init
docker compose -f docker-compose.yaml -f portable/compose.yaml up -d --wait
```

การ build ครั้งแรกต้องมีอินเทอร์เน็ตเพื่อดาวน์โหลด image, Python packages และ Chromium. โปรแกรม setup สร้าง .env, minio.env และ directory ที่ใช้ตอนรันบนเครื่องนี้เท่านั้น; ไม่เขียนทับ configuration ที่มีอยู่. Internal database password, Fernet key และ JWT secret สุ่มใหม่ทุกครั้งที่ initialize ใหม่

| บริการ | URL | Username | Password (ทดสอบเท่านั้น) |
| --- | --- | --- | --- |
| Airflow | http://127.0.0.1:38080/ | admin | 1234 |
| MinIO Console | http://127.0.0.1:39001/ | admin | 12345678 |
| MinIO S3 API | http://127.0.0.1:39000 | admin | 12345678 |

MinIO บังคับรหัสอย่างน้อยแปดตัวอักษร จึงใช้ 1234 ไม่ได้. รหัสนี้มีไว้ทดสอบบน loopback เท่านั้น ห้าม expose port ออก LAN/Internet. หากต้องการ random passwords ตั้งแต่เริ่มครั้งแรก ให้ใช้ py -3.11 .\portable\setup_local_env.py --random-passwords แล้วอ่านค่าจากไฟล์ที่สร้างเอง. หาก port ชน แก้ AIRFLOW_UI_PORT, MINIO_API_PORT, MINIO_CONSOLE_PORT ใน .env ก่อนสร้าง container. Docker project ชื่อ egp-3dag-registry-lab; ถ้ามี project ชื่อเดียวกันอยู่ ให้ใช้ -p ชื่อเฉพาะกับทุกคำสั่ง

## 2. DAG และ Schedule

| DAG | งาน | Schedule ที่เตรียมไว้ (Asia/Bangkok) |
| --- | --- | --- |
| egp_batch_pipeline | ตรวจวันปรับปรุง → download → clean → MinIO + Registry | จันทร์ 09:00 |
| dbd_pipeline | อ่าน JP Registry → DBD new mode → MinIO | อังคาร 09:00 |
| rss_pipeline | อ่าน Department Registry → daily และ backfill → MinIO | ทุกวัน 17:05 |

ค่า default เป็น manual-only และ fixture. ยังไม่เปิด schedule, live access, DBD refresh 90 วัน หรือ Spark. ระบบเป็นอิสระ: Consumer ใช้เฉพาะ contributions ที่ commit แล้วใน Common Identifier Registry และจดจำ revision/ข้อมูลที่ได้รับ. RSS เก็บ coverage gap แยกจาก failure. Live config มี guard และต้องขอสิทธิ์/ตรวจข้อกำหนดของต้นทางก่อนเปิด.

### แยก SILO สำหรับ live และ MinIO สำหรับ fixture

เก็บค่า `MINIO_ENDPOINT` (เช่น `https://silo.example.org:9000`), `MINIO_ACCESS_KEY`
และ `MINIO_SECRET_KEY` ใน `.env` ที่ root ของ TOR ไม่ใช่ `airflow_local/.env`
และไม่ใช้ URL ของ Console แทน S3 API. ใช้บัญชีเฉพาะ Pipeline และอย่า Commit ไฟล์รหัสผ่าน
ถ้าติดตั้งใหม่และต้องการอนุญาต live ให้รัน `py -3.11 .\portable\setup_local_env.py --enable-silo`
จาก `airflow_local` ก่อนเปิดระบบ ถ้ามีไฟล์อยู่แล้วให้ตั้ง `SPLIT_ALLOW_LIVE=true`
ใน `airflow_local/.env` โดยไม่สร้างรหัสภายในใหม่ คง `SPLIT_ENABLE_SCHEDULES=false` สำหรับ manual.

`start_local.ps1` เพิ่ม `portable/silo.yaml` เมื่อพบไฟล์ root และ mount แบบอ่านอย่างเดียว
เฉพาะ Worker เท่านั้น ถ้าใช้ Compose โดยตรง ให้ทำงานจาก `airflow_local`:

```powershell
$dc = @('compose', '-f', 'docker-compose.yaml', '-f', 'portable/compose.yaml', '-f', 'portable/silo.yaml')
docker @dc up -d --no-deps --force-recreate airflow-worker
docker @dc exec airflow-worker /home/airflow/pipeline-venv/bin/python -B /opt/pipeline/runner/split_storage.py live
docker @dc exec airflow-worker /home/airflow/pipeline-venv/bin/python -B /opt/pipeline/runner/split_storage.py fixture
```

ใช้คำสั่งสร้าง Worker ใหม่เฉพาะเมื่อ Stack เปิดอยู่และ Worker ไม่มีงานค้าง หลังแก้ไฟล์หรือเปลี่ยน mount
คำสั่งตรวจสองบรรทัดท้ายอ่านสถานะ Bucket เท่านั้น ไม่สร้าง Bucket และไม่ Trigger DAG

| ข้อมูล | live: SILO | fixture: Docker minio:9000 |
| --- | --- | --- |
| e-GP cleaned | egp-batch-cleaned | egp-split-test-{namespace} |
| Registry | identifier-registry | common-identifiers-test-{namespace} |
| DBD raw + SQLite | dbd-raw | dbd-split-test-{namespace} |
| RSS | egp-rss-raw (raw/egp-rss/) | rss-split-test-{namespace} |

เลือก `mode=live` และ `namespace=live-egp` ให้ตรงกันทั้งสาม DAG. ไม่ต้องเปิด Schedule.
live ใช้ Bucket กลางตายตัวทุก namespace แต่ checkpoint แยกตาม endpoint และ namespace
จึงไม่ควรสลับ namespace เพื่อรันซ้ำกับข้อมูลจริง โค้ดไม่ย้ายข้อมูลหรือ checkpoint เก่าให้อัตโนมัติ
ให้รัน e-GP เพื่อเผยแพร่ Registry ก่อน DBD/RSS ถ้ายังไม่มี Registry ทั้งคู่จะ Skip
Bucket ที่ยังไม่มีจะถูกสร้างเมื่อ publish ครั้งแรกถ้าบัญชีมีสิทธิ์ ไม่เช่นนั้นให้ผู้ดูแลสร้างก่อน
e-GP, Registry และ DBD ตรวจ policy และ notification ก่อนเขียน ให้ใช้ Bucket ส่วนตัวตามค่าเริ่มต้น
ถ้าค่า live หายหรือผิดจะหยุด ไม่ย้ายไปเขียนที่ Docker อัตโนมัติ

## 3. ทดลองจาก UI

1. เปิด Airflow และ unpause ทั้งสาม DAG (ไม่มี schedule ณ ค่าเริ่มต้น).
2. Trigger egp_batch_pipeline ตั้ง mode=fixture, namespace=fixture-team-test, day=2026-12-22, scenario=initial. รอ success.
3. เพิ่ม Source จำลองที่สองจาก PowerShell ใน airflow_local:

```powershell
docker compose -f docker-compose.yaml -f portable/compose.yaml exec -e SPLIT_NAMESPACE=fixture-team-test airflow-worker /home/airflow/pipeline-venv/bin/python -B /opt/pipeline/runner/registry_fixture_source.py
```

4. Trigger dbd_pipeline โดยใช้ mode=fixture, namespace=fixture-team-test, day=2026-12-22, dbd_limit=10. ควรเลือก JP 4 ราย ไม่ซ้ำ 3 สำเร็จ 1 ไม่พบ พร้อม trace.
5. Trigger rss_pipeline โดยใช้ mode=fixture, namespace=fixture-team-test, day=2026-12-22, rss_daily_limit=4, rss_history_limit=0. ควรอ่าน 2 DeptCodes × 2 ประเภท และ verified 4 ประกาศ.
6. ทดสอบซ้ำ: e-GP scenario=initial, namespace เดิม → ดาวน์โหลด/อัปโหลด 0; DBD day=2026-12-23 → ไม่ดึงซ้ำและข้าม no-match ที่ตรวจแล้ว; RSS day เดิม → 0 pending queries. หากต้องการทดสอบ data update ใช้ scenario=updated. หากต้องการย้อนหลังให้กำหนด backfill_start และ rss_history_limit > 0.

เมื่อทดสอบ RSS แบบ live วงแคบ ให้กำหนด `rss_departments` เป็น DeptCode ที่อยู่ใน Registry (คั่นหลายค่าด้วยจุลภาค), `rss_daily_limit` เป็นจำนวน *query* และ `rss_history_limit=0` เพื่อไม่ไล่ย้อนหลัง ค่า limit ไม่ได้จำกัดจำนวนเอกสารที่ feed ตอบกลับ จึงควรตรวจจำนวนรายการใน feed ก่อน Trigger หากต้องการจำกัดเอกสารรอบทดสอบ ใช้ namespace ทดลองแยกเพื่อไม่ให้ checkpoint ย้อนหลังไปรวมกับรอบใช้งานจริง; bucket live ยังเป็น bucket เดิม

### DBD: ส่ง Raw ทีละชุด แล้วรวม SQLite ครั้งเดียว

Trigger เฉพาะ `dbd_pipeline` ด้วยมือ หลังมี JP Registry ที่เผยแพร่แล้ว ใช้
`mode=fixture` และ namespace เดียวกับ e-GP fixture เพื่อทดสอบ ไม่ใช้ SILO จริง

- `max_records` ว่าง = ใช้ `dbd_limit` เดิม (10); ระบุจำนวนเพื่อจำกัดเลขที่ลอง รวมรายการที่ข้าม; **0 = ทุกเลขใหม่**.
- `dbd_batch_size` ค่าเริ่มต้น 100 (1–1000) เป็นจำนวนเลขต่อชุด ไม่ใช่จำนวน request พร้อมกัน
- เมื่อหยุด ให้ Clear เฉพาะ `fetch_dbd_publish_minio` ใน Run เดิม ระบบใช้รายการเดิมและตรวจ manifest ก่อนข้ามเลขที่สำเร็จ หาก Trigger ใหม่ต้องใช้วันเดียวกัน ชุด Registry เดิม namespace เพดานและขนาดชุดเดิม
- หาก Registry หรือวันเปลี่ยน ให้กลับไปจบรอบเดิมก่อน ห้ามลบ state. กรณีงานเก่าก่อนปรับที่ยังไม่เสร็จและไม่มี round.json ต้องตรวจมือ
- ตรวจ `DBD_RAW_VERIFIED` หลังแต่ละชุด และ `DBD_SQLITE_VERIFIED` ตอนจบ หากไม่มีรายสำเร็จจะไม่มี SQLite เปล่า
- ดู `groups/`, `raw-receipts/` และ `observations/<day>/no-exact-match-round.csv` ในโฟลเดอร์รอบ เพื่อแยก not_found และ ambiguous_match พร้อมต้นทาง ระบบจะลองใหม่เฉพาะงานที่ยังไม่ได้บันทึกผลถาวรเมื่อ Resume
- จำกัดเวลางานดึงและส่ง DBD ที่ 7 วันต่อ attempt; หากครบเวลาให้ Resume ตามขั้นตอนด้านบน

## 4. ตรวจข้อมูล

เปิด MinIO Console และดู bucket:

- egp-split-test-fixture-team-test: CSV 7, Cleaner manifest, handoff manifest และ _READY ต่อ revision
- common-identifiers-test-fixture-team-test: 3 ประเภท × 2 Sources, รวม 6 committed contributions และ 18 objects
- dbd-split-test-fixture-team-test: raw observations และ SQLite พร้อม _STORED
- rss-split-test-fixture-team-test: raw announcements พร้อม _STORED

Runtime และ trace อยู่ใน airflow_local/runtime/split-dags/fixture-team-test/. ดู log สถานะ REGISTRY_PIN, REGISTRY_PUBLISH, SPLIT_EGP_RESULT, SPLIT_DBD_RESULT, SPLIT_RSS_RESULT ใน Airflow. ข้อมูลจำลองไม่มีการยิง e-GP/DBD/RSS จริง

## 5. เพิ่ม Source ใหม่

อ่าน ADD_SOURCE_TH.md สำหรับมาตรฐาน Registry, ตัวอย่างการ publish และ provenance. Reader ใช้ identifier_type เท่านั้น ไม่เลือก source_id. ไม่มีการสร้าง schedule ใหม่หรือใช้ Spark ในชุดนี้

## 6. หยุดชั่วคราว

```powershell
docker compose -f docker-compose.yaml -f portable/compose.yaml stop
```

ข้อมูลใน Docker volume และ runtime ยังคงอยู่. ห้ามแชร์ .env, minio.env, runtime, logs, Docker volumes หรือ actual data ต่อกับ ZIP source code.
