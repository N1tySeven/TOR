# Live-source E2E — 30 ธันวาคม 2569 20:00 ICT

**อัปเดตล่าสุด:** ผู้ใช้เปลี่ยนเป็นให้เริ่มทันทีเมื่อ 17:38 ICT; safety gates ยังคงเดิม
รอบ 20:00 ถูกพัก และ tracking จะยังพักจนกว่าจะยืนยันว่า runner เริ่มจริง

**อัปเดต:** ผู้ใช้เลื่อนเวลาเริ่มจาก 17:05 เป็น 20:00 ICT ในวันที่ 30 ธันวาคม 2569
เวลา 17:05 ที่กล่าวถึงด้านล่างเป็นข้อมูลการวางแผนเดิม ให้ถือเวลา 20:00 เป็นเวลาที่มีผล

## เป้าหมาย

- e-GP: ดาวน์โหลดจาก catalog จริงหนึ่งรอบล่าสุดครบ 4 CSV → Cleaner → Registry → local SILO
- DBD: เลือกสูงสุด 1,000 เลขไม่ซ้ำจาก Registry ชุดทดสอบ, batch100, fetch API จริงและ Chromium renderer จริง → raw/SQLite → publish/verify
- RSS: เป้าหมาย1,000ประกาศไม่ซ้ำพร้อมไฟล์ทั้งหมด; ค้นจากไม่เกิน100หน่วยงานใน Registry ×2ประเภท(15,D0)×30วันย้อนหลัง เริ่มวันที่2026-12-29
- รายงาน shortfall/no-match/coverage gaps แยก ห้ามอ้างจำนวนเลือกเป็นจำนวนสำเร็จ

## Isolation

ทำบนสำเนา TOR_artifact_v2_isolated เท่านั้น
Compose: airflow_local/live_v2.compose.yaml; project egp-live-e2e-20261230
SILO API/console loopback39300/39301 และ volume/network ใหม่ทั้งหมด
แยกจากทั้ง production และ fixture stack39200
ไม่มีproduction envหรือruntime mounts; credentials ใน Compose ใช้เฉพาะ local test
network ใหม่เปิดออกต้นทางจริงได้ ไม่เข้าร่วมnetwork production
runner จำกัด2CPU/4GB, publish2workers; rate limits และช่วง RSS17:01–08:29ตาม client เดิมยังอยู่
ไม่มีfallback fixtureในlive entrypoint

## เริ่ม/ติดตาม

- start automation device-only ID: 1bbea458-bd74-432f-beed-01c1c03babbb — one-time17:05
- monitoring device-only ID: de96949f-2ad5-41f3-ac4e-09ab0244f887 — ทุก15นาที เงียบก่อน17:05/ระหว่างhealthy
- ชื่อ container หลัก: egp-live-e2e-20261230-runner; ถ้ามีแล้วต้องinspect ไม่startซ้ำ
- ตัวเริ่ม: airflow_local/Start-LiveV2E2E.ps1
- gate: production fetchเดิมต้องsuccess, RAMว่างอย่างน้อย4GB, diskDว่างอย่างน้อย30GB และไม่เริ่มก่อนเวลา
- gateไม่ผ่าน: รายงานและตรวจใหม่ภายหลัง ห้ามหยุดหรือแก้productionเพื่อให้ผ่าน
- ไม่เปิด DAG schedule: ใช้Airflow manual test runs ภายในrunnerที่มี metadata/log persist บนvolumeแยก
- งานเรียง eGP→DBD→RSS; เวลา17:05คือเริ่มpipeline ไม่รับประกันว่าทุกsourceเริ่มพร้อมกัน
- task timeout24ชั่วโมง, ไม่มี automatic task retry; source403/429/challengeต้องรายงาน ไม่bypass
- การตรวจติดตามต้องลบautomationเมื่อterminalและสรุปผลแล้ว

## หลักฐานก่อนเริ่ม

ตรวจlocalSILOเขียน/อ่านและChromiumrender PDFผ่าน; Airflowloadครบ3DAG
ทดสอบliveRSScode pathด้วยinjectedfixtureในunit test: limit/attachment/resumeโดยไม่requestซ้ำผ่าน
ยังไม่มีการยิงupstreamเพื่อcollectก่อนเวลานัด
Pipeline suite บน worker image จริง: 117 tests, OK (skipped=3)
Windows host suite มี dependency defusedxml ไม่ครบ จึงไม่อ้างว่า host suite ผ่าน
RSS test รันแยกprocessเหมือนAirflowtaskจริง ป้องกัน SDKชื่อconnectorsชนกับDBDในtestprocessเดียว
ณเตรียมระบบ RAMว่างประมาณ1.3GB จึงอาจblockedหากยังไม่เพิ่มเป็น4GBเมื่อถึงเวลา
เปิดเครื่องและDockerEngineไว้; device-only automationไม่ทำงานแทนเครื่องที่ปิดอยู่

## การเก็บหลักฐาน/ตรวจผล

runtime /home/airflow/live-e2e/20261230 ในvolume test-work
Airflow database/logsอยู่ใต้runtime/airflow
raw checkpoints/selection/feeds/bundles/receiptsของแต่ละsourceอยู่ใต้runtime
SILO namespace local-v2-live-20261230-*
RSSเก็บrawfeedและexpected/received/statusตามจริง; overflowเป็นdeferred ไม่ตัดไฟล์ของselectedrecord
หากsourceปิดwindow/denied/partialให้รายงานตามจริง ไม่resetcheckpoint/เติมfixture
DBDmissesไม่ถูกเติมเลขใหม่อัตโนมัติ; snapshotรายงานtarget/selected/successful/shortfall
Verifyอ่านremotebytesและreceiptproofโดยไม่ซ่อมobject ไม่ลบrawอัตโนมัติ
หลังterminalให้ตรวจSQLiteintegrity/FK/rawmembershipกับsourceinventoryเพิ่มก่อนประกาศE2Eผ่าน
