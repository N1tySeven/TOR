# DBD SQLite transfer: timeout/retry และ resume pinned snapshot

## ขอบเขต

แก้เฉพาะ SQLite publication ของ DBD หลัง task attempt20 ล้มเหลวด้วย multipart PUT ReadTimeoutError
ที่ read timeout 10 วินาที ไม่เปลี่ยน raw client, endpoint/bucket, checkpoint, pinned bytes หรือ fetch

- SQLite-only HTTP scope: connect timeout 30 วินาที, read timeout 120 วินาที ต่อ request
- Retry เฉพาะ nested timeout: initial + 3 retries รอ 5/15/30 วินาที
- Retry ต่อ object ครอบคลุม inspect → PUT → readback ไม่วนสร้าง/ตรวจ SQLite ใหม่ทุกครั้ง
- ถ้า server รับไฟล์แล้วแต่ client timeout จะอ่าน bytes เดิมและ reuse ไม่ blind PUT ซ้ำ
- multipart ที่ถูก SDK abort ต้องส่งไฟล์ SQLite ใหม่นับจากต้นจาก snapshot เดิม ไม่ใช่ resume part เดิม
- ไม่ retry authentication/permission, conflicting bytes หรือ verification mismatch
- ทั้ง data, manifest และ _STORED ยังต้องผ่าน readback และตรวจ exact bytes ตามเดิม
- stdout แยก DBD_SQLITE_IO_CONFIG / DBD_SQLITE_IO_RETRY และ JSONL logs/structured-io.events.jsonl
- HTTP timing PUT/STAT/GET เดิมยังทำงาน ไม่เก็บ headers, credentials, bodies หรือ query values

## Pinned resume

เมื่อ pending snapshot มี raw-reference membership ตรงกับรอบเดิม ให้ส่ง pinned snapshot เดิม
แล้ว return ทันที ไม่เรียก stage_snapshot หรือ import_observations ซ้ำ
Generic flow ที่มี membership ใหม่ยัง finish pinned delivery เดิมก่อนสร้าง snapshot รุ่นใหม่ตามเดิม
รอบ production นี้ตรวจล่วงหน้าแล้วว่า membership ตรงกันครบ 27,492 observations / 289 receipts

Pinned version:
`rv-40975fcc72c22087b6b8748f1e47c5cfbe92a5915cfe6576109a6fa3e5272077-9e0da9343d953a21294a5263f0711b65da45a4a8a75dc398fe5862d9b4f4ab6c`

## ทดสอบก่อนนำไปใช้

- Tests ใหม่แสดง RED ก่อนแก้: ไม่มี SQLite retry และ pending resume เรียก stage_snapshot ใหม่
- 8 tests: timeout ก่อน commit, หลัง commit, readback, retry หมด, non-timeout error,
  wrong bytes, pinned-only resume และ timeout scoping ที่ไม่เปลี่ยน raw client
- Pipeline suite 148 tests OK (skipped3); EGP22, RSS4 และ Airflow policy3 ผ่าน
- SILO local fixture bucket `local-v2-receipt-gate-219c8dcb5efd`:
  5 บริษัท / 3 legacy receipts / 26 raw objects, inject timeout หลัง SQL PUT สำเร็จจริง
  retry แล้วไม่มี duplicate SQLite PUT, ไม่สร้าง snapshot ใหม่, ไม่มี raw resume requests,
  SQLite integrity/FK ผ่าน และออก marker หลังตรวจกลับสำเร็จ

ไม่เปลี่ยน schedule หรือ live E2E17:05 และไม่ commit/push งานรอบนี้เอง

## Production resume ที่ยืนยันแล้ว

- ก่อน deploy: pinned manifest raw references ตรงครบ27,492 rows /289 receipts
  SHA-256 snapshot/manifest ตรง version และเก็บ fingerprint ของ database/pending/ready/checkpoint ไว้
- นำไปใช้เฉพาะ structured snapshot backend/adapter และ SQLite-only helper
  ไม่มีการเปลี่ยน sink_for ของ raw หรือ dbd_round ในงานแก้ timeout รอบนี้
- Synthetic tests ใหม่ทั้ง8 cases ผ่านบน worker production ด้วย
- Clear เฉพาะ failed publish_dbd_storage ของ run
  manual__nine_dbd_resume_three_tasks_20261228_a, logical date2026-12-28T02:46:53.944976+00:00
- Resume เวลา2026-12-30 14:00 ICT เป็น attempt21; fetch task ยัง success เดิม
- ยืนยันเวลา14:01: task running, reuse metadata ถึงbatch25
  ยังไม่ใช่หลักฐานว่า SQL upload/readback/completion สำเร็จแล้ว ต้องติดตามผลต่อ
