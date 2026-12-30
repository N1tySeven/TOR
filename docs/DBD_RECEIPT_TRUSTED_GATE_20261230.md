# DBD: receipt-trusted raw gate ก่อนส่ง SQLite

ผู้ใช้อนุมัติให้ข้าม raw ที่มี receipt ถูกต้อง ทดสอบแยกก่อน แล้ว resume เฉพาะ
`publish_dbd_storage` จากรอบเดิม ไม่ fetch ใหม่หรือ reset checkpoint

## การเปลี่ยนแปลง

- `dbd_round.py`: batch ใหม่ยัง materialize, upload/reuse, commit และ verify_record ตามเดิม
  จึงบันทึก raw receipt ได้เฉพาะเมื่อทั้ง batch ผ่าน
- batch ที่มี receipt ถูกต้องตรวจ identity/membership/hash metadata ผ่าน observation manifest ขนาดเล็ก
  ไม่ materialize raw/PDF หรือเรียก remote raw verification ซ้ำ
- ยกเลิกการตรวจ raw ทั้งชุดซ้ำอัตโนมัติก่อนส่ง SQLite และก่อน cleanup
  แต่ยังเก็บ explicit `audit_raw=True` สำหรับการตรวจ storage ทั้งชุดตามคำสั่งเฉพาะ
- `dbd_receipt_proofs.py`: sidecar ผูก receipt เดิมกับ endpoint/TLS, bucket, date,
  catalog revision, frozen selection hash, batch size และ verification-policy version
- ไม่เปลี่ยน bytes/schema ของ `raw-receipts/*.json` เดิม เพิ่มเฉพาะ context และ proof sidecars
- Legacy receipts บน MinIO/SILO ยอมรับเฉพาะ runtime ที่ผูก endpoint hash เดิม
  บันทึก `basis=legacy_receipt`, `verified_at=null`, `adopted_at=เวลาที่ตรวจ metadata`
  ไม่อ้างว่าได้ตรวจ remote ใหม่ ณ เวลานั้น

## SQLite และ completion/cleanup

ยังใช้ snapshot/publisher เดิม: ตรวจ integrity, foreign keys, จำนวนแถวและ raw-reference membership,
ตรวจ hash/size ของ snapshot/manifest และอ่านออบเจ็กต์ที่ส่งกลับมาเทียบ bytes
เมื่อ publisher ส่งผลยืนยันครบจึงเขียน `sqlite-verification.json` ที่ผูก raw references กับ destination
แล้วจึงออก `ingestion-complete.json`

ก่อน cleanup ต้องตรวจ raw receipt proofs, membership และ SQLite verification proof อีกครั้งแบบ local
หาก proof หาย/ผิด หรือจำนวนไม่ตรง ต้องหยุดและคง raw ไว้ ไม่มีการ refetch เพื่อซ่อมโดยอัตโนมัติ
การ cleanup ยังคงตรวจ path/symlink และ observation manifest digest ตามเดิม

## ข้อจำกัดที่ยอมรับ

Receipt attests การตรวจที่เคยผ่าน ไม่ยืนยันว่าออบเจ็กต์ยังอยู่ใน storage ในวินาทีนี้
หากไฟล์บน SILO ถูกลบ/เปลี่ยนหลังออก receipt normal publish อาจไม่พบ ต้องใช้ explicit audit แยก
Proof เป็น checkpoint local ที่เชื่อถือ ไม่ใช่ลายเซ็นรับรองจาก storage และไม่กันผู้มีสิทธิ์แก้ checkpoint ทั้งชุด

## หลักฐานทดสอบในสำเนาแยก

- Tests ใหม่แสดง RED ว่าเดิม verify แต่ละ record สามรอบ และ materialize completed batch อีกครั้ง
- Tests ครอบคลุม skip ทั้ง final/cleanup, resume, legacy adoption, destination/policy/digest ผิด,
  SQLite readback/membership failure, completion/cleanup gate และ cleanup retry
- Regression ของ full raw verification คง assertion เดิม แต่เรียก explicit `audit_raw=True`
- SILO fixture smoke: bucket `local-v2-receipt-gate-3b5c5d00d34e` บน fixture stack 39200 เท่านั้น
  5 บริษัท / 3 legacy receipts / 26 raw objects; resume ไม่มี raw HTTP request,
  warm run ไม่มี PUT, inventory ETag/size ไม่เปลี่ยน, SQLite integrity/FK และ 5 observations ผ่าน
- ไม่แตะ production endpoint, source API, live E2E 17:05 หรือ production checkpoints ระหว่างทดสอบ

ผลการนำไปใช้กับ production และรอบ attempt ใหม่ต้องยืนยันจาก logs หลัง resume แยกจากผล fixture นี้

## ผลนำไปใช้ที่ยืนยันแล้ว

- Regression ล่าสุด: 140 pipeline tests, OK (skipped=3 สำหรับ Airflow SDK ใน venv)
- Worker production รัน synthetic receipt-gate tests 12 cases ผ่าน ก่อน clear task
- เพิ่ม publish-only guard: checkpoint ไม่ครบต้อง fail แทนการ fetch/ซ่อม checkpoint อัตโนมัติ
- SILO smoke หลัง guard: bucket `local-v2-receipt-gate-18cb875055f7` ผ่านด้วยผลเดิม
- หยุดเฉพาะ subprocess PID13932 หลัง batch250 มี receipt ครบแล้ว; ไม่หยุด worker/container/fetch
- Resume เฉพาะ publish ของ run `manual__nine_dbd_resume_three_tasks_20261228_a`
  logical date `2026-12-28T02:46:53.944976+00:00` เวลา 2026-12-30 10:38 ICT เป็น attempt20
- ยืนยันเวลา 10:39 ICT: task running, reuse ถึง batch29; ยังไม่อ้างว่าถึง batch251 หรือ SQLite เสร็จแล้ว
- Raw receipts เดิมทั้ง250ไฟล์มี aggregate digest เท่าเดิม:
  `54C9D388D7703AFF225D9632881575284A15B048522606334537C5C8C2D68218`
  รวมถึง round.json และ checkpoint.json SHA-256 ไม่เปลี่ยน; fetch task ยัง success เดิม
- Scope endpoint hash เดิมตรงกับ MinIO client ก่อน resume ไม่มีการย้าย destination
- เวลา prefix ยังเป็น metadata validation O(records) ไม่ใช่การกระโดด cursor O(1)
- ไม่เปลี่ยน live E2E17:05/automations และไม่ commit/push การแก้รอบนี้เอง

ระหว่าง regression พบ ResourceWarning จาก SQLite connections ใน fixture ใหม่:
SQLite context manager commit/rollback แต่ไม่ close connection จึงปน stderr ที่ timing test อ่านเป็น JSON
แก้ fixture ให้ใช้ contextlib.closing แล้วรัน standard unittest discovery ผ่าน ไม่ซ่อน warnings/แก้ logger
