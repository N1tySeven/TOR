# Artifact v2: receipt resume และ timeout สำหรับ live E2E

## ขอบเขต

ปรับเฉพาะ worktree `TOR_artifact_v2_isolated` (branch Airflow_Testing) ไม่แก้ production,
Compose หรือ schedule 17:05. Live E2E ใช้ code ที่ bind mount จาก worktree นี้
พร้อม SILO local แยก. ไม่มีการเปิด live upstream ก่อนเวลานัด

## พฤติกรรม

- Receipt ที่ identity, input fingerprint, record membership และ manifest digest ตรง
  ทำให้ publish ข้ามรายการที่ verified ไปแล้ว ไม่ส่งซ้ำหรืออ่าน blob ซ้ำระหว่าง resume
- Receipt เป็นหลักฐานการตรวจในอดีต ไม่พิสูจน์ว่า object ยังอยู่ ณ ปัจจุบัน
  verify task ยังอ่าน bytes และ manifest จาก remote โดยไม่เขียนซ่อม ก่อนสร้าง complete.json
- ย้าย complete.json ให้สร้างเฉพาะเมื่อ verify task ผ่าน ก่อนหน้านี้ publish ก็สร้าง marker
- Storage HTTP ของ fixture/live runner ตั้ง connect timeout 30 วินาที และ read timeout 120 วินาที
  พร้อม retry เฉพาะ timeout สูงสุด 3 ครั้ง รอ 5/15/30 วินาที ทั้ง upload และ readback
- Retry แต่ละ object ตรวจ remote ก่อน หาก timeout หลัง commit จะ reuse bytes เดิม
  ไม่ blind PUT ซ้ำ; multipart ที่ล้มเหลวอาจต้องส่ง object นั้นใหม่ ไม่ใช่ part-level resume
- SQLite ที่ stage ไว้ถูกนำไปใช้จาก path เดิม; verify พบไฟล์เปลี่ยน/remote bytes ต่างต้อง fail
  ไม่มีการลบ raw อัตโนมัติในชุดทดสอบนี้

## หลักฐาน fixture

- ชุดทดสอบแยกใน `D:\Senior Project\egp_pipeline\artifact_v2_resilience_fixture_20261230`
  (ไม่ใช่ production หรือโฟลเดอร์ runtime ที่ schedule 17:05 ใช้)
- Pipeline regression: 157 tests OK, skipped 3 (Airflow SDK ไม่อยู่ใน pipeline venv)
- SILO local fixture bucket `local-v2-resilience-a38661400749`: e-GP/DBD/RSS
  อย่างละหนึ่ง record รวม SQLite จำลอง; timeout หลัง blob commit ถูก recover โดยไม่มี PUT ซ้ำ,
  warm resume อัปโหลด blob ใหม่ 0 และ completion marker เกิดหลัง verify
- Tests ครอบคลุม receipt input/target mismatch, timeout ก่อน/หลัง commit, persistent timeout,
  permission failure, retry readback, missing blob, changed staged SQLite และ marker gate
- ไฟล์ที่นำเข้า worktree ตรง hash กับสำเนาที่ทดสอบ; live Compose config และ DAG import ผ่าน
- นี่เป็น fixture publisher integration ไม่ใช่ผล live E2E หรือตัวเลข throughput production

## ความเสี่ยง/ข้อควรตรวจ

ขั้น publish อาจไม่พบ remote object ที่ถูกลบหลังรับ receipt แต่ verify แยกต้องพบก่อนออก marker
หาก process ถูก kill หลัง verify แต่ก่อน marker ให้ตรวจและ resume โดยคง receipt เดิม
RAM บน host ณ เวลาตรวจอาจต่ำกว่า 4 GB ซึ่งเป็น safety gate ของ start script; ห้าม bypass gate
หาก 17:05 ผ่านแล้วรันไม่ได้ ให้รายงานและรอ ไม่หยุด production เพื่อให้ผ่าน
