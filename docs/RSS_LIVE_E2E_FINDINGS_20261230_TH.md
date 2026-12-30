# ผลทดสอบ RSS Live E2E — 30 ธันวาคม 2569

## ขอบเขตและผล

ทดสอบแยกบน `TOR_artifact_v2_isolated` และ SILO local bucket `local-v2-live-20261230-rss` ไม่ใช่ production รอบสุดท้าย DAG RSS สำเร็จ: เลือก 1,000 รายการ ดาวน์โหลดและจัดชุดเสร็จ 1,000 รายการ และ task verify รายงาน 1,000 records; receipt รายงานอัปโหลด 866 blobs และ reuse 134 blobs รายการที่เลือกเป็นประกาศ ไม่ใช่จำนวนโครงการที่ไม่ซ้ำกัน

พบ 19 คำค้นมี coverage gap และ 1 รายการถูก quarantine; deferred และ failures ใน checkpoint เป็น 0 ตัวเลขนี้ไม่ได้ยืนยันว่าข้อมูลต้นทางทั้งหมดครบหรือว่าเอกสารของรายการ quarantine ถูกเก็บแล้ว

## ปัญหาและการจัดการ

1. Connection ถูกปลายทางปิดโดยไม่ตอบ (`RemoteDisconnected`): ตัว client เดิมปล่อย exception จน task หยุด เพิ่ม retry แบบจำกัดเฉพาะ error นี้ สูงสุด 3 ครั้ง รอ 5, 10, 20 วินาที โดยยังตรวจ TLS และ host เช่นเดิม สาเหตุที่ต้นทางปิด connection ยังไม่ทราบแน่ชัด
2. HTTP 429: client ส่ง `Pause` พร้อมระยะรอ แต่ Live E2E runner ไม่จับ จน DAG หยุด เพิ่มตัวเลือก `wait_on_429` โดยค่าปริยายยังส่ง `Pause` แบบเดิม เมื่อเปิดใช้งานรออย่างน้อย 180 วินาที หรือ `Retry-After` ที่นานกว่า และเพิ่ม backoff สูงสุด 5 ครั้งก่อนหยุด โดยไม่ข้ามข้อจำกัดเวลาและไม่หลบ rate limit
3. โครงการ `69129222628` ใน feed 2026-12-25 หน่วยงาน 0504 ประเภท D0 มีลิงก์ HTTP ซึ่งถูกกฎ HTTPS ปฏิเสธ ชุดทดสอบ Live E2E แยกรายการที่ผิดไว้ใน quarantine พร้อมเหตุผล query และ SHA-256 ของ feed ส่วนรายการที่ถูกต้องทำต่อ โดยไม่แก้ลิงก์ต้นฉบับและไม่ปิดการตรวจ HTTPS
4. Coverage gap: 19 คำค้นรายงานข้อมูลต้นทางไม่ครบหรือมีรายการถูก quarantine ควรตรวจ count กับรายการที่ได้รับ และทดสอบ drilldown sub-department เท่าที่ต้นทางรองรับ ไม่ควรตีความ DAG success ว่า RSS ครอบคลุมข้อมูลทั้งหมด

## สถานะการนำมาใช้กับ Branch Nine

ใน commit นี้นำเฉพาะการปรับ client RSS เรื่อง RemoteDisconnected และตัวเลือก wait_on_429 พร้อม unit tests มาไว้ใน Nine โดยค่าปริยายของ `Live` ไม่เปลี่ยนพฤติกรรม 429 ของ pipeline เดิม ตัวเลือกนี้ต้องเปิดใช้โดย caller ที่ต้องการรอใน process

**Quarantine ของ Live E2E ยังอยู่เฉพาะสำเนา Airflow_Testing** ใน `airflow_local/pipeline/live_v2_runner.py`; Branch Nine ยังไม่มี Live v2 runner และ dependencies ครบ อย่าเข้าใจว่า quarantine ดังกล่าวได้ถูกเชื่อมเข้ากับ DAG ของ Nine แล้ว การรวม Artifact v2 ต้องตรวจ dependencies, งานค้างของผู้ใช้, checkpoint compatibility, test แยก และขอขอบเขตที่ชัดเจนก่อน โดยไม่แทนที่ production หรือย้ายข้อมูลอัตโนมัติ

## งานต่อที่แนะนำ

- บันทึกและตรวจ quarantine รายรายการ รวมทั้งตรวจลิงก์ HTTPS ที่เทียบเคียงได้อย่างปลอดภัยก่อนตัดสินใจนำกลับเข้า pipeline
- วัด coverage gap แยกรายวัน/หน่วยงาน/ประเภทประกาศ และทำ drilldown เมื่อมี sub-department ที่ตรวจสอบได้; รายงานข้อจำกัดต้นทางที่ยังเหลือ
- หากจะใช้ auto-wait ใน DAG ของ Nine ให้ตรวจ orchestration, การหยุด/รีสตาร์ตขณะ cooldown, SLA และ checkpoint ร่วมกับการทดสอบ ก่อนเปิดใช้งานจริง
- บันทึกเหตุผลและตัวเลข E2E ข้างต้นเป็นผลเฉพาะรอบทดสอบ ไม่ใช่หลักฐานว่าข้อมูล production ได้รับการแก้ไขหรือย้ายแล้ว
