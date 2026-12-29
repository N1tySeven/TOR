# DBD: แยกดึงและนำเข้า Storage

Airflow DAG `dbd_pipeline` แยกเป็น `prepare_jp_no_input` → `fetch_dbd` → `publish_dbd_storage` โดยไม่มี schedule หากไม่ได้เปิด configuration schedule เดิม

Fetch ตรึงเลขและบันทึก checkpoint รายเลขให้ครบก่อน publish เริ่มทำงาน รายการไม่พบหรือกำกวมถูกบันทึกแยก ส่วน transport error หลัง retry หมดทำให้ task ล้มและสามารถ resume checkpoint เดิมได้

Publish ตรวจ bundle, upload และ verify Raw, สร้าง/ตรวจ SQLite แล้วบันทึก delivery marker ก่อนสร้าง cleanup plan และลบเฉพาะ raw.json, company.json และ profile.pdf จาก bundle ที่ยืนยันแล้ว โดยเก็บ manifest, selection, checkpoint, receipt, SQLite และ log ไว้ การลบที่หยุดกลางทางให้รัน task publish รอบเดิมอีกครั้ง ไม่ต้องสั่ง fetch ซ้ำ

การตรวจ Raw ใช้ขนาดและ SHA-256 metadata ที่จัดเก็บ ไม่ได้อ่าน blob ทั้งหมดกลับมา hash ใหม่ เก็บ backup แยกจาก SILO ก่อนใช้ cleanup สำหรับ production

รอบเก่าที่หยุดอยู่มี checkpoint และ receipt เดิม แต่เป็น DAG รุ่นก่อนเปลี่ยน task: อย่า clear task เดิมโดยไม่ได้ตรวจแผน migration และข้อมูลก่อน อย่าลบ checkpoint หรือ output เพื่อบังคับเริ่มใหม่
