# โครงสร้าง DBD บน SILO และแนวทางปรับ e-GP RSS ให้ใช้รูปแบบเดียวกัน

**สำหรับทีมพัฒนา RSS และทีมอ่านเอกสาร** • ตรวจสอบ 29 ธันวาคม 2569 • อ้างอิงโค้ดใน TOR เครื่องพัฒนา (Nine) และ RSS ใน LM ที่ commit `26a6f7d`

DBD แยก **ระเบียน** ออกจาก **เนื้อหาไฟล์** โดยเก็บข้อมูลว่าไฟล์เป็นของใครและได้มาเมื่อใดใน `record-manifest.json` ส่วนไฟล์จริงอยู่ที่คีย์ตาม SHA-256 ภายใน bucket เดียวกัน เอกสารนี้เสนอให้ RSS ใช้กติกาเดียวกัน แต่ยังแยก bucket และใช้ “หนึ่งประกาศ” เป็นหน่วยข้อมูล ไม่ใช่ “หนึ่งโครงการ”

> ส่วน 1–3 คือสิ่งที่ตรวจพบใน DBD ส่วน 4–6 เป็นข้อเสนอสำหรับ RSS ยังไม่ได้เปลี่ยนระบบหรือย้ายข้อมูลบน SILO

## 1. สิ่งที่เก็บจริงใน `dbd-raw`

```text
dbd-raw/
├── raw/
│   ├── dbd-datawarehouse/
│   │   └── {YYYY-MM-DD}/{tax_id}/rv-{version_hash}/
│   │       ├── record-manifest.json
│   │       └── _STORED
│   └── _blobs/sha256/{สองตัวแรกของ SHA-256}/{SHA-256 เต็ม}
└── derived/structured/dbd-datawarehouse/
    └── {YYYY-MM-DD}/dbd-structured-sqlite-v1/rv-{sqlite_sha256}-{manifest_sha256}/
        ├── structured-data.sqlite3
        ├── structured-manifest.json
        └── _STORED
```

- วันที่ของ DBD คือวันเก็บข้อมูล ใช้ ค.ศ. เก็บเลขทะเบียน 13 หลักเป็นข้อความเพื่อรักษาเลขศูนย์นำหน้า
- ระเบียนหนึ่งมีได้หลายเวอร์ชัน ภายใน `rv-...` ไม่จำเป็นต้องมีโฟลเดอร์ `artifacts/` จริง
- Blob คือเนื้อหาไฟล์ที่เก็บโดยไม่ใส่นามสกุลในชื่อ object ใช้ hash ตัวพิมพ์เล็ก 64 ตัว และใช้ 2 ตัวแรกเป็นโฟลเดอร์ย่อย ไม่ต้องถอดรหัส hash เพื่อเปิดไฟล์
- ตอนตรวจพบ Raw ของ `2026-12-26` และ `2026-12-28` ส่วน Structured พบของ `2026-12-26` เท่านั้น การมี Raw บางรายการไม่ได้แปลว่าทั้งรอบเสร็จแล้ว

### ไฟล์ 4 รายการต่อหนึ่งระเบียน DBD

| ชื่อใน manifest (logical_artifact_key) | ชื่อไฟล์ในเครื่อง (original_filename) | ที่มา / หน้าที่ |
|---|---|---|
| `raw.json` | `raw.json` | ผลค้นหาและข้อมูลรายละเอียดจาก DBD ที่ระบบรวบรวมไว้ |
| `company.json` | `company.json` | ข้อมูลบริษัทที่ระบบจัดรูปแบบแล้ว |
| `profile.pdf` | `profile.pdf` | PDF ที่ระบบสร้างจาก HTML เพื่อใช้อ่าน ไม่ใช่ไฟล์ PDF ต้นฉบับที่ดาวน์โหลดโดยตรง |
| `observation.json` | `manifest.json` | หลักฐานการเก็บครั้งนั้น เช่น observation ID เวลา และ hash ของสามไฟล์แรก |

`observation.json` เป็นหนึ่งในสี่ไฟล์ ไม่ใช่ `record-manifest.json` ที่ระบบจัดเก็บสร้างภายหลัง ตัวอย่างที่ตรวจแบบอ่านอย่างเดียว 1 ระเบียนต่อวันพบ marker ครบ และขนาดกับ SHA-256 ใน metadata ตรงกับ manifest ทั้ง 8 รายการ ไม่ใช่การตรวจทุกระเบียนหรือดาวน์โหลดทุก byte กลับมา hash ใหม่

## 2. สัญญาข้อมูลของ Raw Manifest v3

| ฟิลด์ | ความหมายใน DBD | การใช้กับ RSS |
|---|---|---|
| `version` | เลขรูปแบบ manifest คือ `3` | ใช้ `3` เหมือนกัน ตรวจรูปแบบคีย์ร่วมด้วย |
| `source_id` / `record_type` | `dbd-datawarehouse` / `company_profile` | `egp-rss` / `announcement` |
| `partition_kind` / `partition_key` | `logical_date` / วันเก็บข้อมูล | `logical_date` / วันของประกาศตาม `day` ไม่ใช้วัน backfill |
| `source_record_id` | เลขทะเบียนนิติบุคคล | รหัสประกาศที่รวมเลขโครงการ ประเภท และ hash อัตลักษณ์ |
| `record_version_id` | `rv-...` จากชุดไฟล์ของ observation | `rv-...` จากชุดไฟล์และ metadata ของประกาศ |
| `run_id` / `retrieved_at` | observation ID / เวลาตรวจข้อมูล | รหัสรอบ RSS / เวลาที่รับไฟล์สำเร็จ |
| `source_metadata` | `content_hash`, `profile_hash`, `schema_version` และ `source_input` ถ้ามี | `project_id`, `type`, `dept_id`, `day`, `title`, `description`, `metadata_sha256`, `origins` |
| `artifacts[]` | รายการอ้างอิงไฟล์ทั้งสี่ | หนึ่งรายการต่อไฟล์ที่ไม่ซ้ำในประกาศ ไม่บังคับว่าต้องมีสี่ไฟล์ |

### ตัวอย่างหนึ่งรายการใน `artifacts[]`

ตัวอย่างย่อเพื่ออธิบายชื่อฟิลด์ ไม่ใช่ object key ที่นำไปเรียกได้จริง ค่าในวงเล็บปีกกาต้องแทนด้วยค่าจริง

```json
{
  "artifact_id": "art-{artifact_hash}",
  "logical_artifact_key": "profile.pdf",
  "source_artifact_id": null,
  "original_filename": "profile.pdf",
  "declared_media_type": "application/pdf",
  "detected_media_type": "application/pdf",
  "size_bytes": 127651,
  "sha256": "ab{อีก_62_ตัว}",
  "logical_storage_key": "raw/dbd-datawarehouse/2026-12-26/{tax_id}/rv-{version_hash}/artifacts/profile.pdf",
  "storage_key": "raw/_blobs/sha256/ab/ab{อีก_62_ตัว}",
  "storage_status": "stored"
}
```

**กติกาสำหรับผู้อ่าน:** เริ่มจากระเบียนที่มี `_STORED` → อ่าน manifest → เลือกไฟล์จากชื่อหรือชนิด → ดึงด้วย `GET(bucket, artifact.storage_key)` ไม่ใช่ `logical_storage_key` → ตรวจขนาดและ SHA-256 ของ byte ที่รับมา → ตั้งชื่อปลายทางจากชื่อที่ผ่านการตรวจความปลอดภัย ใช้โฟลเดอร์แยกตามระเบียนและเวอร์ชันเพื่อไม่ให้ชื่อซ้ำทับกัน ต้องมีสิทธิ์อ่านทั้ง prefix ของระเบียนและ `raw/_blobs/`

## 3. วิธีเขียน ตรวจซ้ำ และปิดรอบของ DBD

1. ตรวจไฟล์ในเครื่องเทียบ manifest และตรวจความสอดคล้องของ JSON ก่อนส่ง คำนวณ SHA-256 จาก byte จริง ไม่ใช้ชื่อไฟล์เป็นตัวตัดสิน
2. สร้างคีย์ `raw/_blobs/sha256/{sha256[:2]}/{sha256}` หากพบ object ที่ขนาดและ SHA-256 ใน metadata ตรงกัน ให้ใช้ของเดิม (`already_stored`) ถ้าไม่ตรงให้หยุดเป็น conflict ห้ามเขียนทับ ถ้าไม่พบจึงอัปโหลดและตรวจกลับ
3. เมื่อได้ receipt ของทุกไฟล์ เขียน `record-manifest.json` แล้วเขียน `_STORED` ของระเบียนเป็นลำดับสุดท้าย จากนั้นตรวจ marker, manifest และขนาดกับ SHA-256 metadata ของ blob จึงบันทึก receipt ราย batch ในเครื่อง
4. เมื่อ resume ให้ตรวจสมาชิกและข้อมูลระบุตัวตนของ receipt ก่อนข้าม batch ที่ครบ ตรวจ Raw ทั้งหมดอีกครั้งก่อนเผยแพร่ SQLite และตรวจซ้ำก่อนสร้างแผนลบไฟล์ในเครื่อง
5. SQLite อยู่ใน `derived/` แยกจาก Raw โดย `structured-manifest.json → observations[]` มี `observation_id`, `tax_id`, `checked_at`, `raw_bucket`, `raw_manifest_key`, `raw_sha256` และข้อมูลต้นทางที่มีมาให้ย้อนกลับได้ โดย `raw_sha256` คือ hash ของ `raw.json` ไม่ใช่ hash ของ manifest

| หลักฐาน | ขอบเขต |
|---|---|
| Raw `_STORED` | เวลาเขียน commit ของระเบียนหนึ่งเวอร์ชัน ไม่ใช่สถานะความครบของทั้งวัน |
| Structured `_STORED` | JSON v2 ระบุ key, bytes, SHA-256 ของ SQLite และ structured manifest |
| `groups/`, `raw-receipts/`, `ingestion-complete.json`, `cleanup-complete.json` | สถานะของงาน DBD ฝั่งเครื่องรัน ไม่ใช่ไฟล์ที่ต้องค้นใน bucket |

การใช้ blob ร่วมกันมีผลภายใน bucket เดียวกัน แม้คนละวันหรือคนละระเบียน หากเนื้อหาไฟล์เหมือนกันก็อ้างอิงไฟล์เดิมได้ ห้ามลบ blob เพราะลบระเบียนเดียวโดยไม่ตรวจการอ้างอิงอื่น นี่เป็นกติกาของแอปพลิเคชัน ไม่ใช่หลักฐานว่าเปิด Object Lock บน SILO แล้ว

## 4. โครงสร้างเป้าหมายสำหรับ RSS

ใช้ bucket `egp-rss-raw` แยกจาก `dbd-raw` แต่ให้โปรแกรมอ่าน manifest และ blob ใช้กติกาเดียวกัน ไม่ต้องสร้างไฟล์บริษัทหรือ SQLite เพียงเพื่อเลียนแบบ DBD

```text
egp-rss-raw/
└── raw/
    ├── egp-rss/2026-11-13/
    │   ├── 69119016001-15-{identity_hash_A}/rv-{version_A}/
    │   │   ├── record-manifest.json   → อ้างอิง ZIP
    │   │   └── _STORED
    │   └── 69119016001-D0-{identity_hash_B}/rv-{version_B}/
    │       ├── record-manifest.json   → อ้างอิง PDF
    │       └── _STORED
    └── _blobs/sha256/
        ├── ea/{sha256_ของ_ZIP_ขึ้นต้น_ea}
        └── 80/{sha256_ของ_PDF_ขึ้นต้น_80}
```

ตัวอย่างนี้แสดงผลหลังปรับตามข้อเสนอ ไม่ใช่รายงานว่าข้อมูลใน `egp-rss-raw` ถูกย้ายแล้ว

### รหัสที่ต้องแยกจากกัน

| สิ่งที่ต้องระบุ | กติกา |
|---|---|
| โครงการ | ใช้ `source_metadata.project_id` เป็นข้อความ 11 หลักเพื่อรวมทุกประกาศ ห้ามใช้เลขโครงการอย่างเดียวเป็น checkpoint |
| ประกาศ | ใช้ `announcement_id()` เดิม: `{project_id}-{type}-{identity_hash}` โดย hash มาจากเลขโครงการ ประเภท หน่วยงาน วัน ชนิดตัวอ้างอิง และ GUID หรือ link ที่ผ่านการตรวจ |
| เวอร์ชัน | ใช้ `version_id()` เดิม รวมชื่อไฟล์เชิงตรรกะกับ SHA-256 และ hash ของ metadata ทางธุรกิจ ไม่รวมเวลารันใหม่อย่างเดียว |
| เนื้อหาไฟล์ | ใช้ SHA-256 ของ byte จริงเป็นคีย์ blob ภายใน bucket ส่วนชื่อ ชนิด แหล่งที่มาและความสัมพันธ์เก็บใน manifest ของแต่ละประกาศ |

- ถ้าเป็นประกาศและเวอร์ชันเดิม ให้ตรวจของเดิมแล้วข้าม ไม่สร้างชุดใหม่เพียงเพราะรันซ้ำ
- ถ้าไฟล์เดียวกันอยู่ในสองประกาศ ให้เก็บสองระเบียนที่อ้างอิง blob เดียว แม้เลขโครงการเหมือนกันและเป็นประเภทเดียวกันก็อาจเป็นคนละประกาศ
- ถ้าประกาศเดิมแก้ไฟล์หรือ metadata ทางธุรกิจ ให้เก็บเวอร์ชันใหม่ ไม่ทับเวอร์ชันเก่า
- รักษา ZIP, PDF และ HTML ตาม byte ต้นฉบับ การแตก ZIP และ OCR เป็นงานปลายทาง ZIP กับ PDF ภายในเป็นคนละไฟล์ แม้ผู้ใช้จะมองว่าเป็นเอกสารเดียวกัน
- ชื่อไฟล์ที่ RSS สร้างปัจจุบันเป็น `{sha256}.{ext}` ไม่ใช่ชื่อจริงจากต้นทางเสมอ ถ้าต้องการชื่อเดิมให้บันทึกจากหลักฐานต้นทาง ห้ามพยายามย้อน hash เป็นชื่อไฟล์

## 5. จุดที่ทีม RSS ต้องปรับ

| ส่วน | การเปลี่ยนแปลงที่ต้องทำ |
|---|---|
| [Airflow: เลือกปลายทาง](../airflow_local/pipeline/split_runner.py) | แยก live และ fixture ให้ชัดเจน ใน LM ที่ตรวจยังบังคับ Docker MinIO และ `rss-split-test-{namespace}` อย่าใช้ path ที่เหมือนกันเป็นหลักฐานว่าเขียนเข้า SILO แล้ว |
| [RSS Connector](../rss-source/connector/connectors/egp_rss/connector.py) และ [Identity](../rss-source/rss_pipeline/identity.py) | คงรหัสประกาศ เวอร์ชัน และ metadata เดิม รวมถึงรายชื่อแหล่งที่มา ไม่ต้องเปลี่ยนตัวดึง RSS |
| [Ingestion](../rss-source/ingestion_model/core/ingestion.py) | คง `RawArtifact.storage_key` เป็น logical key ตามที่ core ตรวจไว้ ไม่แก้ให้เป็น blob key ตั้งแต่ connector |
| [RSS Storage](../rss-source/ingestion_model/storage/minio_storage.py) | ใช้กติกาเดียวกับ [DBD Storage](../DBD/ingestion_pipeline/storage/minio_storage.py): เขียน blob ตาม hash, คืน physical key ใน receipt, เก็บทั้ง `logical_storage_key` และ `storage_key` ใน manifest |
| [RSS Reconcile](../rss-source/rss_pipeline/reconcile.py) | ปัจจุบันเทียบและอ่านด้วย `a.storage_key` โดยตรง ต้องเปลี่ยนเป็นเทียบ logical key กับ artifact และอ่าน physical key จาก manifest หลังตรวจว่า key ตรงกับ SHA-256 คงการอ่าน byte แบบ streaming เพื่อเทียบ hash เดิมของ RSS |
| [RSS State](../rss-source/rss_pipeline/state.py) และ [Run](../rss-source/rss_pipeline/run.py) | รักษา checkpoint ราย query / ประกาศ / เวอร์ชัน แยกสถานะยืนยันการเก็บไฟล์ออกจาก coverage gap ของ feed ไม่ถือว่าทั้งวันครบเพราะพบ marker เดียว |

**ข้อควรระวังเรื่องข้อมูลเดิม:** รูปแบบ RSS ใน LM กับ DBD ต่างใช้ manifest v3 จึงดูแค่ `version == 3` ไม่ได้ ให้ตรวจว่ามีทั้งสอง key และ physical key ตรงกับสูตร blob หรือไม่ กรณี manifest เก่าอ้างไฟล์ใต้ `artifacts/` ให้อ่านตรงตามคีย์เก่าที่ตรวจสอบแล้ว ส่วน `{ปี พ.ศ.}/{project_id}/download-manifest.json` เป็นอีกโครงสร้างหนึ่ง ต้องมีตัวอ่านแยก ไม่ใช่ Raw Manifest v3

ถ้าจะย้ายข้อมูล ให้สร้างรายการเทียบ path เก่า → ประกาศ → เวอร์ชัน → blob ก่อน ยืนยันข้อมูลจาก `project_info.json` และ manifest เดิม ไม่เดาวันจากปีงบประมาณ ไม่สร้าง GUID หรือไฟล์ ZIP ต้นฉบับขึ้นเองเมื่อมีเพียง PDF ที่แตกแล้ว แยกรายการที่ยืนยันตัวตนไม่ได้ไว้ตรวจ และไม่ลบข้อมูลเดิมจนกว่าจะตรวจครบ

## 6. เกณฑ์ทดสอบก่อนเปลี่ยนระบบจริง

ใช้ข้อมูลจำลองและ bucket แยก ไม่ใช้ checkpoint ของงานจริง

- [ ] โครงการเดียวมีประกาศ 15 และ D0 ได้สองระเบียน เปิดเอกสารของแต่ละประกาศได้ถูกต้อง
- [ ] สองประกาศอ้างไฟล์เนื้อหาเดียวกัน มีหนึ่ง blob แต่มีสอง manifest และสอง marker
- [ ] รันซ้ำแล้วไม่เพิ่ม object โดยไม่จำเป็น เปลี่ยนเนื้อหาแล้วเวอร์ชันเดิมยังอ่านได้
- [ ] หยุดหลังเขียน blob แต่ก่อนออก marker แล้ว resume ได้ ไม่แจ้งว่าเสร็จล่วงหน้า
- [ ] หาก blob หาย ขนาดผิด hash ผิด หรือ manifest ชี้ผิด key ต้องไม่ mark verified และไม่ลบไฟล์ในเครื่อง
- [ ] อ่านตัวอย่างจาก layout เก่าและใหม่ได้โดยไม่จับคู่ผิด และยังรายงาน coverage gap แยกจากการส่งไฟล์สำเร็จ

**อ้างอิง DBD:** [สร้างระเบียนและตรวจไฟล์](../DBD/src/dbd_pipeline/storage.py) · [สร้าง key และ version](../DBD/ingestion_pipeline/core/models.py) · [การบันทึก checkpoint และตรวจทั้งรอบ](../airflow_local/pipeline/dbd_round.py) · [สร้าง SQLite snapshot](../DBD/src/dbd_pipeline/structured_snapshot.py) · [ภาพรวม DBD สามขั้น](DBD_THREE_STAGE_TH.md)
