# คู่มือเชื่อม Source ใหม่กับ Common Identifier Registry

## แนวคิด

แต่ละ Connector แปลงรหัสจาก source ของตนเป็น identifier schema กลาง และ publish contribution ที่ immutable เข้า MinIO. DBD และ RSS อ่านด้วยชนิดรหัสและรวมรหัสซ้ำโดยไม่กำหนด source_id. ไม่ต้องแก้ DAG ของผู้บริโภคเมื่อเพิ่ม source ใหม่. รหัสทุกตัวเป็น String เพื่อรักษาเลขศูนย์ และห้ามอนุมานรหัสของหน่วยงานหลักจาก prefix ของรหัสหน่วยงานย่อย

| identifier_type | ความหมาย | Validation |
| --- | --- | --- |
| th.dbd.jp_no | เลขทะเบียนนิติบุคคล | ตัวเลข 13 หลัก; ต้องเป็น candidate นิติบุคคลจาก source |
| th.egp.dept_code | รหัสหน่วยงานที่ map เข้าระบบ e-GP | ตัวเลข/ตัวอักษรนำหน้า; RSS ปัจจุบันเลือกเฉพาะตัวเลข 4–5 หลัก |
| th.egp.sub_dept_code | รหัสหน่วยงานย่อย | ต้องส่ง parent_identifier_value เป็น DeptCode ที่ทราบจริง |

หาก source ใช้รหัสคนละระบบอ้างอิง ต้อง mapping ให้ตรง authority ก่อน ไม่ควรนำเลขที่หน้าตาคล้ายกันมารวมกันเอง. การใช้ sub_dept_code ใน RSS ยังไม่ยืนยันว่าต้นทางรองรับ; เก็บไว้สำหรับ graph/data linking ก่อน

## Contract ของ contribution

Bucket: common-identifiers-test-<namespace> ในชุดทดสอบ

```text
identifiers/<identifier_type>/<source_id>/<source_partition>/<source_revision>/
  identifiers.csv
  manifest.json
  _READY
```

source_id ใช้ชื่อคงที่, source_partition ใช้วันที่/เดือน/snapshot ของแหล่งข้อมูล, source_revision ใช้ version หรือ content hash ที่คงที่เมื่อเนื้อหาเดิม. ถ้าเนื้อหาเปลี่ยนต้องใช้ revision ใหม่ ไม่ overwrite ของเดิม. Writer ตรวจรหัส, SHA-256, size, count และเขียน _READY สุดท้าย. Reader อ่านเฉพาะ contribution ที่ commit และตรวจ hash ตรงกัน. Duplicate key คือ identifier_type + identifier_value; provenance ทุก source ยังเก็บครบ

### Input ของ writer

| ฟิลด์ | จำเป็น |
| --- | --- |
| identifier_value | ใช่ (String) |
| source_record_id | ใช่ — ID ระเบียนต้นทาง |
| source_artifact_key | ใช่ — key/locator ของหลักฐานต้นทาง |
| source_row | ใช่ — แถว/ตำแหน่งต้นทาง |
| source_bucket | แนะนำเมื่อหลักฐานเป็น MinIO |
| role | แนะนำ เช่น contractor, bidder, department |
| parent_identifier_value | จำเป็นเฉพาะ sub_dept_code |
| origin_file และ origin_row | optional เพิ่มร่องรอย raw source |

Writer เติม identifier_type, source_id, source_partition, source_revision, parent_identifier_type ให้ตาม contract. เก็บ source artifacts/manifest ต้นทางเองก่อน publish รหัส และอ้างอิงตำแหน่งจริงเพื่อให้ย้อนกลับไปตรวจได้

## ตัวอย่าง Connector

ตัวอย่าง Python ภายใน Airflow worker (วางสคริปต์ใน airflow_local/pipeline ซึ่ง mount ที่ /opt/pipeline/runner). ใช้ credential ของ MinIO ที่ตั้งไว้ใน config ไม่ hardcode รหัสใน connector.

```python
import os
import sys
sys.path[:0] = ["/opt/pipeline", "/opt/pipeline/runner"]
from dotenv import dotenv_values
from minio import Minio
from identifier_registry import RegistryStore, publish, JP, DEPT, SUB

namespace = os.environ["SPLIT_NAMESPACE"]         # fixture-team-test
s = dotenv_values(os.environ["PIPELINE_MINIO_ENV"])
client = Minio(os.environ["PIPELINE_MINIO_ENDPOINT"],
               access_key=s["MINIO_ACCESS_KEY"],
               secret_key=s["MINIO_SECRET_KEY"], secure=False)
store = RegistryStore(client, f"common-identifiers-test-{namespace}")
store.ensure()

# ตัวอย่างสังเคราะห์; ใน connector จริงอ้างอิง artifact ที่จัดเก็บจริง
def row(value, record_id, parent=""):
    return {
        "identifier_value": value,
        "source_record_id": record_id,
        "source_artifact_key": "synthetic/example.csv",
        "source_row": "2",
        "role": "example",
        "parent_identifier_value": parent,
    }

for kind, rows in [
    (JP, [row("0123456789012", "company-1")]),
    (DEPT, [row("0806", "dept-1")]),
    (SUB, [row("080601", "sub-1", "0806")]),
]:
    result = publish(store, kind, "my-source", "2026-12-22", "fixture-v1", rows)
    print(result)
```

ชนิดที่ source ไม่มี ไม่ต้อง publish. หาก identifier ผิด format writer จะ reject contribution; ให้ connector ตรวจและ log invalid rows ก่อนส่ง อย่าแปลงเลข 12 หลักเป็น 13 ด้วยการเติม 0 แบบเดา

## Reader และ downstream

```python
from pathlib import Path
from identifier_registry import select, JP

selected = select(store, JP, Path("/opt/pipeline-runtime/my-consumer"))
print(selected["unique_count"], selected["observation_count"])
```

ผล selection มี manifest.json, jp_no.csv และ provenance.csv (หรือ dept_code.csv/sub_dept_code.csv ตามชนิด) รวมถึง relationships.csv สำหรับ SubDeptCode. ทุก run pin selection_id ที่อ้างอิง manifest hash ของ contribution แต่ละรายการ. DBD ใช้ selection manifest กลางในการ trace no-match; RSS ใช้ DeptCode ที่รองรับและบันทึก unsupported codes. Reader ไม่ต้อง filter source_id.

## Checklist ก่อนเชื่อมแหล่งใหม่

- ตรวจสิทธิ์ใช้งานต้นทางและ format จริง
- Map identifier type, เก็บ String และ parent relation ที่ถูกต้อง
- ส่ง source metadata และหลักฐานที่ย้อนตรวจได้
- Test input invalid/duplicate, publish ซ้ำ, commit ที่ยังไม่พร้อม และ data revision ใหม่
- ใช้ fixture namespace ก่อนต่อระบบจริง และตรวจ _READY/manifest/SHA-256
- ตรวจว่า Consumer อ่านข้อมูลเพิ่มได้โดยไม่แก้ DAG หรือเลือก source เพิ่ม
