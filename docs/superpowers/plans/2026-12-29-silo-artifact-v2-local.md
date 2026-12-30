# SILO Artifact v2 — Local Implementation Plan

> **For agentic workers:** Use superpowers:executing-plans after approval. Steps use checkboxes for tracking.

**Goal:** ทดสอบว่า e-GP และ DBD ใช้สัญญาข้อมูลเดียวกัน โดยแชร์เนื้อหาเดิมได้ ไม่สูญเสียความสัมพันธ์ และ publish แบบขนานแล้ว resume ได้

**Architecture:** คง 3 DAG และ Common Identifier Registry เดิม เปลี่ยนเฉพาะทางจัดเก็บผ่าน adapter ภายใต้โหมด local-v2 แยก binary blob, record manifest และ publication receipt ออกจากกัน

**Tech Stack:** Python, Airflow, Docker Compose, SILO (S3 API), SQLite

**Spec:** ขอบเขตที่ผู้ใช้ยืนยันในแชต; โครงสร้าง DBD เดิมสำหรับเทียบ: `docs/DBD_SILO_RAW_STRUCTURE_FOR_RSS_TH.md`

## Global constraints

ทำบน Nine; ไม่มี live credentials, source API calls, production volume, migration, schedule หรือการแตะ checkpoint batch 113 ในการทดสอบนี้ ห้ามใช้ MinIO แทนแล้วรายงานว่าผ่าน SILO

## Review focus

ID ที่มีศูนย์นำหน้า; หลายบทบาทใช้ไฟล์เดียวกัน; PUT สำเร็จแต่ client timeout; worker สองตัวเขียน key เดียวกัน; receipt เก่าคนละ schema/endpoint

## 0. เก็บ baseline ก่อนแก้

- [x] ตรวจ branch, staged/unstaged และ untracked บน TOR; เลือก source, tests และ docs เดิมทีละ path ตรวจ staged diff และ secrets ก่อน commit ไม่รวมแผนใหม่นี้ใน baseline
- [x] ไม่ stage .env, checkpoint, raw, logs, SQLite หรือผล benchmark; คงไฟล์เหล่านั้นไว้ที่เดิม บันทึก commit SHA และตรวจว่ามี source ที่ยังไม่เก็บหรือไม่ ไม่ push

Baseline ที่บันทึกก่อนเริ่ม: `392022a wip: checkpoint DBD split pipeline and docs` บน branch `Nine`; ไม่มีการ push

## 1. สร้าง local lab

- [x] เพิ่ม local-only Compose โดย pin `docker.io/pgsty/silo:RELEASE.2026-12-26T00-00-00Z` แยกจาก airflow_local/docker-compose.yaml และ pipeline/split_storage.py เดิม; local S3 ports bind เฉพาะ loopback และใช้ volume ใหม่แยกจาก MinIO test
- [x] แยก compose project, network, host ports แบบ loopback, volume และ credentials; ไม่ mount production `.env`; ทุกการทดสอบ manual/fixture เท่านั้น. Airflow metadata/checkpoints ไม่ได้ย้ายหรือแตะ
- [x] Negative test: ส่ง hostname/IP จริงหรือ config เปล่าเข้า resolver ต้อง fail ก่อนเปิด connection; ให้ fixture worker เข้าถึงเฉพาะ services ใน lab

Local SILO image ที่ทดสอบ: `docker.io/pgsty/silo:RELEASE.2026-12-26T00-00-00Z`; digest `sha256:4689ceceda2aa0fd266c3c25036442a5c3af47abff78598a29c6df567c0942b8`. Image docs identify `pgsty/silo` as the maintained MinIO fork and document the loopback local setup. The exact pin is recorded in Compose.

## 2. สัญญา artifact และ reader

- [x] เพิ่ม airflow_local/pipeline/artifact_v2.py และ test_artifact_v2.py: blob key = blobs/sha256/{prefix2}/{sha256}; manifest key = records/{source}/{partition}/{record_id}/{version}/manifest.json ภายใน bucket ที่กำหนด ขอบเขต dedup คือภายใน bucket ไม่อ้างว่าข้าม bucket
- [x] Manifest ระบุ schema_version, source, partition, record_id, version และ artifacts[]; แต่ละ entry มี occurrence_id จากรหัสรายการต้นทางหรือ stable source path, role, original_name, source locator, size_bytes, sha256, blob_key; เก็บ ID เป็น string และผูก tax ID เพิ่มเฉพาะเมื่อแหล่งข้อมูลระบุจริง
- [x] DBD ใช้ jp_no, RSS ใช้ project_id และเก็บประเภทประกาศ; e-GP Batch CSV ที่ครอบคลุมหลายโครงการใช้รอบเดือน + dataset เป็น record ไม่สร้าง project ID ปลอม แยก derived SQLite/cleaned CSV ออกจาก original
- [x] Fixture: สอง source record ใช้ content เดียว → 1 blob/2 manifests; หนึ่ง record กับ artifact หลาย role ถูกแทนได้ใน contract; ID เก็บเป็น string; path traversal ถูกปฏิเสธ. ยังไม่มี reader/export integration หรือ HTML quality rules

## 3. Parallel publisher และ checkpoint

- [x] เพิ่ม pipeline/artifact_publisher_v2.py; bounded workers (1–32), streaming source/read-back, exact size+SHA-256 verification, blob reuse และ stable result order
- [x] ทดสอบ conditional create บน SILO จริงใน lab; writer ที่แพ้ race หรือ timeout หลัง PUT ต้องตรวจ object ก่อน retry ไม่ overwrite ถ้า size/hash/read-back ไม่ตรง ให้ค้างเป็น failed พร้อมหลักฐาน ไม่ออก receipt
- [ ] Production task boundaries (`pipeline/dbd_round.py` และ live RSS task) ยังไม่เปลี่ยน: run live `publish_dbd_storage` ยัง `running` และไฟล์เหล่านี้อาจถูกใช้อยู่โดย task จึงไม่แก้ในระหว่างงาน. Local-only fixture ใช้ adapter/batch receipt แยกและเชื่อมลำดับ blob verified → manifest verified → receipt → read-back gate → completion marker → fixture cleanup แล้ว; จะย้าย integration เข้า production task boundaries หลัง live run terminal และยืนยัน scope อีกครั้ง
- [x] Fault injection บน SILO: จำลองล้มเหลวตอน PUT manifest หลัง blob verified, เก็บ partial per-record receipt, resume ตรวจของเดิมก่อนและไม่ PUT blob ซ้ำ; warm resume ผ่าน
- [x] Fault cases: interruption ก่อน completion marker ไม่มี marker และ verify resume ผ่าน; truncated GET ปิด fail แล้ว resume ได้; tampered receipt proof และ remote manifest metadata ไม่มี marker
- [x] Cross-process same-key manifest race บน local SILO: two spawned writers เห็น key ว่างพร้อมกัน; หนึ่ง writer สร้าง manifest อีก writer ได้ immutable conflict และ object เดิมไม่ถูกเขียนทับ

## 4. End-to-end และตัดสินผล

- [x] Airflow fixture: e-GP Batch fixture 4 ชุด → existing Cleaner → Registry; สร้าง DBD/RSS model-shaped fixture records จาก JP/Dept selections เดียวกัน. Coverage-gap/unmatched API behaviour ยังไม่ครอบคลุมเพราะไม่ได้เรียก source API
- [x] เทียบ manifest, blob inventory และ byte-for-byte fixture files; local fixture completion-marker และ verified cleanup gate เพิ่มแล้ว. เพิ่ม DBD structured SQLite snapshot แยกเป็น derived record พร้อม integrity/FK checks; production task completion/cleanup ยังไม่ถูกเปลี่ยน
- [x] รัน Airflow fixture ซ้ำ: รอบสอง upload blob ใหม่ 0 และ reuse 10 occurrences; publisher interruption/resume มี unit + SILO smoke evidence. ต่อมาเพิ่ม cross-process same-key race smoke บน local SILO แล้ว
- [x] Benchmark fixture namespace ว่างบน SILO worker 1/2/4/8 จำนวน 3 รอบ; แยก cold upload กับ warm resume และวัด wall time/records/s/MiB/s. ผล local: fresh records/s = 23.31/39.75/59.30/63.96; resume records/s = 62.85/94.39/110.54/126.98. ยังไม่ได้วัด p95 PUT/GET, retries, peak memory; ตัวเลขไม่ใช่ SILO production estimate
- [x] จัดทำผล benchmark serial/parallel เดิม, reconciliation/error cases และ runbook rollback ใน `docs/ARTIFACT_V2_LOCAL_LAB_RUNBOOK_TH.md`; production canary, backfill และการใช้ receipt เดิมยังต้องอนุมัติแยก

## Execution status (2026-12-29)

- Targeted Artifact v2 tests: 12/12 passed, including receipt identity checks and injected publish/resume.
- Local SILO integration smoke: passed; DBD-like and RSS-like records with identical bytes resulted in one blob and two source manifests; injected interruption resumed without re-uploading the blob; warm resume also passed. Each fixture bucket was cleaned.
- SILO benchmark ran with 12 synthetic 1 MiB records, 3 rounds per worker count: fresh median 23.31/39.75/59.30/63.96 records/s and warm resume 62.85/94.39/110.54/126.98 records/s at 1/2/4/8 workers. This is local synthetic evidence only.
- Local lab SILO container/network is running on loopback ports 39100/39101 with its own volume; production and Airflow containers were not stopped or modified.
- Full unrelated pipeline test discovery was also attempted; two DBD test modules could not import sibling modules under this host invocation (`dbd_search`, `dbd_pipeline`). Do not treat that run as a full-suite pass/failure attributable to Artifact v2.
- Open work: existing DAG adapters/tasks are not wired; production checkpoint/receipt integration is not changed; all-source Airflow E2E and cross-process conditional-write verification remain outstanding. This is still not completion of the full plan.
- Live DBD run `manual__nine_dbd_resume_three_tasks_20261228_a` was observed running; its publish log progressed to reused batch 59. No extra retry was issued. The one-shot automation is set for 2026-12-30 02:57:43 Asia/Bangkok and will inspect the run, retry only the publish task once if failed and safe, or run fixture checks and report prioritized improvements if no publish task remains.

## Execution update (2026-12-30)

- Added an opt-in `airflow-test` Compose profile and isolated image based on the existing Airflow 3.4.1 worker image; it uses a disposable SQLite metadata DB, the dedicated SILO lab network, read-only mounts, and a fixture-only bucket. The default local SILO service remains unchanged.
- Ran `artifact_v2_fixture_e2e` through Airflow three times. All runs succeeded across all four tasks (synthetic e-GP CSV -> existing Cleaner -> Common Identifier Registry selection -> parallel artifact v2 publish -> manifest/receipt/byte verification). First publish: 3 source manifests, 10 occurrences, 9 unique blobs, 2,047 bytes. Later publishes: 0 blobs uploaded and 10 blob references reused per run.
- Independent read-only SILO inventory check: 18 objects total (3 record manifests, 9 content-addressed blobs, 6 registry objects); all 9 blob keys matched their streamed SHA-256 and summed to 2,047 bytes.
- Targeted Artifact v2 plus Airflow integration guard suite: 16 tests passed. This is fixture-level integration only; it does not wire or run live DBD/RSS/EGP collectors, touch production checkpoint state, or prove concurrent conditional-write behavior.
- The live DBD Airflow run `manual__nine_dbd_resume_three_tasks_20261228_a` was rechecked and still has `publish_dbd_storage=running`; no retry was launched while it is active. Existing one-shot follow-up remains scheduled for 2026-12-30 02:57:43 Asia/Bangkok.
- Remaining plan work includes connecting DBD/RSS/EGP batch publication adapters and receipts to real task boundaries, testing race/timeout and interruption cases across processes, and validating downstream completion/cleanup gates. Do not treat this update as full plan completion.

## Execution update (2026-12-30, later)

- Fixed the Airflow fixture's cross-run resume test: the fixture root and bucket are now stable for this isolated test namespace, and the staging/receipt root is stored on a dedicated named volume. The volume mount point is pre-created for the `airflow` user. No existing volume was removed; the failed first attempt on the new root was due to a root-owned mount point and was corrected with a new v2 test volume.
- E2E first pass on isolated SILO bucket `artifact-v2-e2e-airflow-20261230d`: all 4 Airflow tasks succeeded. Publish stored 3 source records / 3 manifests, 13 artifact occurrences, uploaded 12 unique blobs and reused 1 shared blob; verification read back 3,242 bytes and checked manifest/blob content.
- E2E second pass against the same root, receipt, and bucket: all 4 tasks succeeded; publisher uploaded 0 blobs and reused all 13 occurrences; verification again passed with 3 manifests, 12 unique blobs, and 3,242 bytes. This proves fixture-level idempotent resume across separate test containers, not cross-process race safety.
- Targeted Artifact v2 + source adapter + batch receipt + Airflow integration unit tests: 18/18 passed. Compose config validation also passed.
- Live DBD run `manual__nine_dbd_resume_three_tasks_20261228_a` had failed at publish after reusing 112 raw receipt groups (11,196 records) because `Storage health check failed`; fetch summary is complete for 28,814 records and the completion marker is absent. Read-only SILO bucket visibility is now healthy for the configured live target. Only the failed `publish_dbd_storage` task was cleared for retry, constrained to its exact logical date/task selector; `fetch_dbd` and `prepare_jp_no_input` remain successful. The task is currently running again. No fetch, checkpoint reset, raw cleanup, or production schedule change was performed.
- A one-shot follow-up was moved to 2026-12-30 03:57 Asia/Bangkok. It must not retry while publish is running; it will inspect completion/receipts and continue only if the task is terminal and safe.
- Plan remains open: production DAG integration for Artifact v2 is not done; interruption-before-marker, cross-process same-key race/timeout, full reconciliation, and source-specific cleanup gates remain unverified. Do not call the overall plan complete from fixture results alone.

## Execution update (2026-12-30, conditional-write hardening)

- Added conditional immutable manifest creation (`If-None-Match: *`) with mandatory read-back reconciliation after a conditional conflict or ambiguous PUT exception. Blob publication remains streaming/content-addressed; manifest PUT is a small single-part conditional operation.
- Added fault tests for a competing identical manifest, a competing conflicting manifest, and a timeout after server commit. Conflicting manifest bytes remain unchanged and publication fails; matching bytes are reused after read-back.
- Verified the conditional path against the isolated local SILO using MinIO Python SDK 7.2.20: first conditional create succeeded, an identical competing writer was reconciled as reuse, and a different manifest under the same logical key was refused while the original remained intact. Probe objects are confined to bucket `artifact-v2-conditional-write-test`.
- Added explicit adapter tests proving EGP batch artifacts keep both project and tax identifiers, DBD artifacts keep `jp_no` as a string, RSS artifacts keep project/dept refs, and each occurrence retains its own SHA-256. Added a negative test for missing fixture credentials.
- Current targeted unit/integration suite: 24 tests (re-run after the new tests before treating this count as final). Repeated Airflow E2E on the stable local bucket still passed all 4 tasks, with 0 blob uploads on warm resume and byte-for-byte verification.
- The DBD production retry remains separate from this local SILO work. It had reached raw-receipt reuse through group 16 with no new errors at the last read-only snapshot.
- Cross-process stress/race load, truncated-read and remote-corruption reconciliation, explicit pre-completion-marker interruption, and local raw cleanup gating remain open. These require additional implementation/verification; the plan is not complete.

## Execution update (2026-12-30, local SILO race verification)

- Updated the SILO smoke fault injector to intercept the publisher's conditional manifest PUT path (`_put_object`); the first run exposed that the old injector only intercepted regular `put_object` and therefore did not trigger the intended interruption. No production publisher code was changed for this harness correction.
- Ran the smoke against loopback `127.0.0.1:39100`, using credentials from the isolated local lab env only. Result: one unique probe bucket was cleaned after the single-process interrupted publish/resume test, then a separate disposable bucket was created and cleaned for the cross-process race.
- Cross-process result: `PASS SILO cross_process_manifest_race=one_winner_one_conflict immutable=true`; inventory was exactly one manifest and one blob, and the stored manifest belonged to the winning writer. This is a two-process correctness probe, not stress/load evidence.
- Fresh targeted suite: 26/26 passed (`test_artifact_v2`, publisher, adapter, batch receipt, fixture E2E, and Airflow DAG guard tests).
- RSS fixture is mapped through its existing `RSSConnector.load` into the same `RecordManifest`/`ArtifactEntry` contract as DBD; project ID and department reference stay source metadata/entity refs, while each attachment has its own occurrence ID, role, original name, source locator, byte size, SHA-256 and shared content-addressed blob key. This is verified for fixtures only; the live `rss_pipeline` DAG path is not switched to Artifact v2.
- Remaining plan items are still material: existing DBD/e-GP/RSS DAG task wiring, production-safe migration/receipt separation, interruption before final completion marker, and truncated/corrupt remote read handling. No live artifact format was changed.

## Execution update (2026-12-30, fixture completion and cleanup gates)

- Added a completion marker written only after receipt identity, receipt manifest proofs, remote manifests, blob bytes, and inventory are verified. It is bound to the isolated bucket/target, input fingerprint, receipt SHA-256 and expected manifest keys.
- Added a fifth manual fixture DAG task `cleanup_verified_fixture_inputs`. It refuses to remove local generated source/clean/DBD/RSS fixture files unless the completion marker and current receipt agree; it deletes only fixed fixture-root children and leaves receipt/markers in place. Starting preparation invalidates stale completion/cleanup markers.
- TDD verification: marker/cleanup tests were observed RED before the implementation and then passed. Corrupt remote blob read-back produces no completion marker; missing marker prevents cleanup.
- A warm-run test initially failed because a freshly rebuilt synthetic RSS bundle used a new `completed_at`, changing the immutable manifest proof despite identical source bytes. Added a deterministic timestamp only to RSS fixtures; the regression test was RED→GREEN.
- Local SILO E2E on a fresh isolated bucket completed twice with the same receipt/root: first pass 12 blobs uploaded, one reused, 3 manifests/13 occurrences/3,242 verified bytes; second pass 0 uploads and all 13 occurrences reused. Both passes verified content and wrote completion markers, then the gated cleanup removed only the generated fixture inputs.
- Fresh Artifact v2 targeted suite: 30/30 passed. The two-process immutable manifest race smoke remains passing (one winner, one conflict, one manifest/one blob).
- Current gap: only the isolated fixture DAG has the full five-task chain. Existing EGP/DBD/RSS source DAGs and production receipt/checkpoint/cleanup boundaries are not switched to Artifact v2; production data and live storage remain unchanged.

## Execution update (2026-12-30, DBD structured SQLite fixture and deterministic resume)

- Added the existing DBD SQLite exporter to the local fixture as a distinct derived Artifact v2 record (`dbd-datawarehouse-structured`); it is separate from the raw DBD observation record and passes SQLite `integrity_check` and foreign-key validation before publication.
- Added a regression test for rebuilding the same SQLite snapshot. It failed before the fix because re-importing into the same SQLite file changed byte layout/hash even with unchanged logical rows. The fixture now recreates only its fixed generated SQLite file and WAL/SHM sidecars before export, with symlink/path containment checks; the deterministic test is GREEN.
- Targeted Artifact v2 suite: 34/34 passed. `py_compile` passed for the modified fixture module and tests. A broader `test_*.py` discovery was also attempted (97 tests); it did not pass because of unrelated DBD-suite import/runtime setup errors and one existing resume assertion expecting `TimeoutError` but receiving `OSError`. Those failures are not being represented as a green full-repository suite.
- Fresh local SILO E2E (fixture-only bucket `artifact-v2-e2e-full-20261230b`, loopback endpoint): first pass verified 4 records, 14 artifact occurrences, 13 unique blobs, 89,258 bytes; 13 uploaded and one shared blob reused. Warm resume verified the same 4 manifests and 14 occurrences with 0 uploads and 14 reuse hits. Both passes passed remote read-back and gated fixture cleanup.
- RSS and DBD fixture records use the same manifest/blob contract, while retaining source-specific identities and metadata. RSS stays keyed to its announcement/project and attachment occurrences; DBD stays keyed to `jp_no`. This proves the shared model on fixtures only; the live RSS DAG has not yet been migrated.
- Latest read-only live Airflow snapshot: `prepare_jp_no_input=success`, `fetch_dbd=success`, `publish_dbd_storage=running` for `manual__nine_dbd_resume_three_tasks_20261228_a`. Do not clear/retry or start a competing publish while it is running. The already-recorded one-shot follow-up remains responsible for inspecting its terminal state; no fetch or checkpoint reset was done.
- Overall plan is still open: real EGP/DBD/RSS DAG integration, production receipt/checkpoint separation, interrupted final-marker reconciliation, and source-specific raw cleanup gates remain to be implemented and tested before claiming completion.

## Execution update (2026-12-30, Airflow fixture resume with DBD SQLite)

- Added isolated-run overrides for the fixture DAG bucket and receipt root, constrained to the `artifact-v2-e2e-` namespace and its dedicated fixture volume. The prior attempt correctly refused a stale receipt because it reused the historical fixture namespace after adding the fourth record; no existing bucket or receipt was reset.
- Fresh fixture DAG first pass on bucket `artifact-v2-e2e-airflow-20261230g`: all 5 tasks succeeded; 4 source records (EGP batch, DBD raw, DBD structured SQLite, RSS), 14 artifact occurrences, 13 blobs uploaded, 1 shared blob reused; completion/read-back/cleanup gate passed.
- Warm fixture DAG pass on the same bucket and receipt root: all 5 tasks succeeded; 0 blobs uploaded and 14 occurrences reused; verification and gated cleanup passed.
- Added explicit failure-path tests for interruption before marker write and remote manifest metadata tampering. The first failure injection leaves no completion marker; a subsequent verification resumes and passes. Both tests passed without changing runtime behavior. Combined scoped suite is now 37/37.
- Added `docs/ARTIFACT_V2_LOCAL_LAB_RUNBOOK_TH.md` with isolated setup, first/warm-run commands, pass criteria and stop/rollback instructions. It explicitly forbids using production credentials and `docker compose down -v`.
- Re-ran the 12 × 1 MiB synthetic SILO benchmark for 3 rounds at workers 1/2/4/8. Median fresh throughput was 23.21/44.29/63.00/70.16 records/s; warm resume was 57.49/87.86/108.06/125.78 records/s. On this loopback fixture, 8 workers were about 3.02× the 1-worker fresh throughput and 2.19× the warm-resume throughput; this is not a production sizing claim.
- The still-running live DBD publish task remains untouched; production `dbd_round.py`/RSS task wiring is deliberately not modified while that task may be using those files. The plan is not complete until production integration is separately safe and verified.

## Execution update (2026-12-30, prepare-all-before-publish gate)

- Split fixture materialization from upload. The Airflow DAG now orders `prepare_fixture_and_clean` → `publish_and_select_common_identifiers` → `materialize_source_artifacts` → `publish_artifact_v2_parallel` → `verify_receipts_manifests_and_bytes` → `cleanup_verified_fixture_inputs`.
- The materialize stage creates the complete EGP cleaned batch record, DBD raw record, DBD structured SQLite snapshot and RSS connector record before upload; it writes a fixture-local staged-record index. Publish and verify consume only that stage index and do not create new source records during upload. The cleanup gate removes the stage index only after verified completion.
- First run against fresh local SILO fixture bucket `artifact-v2-e2e-airflow-20261230i`: all 6 tasks succeeded; stage contained 4 records / 14 occurrences; publish uploaded 13 blobs and reused one shared blob; remote verification and gated cleanup passed.
- Warm resume using the same bucket and receipt root: all 6 tasks succeeded; publish uploaded 0 and reused 14 occurrences; verification and cleanup passed.
- Direct CLI E2E on a separate local bucket `artifact-v2-e2e-full-20261230h` also passed twice with the same 4/14/13 inventory and warm resume behavior. Scoped Artifact v2 suite is now 38/38 passed.
- Latest live DBD read-only snapshot remains `running`; attempt 16 log continued through `DBD_RAW_CHECKPOINT_REUSED batch=106 records=100 total=10,596` at 2026-12-29 16:41:29 UTC. No production task/checkpoint/storage action was taken.
- Open scope remains the real production DAG wiring and full-suite DBD test failures; isolated local E2E is strong fixture evidence, not proof that live DBD/RSS/EGP DAGs have migrated.

## Execution update (2026-12-30, staged-input gate and six-task Airflow rerun)

- Added a fail-closed publish precondition: publish now validates the complete local staged-record index before even checking or creating the target bucket. A test was RED when bucket access happened before staging validation, then GREEN after ordering was corrected.
- Removed the now-unused in-task source-record builder so source/derived materialization has one path, before parallel publication. Receipt verification consumes the persisted stage index, while hash/size and remote read-back checks remain unchanged.
- Scoped suite: 39/39 passed. Direct local SILO E2E on bucket `artifact-v2-e2e-full-20261230j`: first pass 4 records / 14 occurrences / 13 uploads / 1 reuse; warm pass 0 uploads / 14 reuse; both verified and gated cleanup passed.
- Airflow fixture E2E on isolated bucket `artifact-v2-e2e-airflow-20261230k`: all six tasks succeeded on first and warm runs. First publish 13 uploads / 1 reuse; warm publish 0 uploads / 14 reuse. Thus all source and derived artifacts are staged before storage begins.
- Production DBD task remains separate and untouched; existing production EGP/DBD/RSS DAGs remain on their current storage path pending safe integration after the live DBD task is terminal.
