"""Readiness probe: local SILO and local Chromium only; no source API requests."""
import hashlib
import io
import os
from minio import Minio
from playwright.sync_api import sync_playwright

client=Minio('silo:9000',access_key=os.environ['MINIO_ROOT_USER'],
             secret_key=os.environ['MINIO_ROOT_PASSWORD'],secure=False)
bucket='local-v2-live-20261230-preflight'
if not client.bucket_exists(bucket):client.make_bucket(bucket)
body=b'isolated-live-e2e-preflight-v1'
client.put_object(bucket,'readiness.txt',io.BytesIO(body),len(body))
response=client.get_object(bucket,'readiness.txt')
try:assert response.read()==body
finally:response.close();response.release_conn()
with sync_playwright() as p:
    browser=p.chromium.launch(headless=True,args=['--disable-gpu'])
    page=browser.new_page();page.route('**/*',lambda route:route.abort())
    page.set_content('<html><body>Local-only readiness</body></html>')
    assert page.pdf(format='A4').startswith(b'%PDF-')
    browser.close()
print('PASS local SILO read/write, Chromium launch/render, no upstream requests')
