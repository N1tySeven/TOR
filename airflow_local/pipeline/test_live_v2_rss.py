import json
import tempfile
import unittest
import os
import subprocess
import sys
from pathlib import Path
from live_v2_runner import rss_live

class RssLivePathTests(unittest.TestCase):
    def test_bounded_collection_preserves_full_attachment_and_resumes_without_requests(self):
        # DBD and RSS carry separate connector SDK packages named `connectors`.
        # Production tasks run in separate Python processes; reproduce that boundary
        # instead of allowing earlier DBD tests to poison RSS imports in this suite.
        if os.environ.get('LIVE_RSS_TEST_CHILD')!='1':
            result=subprocess.run([sys.executable,'-m','unittest',
                'test_live_v2_rss.RssLivePathTests.test_bounded_collection_preserves_full_attachment_and_resumes_without_requests'],
                env={**os.environ,'LIVE_RSS_TEST_CHILD':'1'},capture_output=True,text=True)
            self.assertEqual(result.returncode,0,result.stdout+result.stderr)
            return
        from rss_pipeline.run import Fixtures
        class Counted(Fixtures):
            calls=0
            def get(self,url):
                self.calls+=1
                return super().get(url)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source=Counted()
            rss_live(root,{'departments':['0030']},'2026-10-29',1,source)
            self.assertEqual(source.calls,1)
            before=(root/'rss'/'stage.json').read_bytes()
            rss_live(root,{'departments':['0030']},'2026-10-29',1,source)
            self.assertEqual(source.calls,1)
            self.assertEqual((root/'rss'/'stage.json').read_bytes(),before)
            result=json.loads((root/'rss'/'live-result.json').read_text())
            self.assertEqual(result['completed'],1)
