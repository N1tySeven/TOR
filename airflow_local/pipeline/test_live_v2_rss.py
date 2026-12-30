import json
import tempfile
import unittest
import os
import subprocess
import sys
from pathlib import Path
from live_v2_runner import rss_live

class RssLivePathTests(unittest.TestCase):
    def test_quarantine_invalid_item_and_resume_other_item(self):
        if os.environ.get('LIVE_RSS_TEST_CHILD')!='1':
            result=subprocess.run([sys.executable,'-m','unittest',
                'test_live_v2_rss.RssLivePathTests.test_quarantine_invalid_item_and_resume_other_item'],
                env={**os.environ,'LIVE_RSS_TEST_CHILD':'1'},capture_output=True,text=True)
            self.assertEqual(result.returncode,0,result.stdout+result.stderr)
            return
        from rss_pipeline.run import Fixtures
        class Mixed(Fixtures):
            feeds=0
            downloads=0
            def feed(self,q):
                self.feeds+=1
                return (b'<rss><channel><countbyday>2</countbyday>'
                    b'<item><guid>bad</guid><title>Bad</title><description>69999999992 bad</description>'
                    b'<link>http://process.gprocurement.go.th/demo</link></item>'
                    b'<item><guid>good</guid><title>Good</title><description>69999999991 good</description>'
                    b'<link>https://process.gprocurement.go.th/demo</link></item></channel></rss>')
            def get(self,url):
                self.downloads+=1
                return super().get(url)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source=Mixed()
            for _ in range(2):
                rss_live(root,{'departments':['0030']},'2026-10-29',1,source)
            state=json.loads((root/'rss'/'collection-checkpoint.json').read_text())
            result=json.loads((root/'rss'/'live-result.json').read_text())
            entries=[item for group in state['quarantine'].values() for item in group]
            self.assertEqual(len(entries),1)
            self.assertEqual(entries[0]['item']['project_id'],'69999999992')
            self.assertEqual(entries[0]['reason'],'invalid link')
            self.assertEqual(len(state['completed']),1)
            self.assertEqual(result['quarantined'],1)
            self.assertEqual(len(result['coverage_gaps']),1)
            self.assertEqual(source.feeds,1)
            self.assertEqual(source.downloads,1)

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
