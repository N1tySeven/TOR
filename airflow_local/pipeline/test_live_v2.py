import tempfile
import unittest
from pathlib import Path

class LiveScopeTests(unittest.TestCase):
    def test_selection_limit_is_stable_and_overflow_is_deferred(self):
        from live_v2_runner import select_items
        selected,deferred=select_items({'b':{'id':'b'}}, {'a':{'id':'a'},'b':{'id':'b'},'c':{'id':'c'}},2)
        self.assertEqual(set(selected),{'a','b'})
        self.assertEqual(set(deferred),{'c'})

    def test_live_dbd_has_no_fixture_context(self):
        from live_v2_runner import collection_mode
        self.assertEqual(collection_mode(),'live')

    def test_plan_is_frozen_across_restarts(self):
        from live_v2_runner import freeze_scope
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'scope.json'
            freeze_scope(path,{'target':1000})
            with self.assertRaises(ValueError):freeze_scope(path,{'target':999})
