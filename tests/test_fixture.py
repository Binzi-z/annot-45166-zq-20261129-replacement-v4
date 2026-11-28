import json
from pathlib import Path
import unittest


class PublicInputTests(unittest.TestCase):
    def test_fixture_schema(self):
        sample = json.loads(Path("fixture.json").read_text(encoding="utf-8"))
        self.assertTrue(Path("task/PROMPT.txt").read_bytes())
        self.assertEqual(len(sample['requests']), 3)
        self.assertEqual(len(sample['generations']), 3)
        self.assertEqual(len(sample['returns']), 3)
        self.assertEqual(sample['window'], 3)
        self.assertEqual(len(sample['bindings']), 3)
