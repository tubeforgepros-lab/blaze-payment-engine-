import os, unittest
from unittest.mock import patch
from injector.config import Config, _clean_secret

class CleanSecretTests(unittest.TestCase):
    def test_removes_paste_whitespace_and_quotes(self):
        self.assertEqual(_clean_secret('  "abc def\nghi\tjkl" '), "abcdefghijkl")
    def test_clean_value_unchanged(self):
        self.assertEqual(_clean_secret("abc.def-ghi_jkl"), "abc.def-ghi_jkl")
    def test_env_key_with_line_wraps_is_repaired(self):
        with patch.dict(os.environ, {"STRADDLE_API_KEY": "aaa bbb\nccc"}, clear=False):
            self.assertEqual(Config.from_env().straddle_api_key, "aaabbbccc")

if __name__ == "__main__":
    unittest.main()
