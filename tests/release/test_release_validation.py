"""Release checks intentionally use unittest and do not load service fixtures."""
from pathlib import Path
import unittest
from unittest.mock import patch

from scripts import validate_release


class ReleaseValidationTests(unittest.TestCase):
    def test_local_link_extraction_includes_images_and_strips_fragments(self):
        self.assertEqual(validate_release.local_links(
            '[guide](docs/a.md#start) ![home](docs/home.jpg) [api](https://example.org/api) [toc](#start)'),
            ['docs/a.md', 'docs/home.jpg'])

    def test_local_link_extraction_decodes_paths_and_deduplicates(self):
        self.assertEqual(validate_release.local_links('[a](docs/a%20b.md) [b](docs/a%20b.md#x)'),
                         ['docs/a b.md'])

    def test_protocol_relative_external_image_is_not_a_local_path(self):
        self.assertEqual(validate_release.local_links('![badge](//example.org/badge.svg)'), [])

    def test_repository_release_contracts_pass(self):
        report = validate_release.validate()
        self.assertTrue(report['passed'], report['errors'])
        self.assertGreaterEqual(report['screenshots'], 4)

    def test_missing_readme_target_is_detected(self):
        original = Path.read_text
        def read(path, *args, **kwargs):
            value = original(path, *args, **kwargs)
            return value + '\n[missing](docs/does-not-exist-release.md)\n' if path.name == 'README.md' else value
        with patch.object(Path, 'read_text', read):
            report = validate_release.validate()
        self.assertFalse(report['passed'])
        self.assertTrue(any('does-not-exist-release.md' in error for error in report['errors']))

    def test_enabled_demo_flag_is_detected_without_modifying_the_example(self):
        original = validate_release.dotenv_values
        def values(path):
            result = dict(original(path))
            if Path(path).name == '.env.example':
                result['FLASH_SALE_DEMO_MODE'] = 'true'
            return result
        with patch.object(validate_release, 'dotenv_values', values):
            report = validate_release.validate()
        self.assertFalse(report['passed'])
        self.assertIn('.env.example: FLASH_SALE_DEMO_MODE must default to false', report['errors'])


if __name__ == '__main__':
    unittest.main()
