"""Exercise secret detection using generated, explicitly synthetic data only."""
import unittest

from scripts import release_check


class SecretScanTests(unittest.TestCase):
    def test_private_files_are_rejected_but_examples_are_allowed(self):
        for path in ('.env', 'frontend/.env.local', 'private/credentials.json', 'frontend/.e2e-fixture.json', 'tls/server.key'):
            self.assertTrue(release_check.is_private_file(path), path)
        for path in ('.env.example', '.env.compose.example', 'frontend/.env.example', 'README.md'):
            self.assertFalse(release_check.is_private_file(path), path)

    def test_url_password_is_checked_even_without_the_full_dsn(self):
        known = release_check.credential_values({'DATABASE_URL': 'postgresql://user:SYNTHETIC%40not-real-123@localhost/example'})
        self.assertIn(b'SYNTHETIC@not-real-123', known)
        self.assertIn('actual_local_private_value', release_check.detect(b'password=SYNTHETIC@not-real-123', known))

    def test_token_pattern_detects_generated_synthetic_token(self):
        token = ('gh' + 'p_' + 'A' * 36).encode()
        self.assertIn('github_token', release_check.detect(token, set()))

    def test_private_key_header_detected_without_embedding_a_key(self):
        header = ('-----BEGIN ' + 'PRIVATE KEY-----').encode()
        self.assertIn('private_key', release_check.detect(header, set()))

    def test_safe_public_url_and_non_secret_settings_are_not_credentials(self):
        self.assertEqual(release_check.credential_values({'PUBLIC_BASE_URL': 'http://localhost:5181', 'POSTGRES_USER': 'booktrade'}), set())
        self.assertEqual(release_check.detect(b'FLASH_SALE_DEMO_MODE=false', set()), [])

    def test_secret_report_only_contains_kind_not_credential(self):
        value = b'SYNTHETIC-not-a-real-private-value'
        result = release_check.detect(b'prefix ' + value, {value})
        self.assertEqual(result, ['actual_local_private_value'])
        self.assertNotIn(value.decode(), repr(result))


if __name__ == '__main__':
    unittest.main()
