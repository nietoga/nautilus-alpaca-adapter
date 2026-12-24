from unittest import TestCase

from scripts.check_release import release_notes


class Release(TestCase):
    def test_current_notes_only(self):
        self.assertEqual(
            release_notes(
                "0.2.1", "v0.2.1", "# Changes\n## 0.2.1\nFixed\n## 0.2.0\nPrevious"
            ),
            "Fixed\n",
        )

    def test_fail_closed(self):
        for version, tag, notes in [
            ("1.2.3", "v1.2.4", "## 1.2.3\nChanges"),
            ("1.2.3", "v1.2.3", "## 1.2.2\nChanges"),
            ("1.2.3", "v1.2.3", "## 1.2.3\n"),
            ("1.2.3", "v1.2.3", "## 1.2.3\nOne\n## 1.2.3\nTwo"),
            ("01.2.3", "v01.2.3", "## 01.2.3\nChanges"),
        ]:
            with self.subTest(tag=tag, notes=notes), self.assertRaises(ValueError):
                release_notes(version, tag, notes)
