import os
import tempfile
import unittest

from x_followers_parser.cli import read_input_file
from x_followers_parser.handles import looks_like_creds, parse_handles


def read(text, fmt="auto"):
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "in.txt")
        with open(path, "w") as f:
            f.write(text)
        return parse_handles(read_input_file(path, fmt))


class CommaLoginTests(unittest.TestCase):
    def test_comma_rows_with_email_are_creds(self):
        text = "alice1,Pass123word,a@x.com\nbob_2,Abc12345,b@y.org\n"
        self.assertTrue(looks_like_creds(text.splitlines()))
        self.assertEqual(read(text), ["alice1", "bob_2"])

    def test_password_is_never_read_as_handle(self):
        self.assertNotIn("Pass123word", read("alice1,Pass123word,a@x.com\n"))

    def test_mixed_comma_and_colon_rows(self):
        text = "alice1,Pw1,a@x.com\nbob_2:Fly5l77:mail\ncarol,Zz9,c@q.io:tok\n"
        self.assertEqual(read(text), ["alice1", "bob_2", "carol"])

    def test_plain_handle_list_unchanged(self):
        self.assertFalse(looks_like_creds(["elonmusk, NASA, XDevelopers"]))
        self.assertEqual(read("elonmusk, NASA, XDevelopers\n"),
                         ["elonmusk", "NASA", "XDevelopers"])

    def test_csv_export_unchanged(self):
        self.assertEqual(read("handle,followers_count\nelonmusk,100\nNASA,200\n"),
                         ["elonmusk", "NASA"])


if __name__ == "__main__":
    unittest.main()
