# SPDX-License-Identifier: Apache-2.0
"""Accept header negotiation of app.py. No server or data needed: python test_accept.py"""

import unittest

import pyarrow as pa

from app import ARROW_STREAM as ARROW
from app import respond, wants_arrow

JSON = "application/json"
CASES = [
    (None, False),
    (JSON, False),
    (ARROW, True),
    (f"{ARROW};q=0", False),
    (f"{ARROW};q=0.000, {JSON};q=0", False),
    (f"{JSON};q=0.5, {ARROW}", True),
    (f"{JSON}, {ARROW};q=0.5", False),
    (f"{JSON};q=0.5, {ARROW};q=0.5", True),  # a tie goes to the type named in full
    ("*/*", False),
    ("application/*", False),
    (f"{JSON};q=0, */*", True),
    (f"{JSON};q=0, application/*", True),
    (f"{JSON};q=0, application/*;q=0, */*", False),
    (f"APPLICATION/VND.APACHE.ARROW.STREAM;Q=1.000, {JSON};q=0.9", True),
    # Malformed q values count as 0.
    (f"{ARROW};q=2, {JSON}", False),
    (f"{ARROW};q=nan", False),
    (f"{ARROW}; q = 0", False),
    (f"{ARROW};q=0.1234", False),
    (f"{ARROW};q=", False),
    (f"{ARROW};q=high", False),
    # A type listed twice keeps its highest q value, in either order.
    (f"{ARROW}, {ARROW};q=0", True),
    (f"{ARROW};q=0, {ARROW}", True),
]


class Table:
    def toArrow(self):
        return pa.table({"n": [1]})


class AcceptTest(unittest.TestCase):
    def test_wants_arrow(self):
        for accept, expected in CASES:
            with self.subTest(accept=accept):
                self.assertIs(wants_arrow(accept), expected)

    def test_repeated_header_is_one_list(self):
        self.assertEqual(respond(Table(), [f"{JSON};q=0", ARROW]).media_type, ARROW)
        self.assertEqual(respond(Table(), [JSON, f"{ARROW};q=0.5"]).media_type, JSON)


if __name__ == "__main__":
    unittest.main()
