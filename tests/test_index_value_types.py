"""Field values keep their type in the search index (doc_data.value).

DID-matlab stores a number as a number and searches for it with a numeric
comparison (``doc_data.value = 1``). In SQLite the text ``'1'`` does not equal
the number ``1``, so if DID-python stores numbers as text, DID-matlab cannot
find by number in a database DID-python wrote. These tests check the stored
types, run the SQL DID-matlab would run, and check that DID-python's own
searches still read rows stored the old way (as text).
"""

import os
import tempfile
import unittest
import uuid

from did.document import Document
from did.implementations.sqlitedb import SQLiteDB, _index_value
from did.query import Query


def _doc(element):
    return Document(
        {
            "base": {
                "id": uuid.uuid4().hex,
                "session_id": "s1",
                "name": "",
                "datestamp": "2026-12-16T00:00:00.000Z",
            },
            "document_class": {"class_name": "element", "superclasses": []},
            "element": element,
        }
    )


class TestIndexValue(unittest.TestCase):
    def test_types(self):
        self.assertEqual(_index_value(None), "")
        self.assertEqual(_index_value("tp"), "tp")
        self.assertIs(type(_index_value(1)), int)
        self.assertIs(type(_index_value(2.5)), float)
        # a boolean is a MATLAB logical: 1 or 0, never 'True'
        self.assertEqual(_index_value(True), 1)
        self.assertIs(type(_index_value(True)), int)
        self.assertEqual(_index_value(False), 0)

    def test_values_sqlite_cannot_hold_stay_text(self):
        self.assertEqual(_index_value(float("nan")), "nan")
        self.assertEqual(_index_value(float("inf")), "inf")
        self.assertEqual(_index_value(2**70), str(2**70))


class TestStoredTypes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmpdir = tempfile.TemporaryDirectory()
        cls.db = SQLiteDB(os.path.join(cls.tmpdir.name, "types.sqlite"))
        cls.db.add_branch("a")
        cls.one = _doc({"name": "tp", "reference": 1, "gain": 2.5, "direct": True})
        cls.two = _doc({"name": "tp", "reference": 2, "gain": 0.5, "direct": False})
        cls.db.add_docs([cls.one, cls.two], branch_id="a", validate=False)

    @classmethod
    def tearDownClass(cls):
        cls.db._close_db()
        cls.tmpdir.cleanup()

    def matlab_style(self, field, comparison):
        """Ids found by the comparison DID-matlab writes: no CAST, no quotes."""
        rows = self.db.do_run_sql_query(
            "SELECT docs.doc_id FROM docs, doc_data, fields "
            "WHERE docs.doc_idx = doc_data.doc_idx "
            "AND fields.field_idx = doc_data.field_idx "
            f"AND fields.field_name = '{field}' AND doc_data.value {comparison}"
        )
        return sorted(r["doc_id"] if isinstance(r, dict) else r[0] for r in rows)

    def stored_type(self, field):
        rows = self.db.do_run_sql_query(
            "SELECT DISTINCT typeof(doc_data.value) AS t FROM doc_data, fields "
            "WHERE fields.field_idx = doc_data.field_idx "
            f"AND fields.field_name = '{field}'"
        )
        return sorted(r["t"] if isinstance(r, dict) else r[0] for r in rows)

    def test_stored_types(self):
        self.assertEqual(self.stored_type("element.name"), ["text"])
        self.assertEqual(self.stored_type("element.reference"), ["integer"])
        self.assertEqual(self.stored_type("element.gain"), ["real"])
        self.assertEqual(self.stored_type("element.direct"), ["integer"])

    def test_matlab_numeric_comparison_finds_the_document(self):
        self.assertEqual(self.matlab_style("element.reference", "= 1"), [self.one.id()])
        self.assertEqual(self.matlab_style("element.gain", "< 1"), [self.two.id()])
        self.assertEqual(self.matlab_style("element.direct", "= 1"), [self.one.id()])

    def test_python_searches(self):
        def search(*args):
            return sorted(self.db.search(Query(*args), "a"))

        self.assertEqual(
            search("element.reference", "exact_number", 1), [self.one.id()]
        )
        self.assertEqual(search("element.gain", "greaterthan", 1), [self.one.id()])
        self.assertEqual(
            search("element.name", "exact_string", "tp"),
            sorted([self.one.id(), self.two.id()]),
        )

    def test_python_still_reads_numbers_stored_as_text(self):
        """A database written before this change holds '1', not 1."""
        self.db.do_run_sql_query(
            "UPDATE doc_data SET value = CAST(value AS TEXT) WHERE field_idx IN "
            "(SELECT field_idx FROM fields WHERE field_name = 'element.reference')"
        )
        try:
            self.assertEqual(self.stored_type("element.reference"), ["text"])
            found = sorted(
                self.db.search(Query("element.reference", "exact_number", 1), "a")
            )
            self.assertEqual(found, [self.one.id()])
        finally:
            self.db.do_run_sql_query(
                "UPDATE doc_data SET value = CAST(value AS INTEGER) WHERE field_idx IN "
                "(SELECT field_idx FROM fields WHERE field_name = 'element.reference')"
            )


if __name__ == "__main__":
    unittest.main()
