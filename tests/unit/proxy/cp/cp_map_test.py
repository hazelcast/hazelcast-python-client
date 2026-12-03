import unittest

import pytest
from mock import MagicMock

from hazelcast.proxy.cp.cp_map import CPMap


@pytest.mark.enterprise
class CPMapInvalidInputTest(unittest.TestCase):
    def setUp(self):
        self.cp_map = CPMap(MagicMock(), None, None, None, None)

    def test_get(self):
        self._check_error("get", None)

    def test_put_key_none(self):
        self._check_error("put", None, "value")

    def test_put_value_none(self):
        self._check_error("put", "key", None)

    def test_put_if_absent_key_none(self):
        self._check_error("put_if_absent", None, "value")

    def test_put_if_absent_value_none(self):
        self._check_error("put_if_absent", "key", None)

    def test_set_key_none(self):
        self._check_error("set", None, "value")

    def test_set_value_none(self):
        self._check_error("set", "key", None)

    def test_remove(self):
        self._check_error("remove", None)

    def test_delete(self):
        self._check_error("delete", None)

    def test_compare_and_set_key_none(self):
        self._check_error("compare_and_set", None, "expected", "new")

    def test_compare_and_set_expected_none(self):
        self._check_error("compare_and_set", "key", None, "new")

    def test_compare_and_set_new_none(self):
        self._check_error("compare_and_set", "key", "expected", None)

    def _check_error(self, method_name, *args):
        fn = getattr(self.cp_map, method_name)
        self.assertTrue(callable(fn))
        with self.assertRaises(AssertionError):
            fn(*args)
