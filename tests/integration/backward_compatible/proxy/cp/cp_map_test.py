import pytest

from tests.integration.backward_compatible.proxy.cp import CPTestCase


@pytest.mark.enterprise
class CPMapTest(CPTestCase):
    def setUp(self):
        self.map = self.client.cp_subsystem.get_map("cpmap").blocking()

    def test_get_missing_key_returns_none(self):
        self.assertIsNone(self.map.get("get-key"))

    def test_set_and_get(self):
        self.map.set("set-key", "value")
        self.assertEqual("value", self.map.get("set-key"))

    def test_put_returns_old_value(self):
        self.assertIsNone(self.map.put("put-key", "value1"))
        self.assertEqual("value1", self.map.get("put-key"))
        self.assertEqual("value1", self.map.put("put-key", "value2"))
        self.assertEqual("value2", self.map.get("put-key"))

    def test_put_if_absent_absent_key(self):
        self.assertIsNone(self.map.put_if_absent("absent", "value1"))
        self.assertEqual("value1", self.map.get("absent"))

    def test_put_if_absent_present_key(self):
        self.map.set("present", "old-value")
        self.assertEqual("old-value", self.map.put_if_absent("present", "new-value"))
        self.assertEqual("old-value", self.map.get("present"))

    def test_remove(self):
        self.assertIsNone(self.map.remove("remove-key"))
        self.map.set("remove-key", "value")
        self.assertEqual("value", self.map.remove("remove-key"))
        self.assertIsNone(self.map.get("remove-key"))

    def test_delete(self):
        self.map.set("delete-key", "value")
        self.map.delete("delete-key")
        self.assertIsNone(self.map.get("delete-key"))

    def test_compare_and_set_absent_key(self):
        self.assertFalse(self.map.compare_and_set("cas-absent-key", "expected", "new"))

    def test_compare_and_set(self):
        self.map.set("cas-key", "foo")
        self.assertTrue(self.map.compare_and_set("cas-key", "foo", "bar"))
        self.assertEqual("bar", self.map.get("cas-key"))
        self.assertFalse(self.map.compare_and_set("cas-key", "expected", "baz"))
        self.assertEqual("bar", self.map.get("cas-key"))

    def test_in_another_group(self):
        another_map = self.client.cp_subsystem.get_map("cpmap@mygroup").blocking()
        try:
            another_map.set("key", "value")
            self.assertEqual("value", another_map.get("key"))
            self.assertIsNone(self.map.get("key"))
        finally:
            another_map.destroy()
