import pytest

from tests.integration.asyncio.base import CPTestCase


@pytest.mark.enterprise
class CPMapTest(CPTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.map = await self.client.cp_subsystem.get_map("cpmap")

    async def test_get_missing_key_returns_none(self):
        self.assertIsNone(await self.map.get("get-key"))

    async def test_set_and_get(self):
        await self.map.set("set-key", "value")
        self.assertEqual("value", await self.map.get("set-key"))

    async def test_put_returns_old_value(self):
        self.assertIsNone(await self.map.put("put-key", "value1"))
        self.assertEqual("value1", await self.map.get("put-key"))
        self.assertEqual("value1", await self.map.put("put-key", "value2"))
        self.assertEqual("value2", await self.map.get("put-key"))

    async def test_put_if_absent_absent_key(self):
        self.assertIsNone(await self.map.put_if_absent("absent", "value1"))
        self.assertEqual("value1", await self.map.get("absent"))

    async def test_put_if_absent_present_key(self):
        await self.map.set("present", "old-value")
        self.assertEqual("old-value", await self.map.put_if_absent("present", "new-value"))
        self.assertEqual("old-value", await self.map.get("present"))

    async def test_remove(self):
        self.assertIsNone(await self.map.remove("remove-key"))
        await self.map.set("remove-key", "value")
        self.assertEqual("value", await self.map.remove("remove-key"))
        self.assertIsNone(await self.map.get("remove-key"))

    async def test_delete(self):
        await self.map.set("delete-key", "value")
        await self.map.delete("delete-key")
        self.assertIsNone(await self.map.get("delete-key"))

    async def test_compare_and_set_absent_key(self):
        self.assertFalse(await self.map.compare_and_set("cas-absent-key", "expected", "new"))

    async def test_compare_and_set(self):
        await self.map.set("cas-key", "foo")
        self.assertTrue(await self.map.compare_and_set("cas-key", "foo", "bar"))
        self.assertEqual("bar", await self.map.get("cas-key"))
        self.assertFalse(await self.map.compare_and_set("cas-key", "expected", "baz"))
        self.assertEqual("bar", await self.map.get("cas-key"))

    async def test_in_another_group(self):
        another_map = await self.client.cp_subsystem.get_map("cpmap@mygroup")
        try:
            await another_map.set("key", "value")
            self.assertEqual("value", await another_map.get("key"))
            self.assertIsNone(await self.map.get("key"))
        finally:
            await another_map.destroy()
