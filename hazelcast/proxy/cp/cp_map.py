import typing

from hazelcast.future import Future
from hazelcast.protocol.codec import (
    cp_map_get_codec,
    cp_map_put_codec,
    cp_map_put_if_absent_codec,
    cp_map_set_codec,
    cp_map_remove_codec,
    cp_map_delete_codec,
    cp_map_compare_and_set_codec,
)
from hazelcast.proxy.cp import BaseCPProxy
from hazelcast.types import ElementType, KeyType
from hazelcast.serialization.compact import SchemaNotReplicatedError
from hazelcast.util import check_not_none


class CPMap(BaseCPProxy["BlockingCPMap"], typing.Generic[KeyType, ElementType]):
    """A distributed, strongly-consistent key/value map.

    The CP Map is part of the Hazelcast CP Subsystem and is backed by the Raft
    consensus algorithm, so it provides linearizability (strong consistency)
    during crash failures and network partitions. It is CP with respect to the
    CAP principle: if a network partition occurs, it remains available on at
    most one side of the partition.

    Both keys and values must be non-``None``; passing ``None`` as a key or a
    value raises an ``AssertionError`` on the client side.
    """

    def set(self, key: KeyType, value: ElementType) -> Future[None]:
        """Sets the given value for the given key.

        Args:
            key: The key.
            value: The value to be associated with the key.
        """
        check_not_none(key, "Key cannot be None")
        check_not_none(value, "Value cannot be None")
        try:
            key_data = self._to_data(key)
            value_data = self._to_data(value)
        except SchemaNotReplicatedError as e:
            return self._send_schema_and_retry(e, self.set, key, value)

        request = cp_map_set_codec.encode_request(
            self._group_id, self._object_name, key_data, value_data
        )
        return self._invoke(request)

    def get(self, key: KeyType) -> Future[typing.Optional[ElementType]]:
        """Gets the value associated with the given key.

        Args:
            key: The key.

        Returns:
            The value associated with the key, or ``None`` if there is no such
            mapping.
        """
        check_not_none(key, "Key cannot be None")
        try:
            key_data = self._to_data(key)
        except SchemaNotReplicatedError as e:
            return self._send_schema_and_retry(e, self.get, key)

        codec = cp_map_get_codec
        request = codec.encode_request(self._group_id, self._object_name, key_data)

        def handler(response):
            return self._to_object(codec.decode_response(response))

        return self._invoke(request, handler)

    def put(self, key: KeyType, value: ElementType) -> Future[typing.Optional[ElementType]]:
        """Associates the given value with the given key and returns the old
        value.

        Args:
            key: The key.
            value: The value to be associated with the key.

        Returns:
            The value previously associated with the key, or ``None`` if there
            was no mapping for the key.
        """
        check_not_none(key, "Key cannot be None")
        check_not_none(value, "Value cannot be None")
        try:
            key_data = self._to_data(key)
            value_data = self._to_data(value)
        except SchemaNotReplicatedError as e:
            return self._send_schema_and_retry(e, self.put, key, value)

        codec = cp_map_put_codec
        request = codec.encode_request(self._group_id, self._object_name, key_data, value_data)

        def handler(response):
            return self._to_object(codec.decode_response(response))

        return self._invoke(request, handler)

    def put_if_absent(
        self, key: KeyType, value: ElementType
    ) -> Future[typing.Optional[ElementType]]:
        """Associates the given value with the given key if it isn't already present and returns the old
        value.

        Args:
            key: The key.
            value: The value to be associated with the key.

        Returns:
            The value previously associated with the key, or ``None`` if there
            was no mapping for the key.
        """
        check_not_none(key, "Key cannot be None")
        check_not_none(value, "Value cannot be None")
        try:
            key_data = self._to_data(key)
            value_data = self._to_data(value)
        except SchemaNotReplicatedError as e:
            return self._send_schema_and_retry(e, self.put_if_absent, key, value)

        codec = cp_map_put_if_absent_codec
        request = codec.encode_request(self._group_id, self._object_name, key_data, value_data)

        def handler(response):
            return self._to_object(codec.decode_response(response))

        return self._invoke(request, handler)

    def remove(self, key: KeyType) -> Future[typing.Optional[ElementType]]:
        """Removes the mapping for the given key and returns the removed value.

        Args:
            key: The key.

        Returns:
            The value that was associated with the key, or ``None`` if there
            was no mapping for the key.
        """
        check_not_none(key, "Key cannot be None")
        try:
            key_data = self._to_data(key)
        except SchemaNotReplicatedError as e:
            return self._send_schema_and_retry(e, self.remove, key)

        codec = cp_map_remove_codec
        request = codec.encode_request(self._group_id, self._object_name, key_data)

        def handler(response):
            return self._to_object(codec.decode_response(response))

        return self._invoke(request, handler)

    def delete(self, key: KeyType) -> Future[None]:
        """Removes the mapping for the given key.

        Args:
            key: The key.
        """
        check_not_none(key, "Key cannot be None")
        try:
            key_data = self._to_data(key)
        except SchemaNotReplicatedError as e:
            return self._send_schema_and_retry(e, self.delete, key)

        codec = cp_map_delete_codec
        request = codec.encode_request(self._group_id, self._object_name, key_data)
        return self._invoke(request)

    def compare_and_set(
        self, key: KeyType, expect: ElementType, update: ElementType
    ) -> Future[bool]:
        """Atomically sets the value for the given key to ``update`` only if the
        current value is equal to ``expect``.

        Args:
            key: The key.
            expect: The expected current value.
            update: The new value.

        Returns:
            ``True`` if the value was changed, ``False`` otherwise.
        """
        check_not_none(key, "Key cannot be None")
        check_not_none(expect, "Expected value cannot be None")
        check_not_none(update, "New value cannot be None")
        try:
            key_data = self._to_data(key)
            expected_data = self._to_data(expect)
            new_data = self._to_data(update)
        except SchemaNotReplicatedError as e:
            return self._send_schema_and_retry(e, self.compare_and_set, key, expect, update)

        codec = cp_map_compare_and_set_codec
        request = codec.encode_request(
            self._group_id, self._object_name, key_data, expected_data, new_data
        )
        return self._invoke(request, codec.decode_response)

    def blocking(self) -> "BlockingCPMap[KeyType, ElementType]":
        return BlockingCPMap(self)


class BlockingCPMap(CPMap[KeyType, ElementType]):
    __slots__ = ("_wrapped",)

    def __init__(self, wrapped: CPMap[KeyType, ElementType]):
        self._wrapped = wrapped

    def set(  # type: ignore[override]
        self,
        key: KeyType,
        value: ElementType,
    ) -> None:
        return self._wrapped.set(key, value).result()

    def get(  # type: ignore[override]
        self,
        key: KeyType,
    ) -> ElementType | None:
        return self._wrapped.get(key).result()

    def put(  # type: ignore[override]
        self,
        key: KeyType,
        value: ElementType,
    ) -> ElementType | None:
        return self._wrapped.put(key, value).result()

    def put_if_absent(  # type: ignore[override]
        self,
        key: KeyType,
        value: ElementType,
    ) -> ElementType | None:
        return self._wrapped.put_if_absent(key, value).result()

    def remove(  # type: ignore[override]
        self,
        key: KeyType,
    ) -> typing.Optional[ElementType]:
        return self._wrapped.remove(key).result()

    def delete(  # type: ignore[override]
        self,
        key: KeyType,
    ) -> None:
        return self._wrapped.delete(key).result()

    def compare_and_set(  # type: ignore[override]
        self,
        key: KeyType,
        expect: ElementType,
        update: ElementType,
    ) -> bool:
        return self._wrapped.compare_and_set(key, expect, update).result()

    def destroy(  # type: ignore[override]
        self,
    ) -> None:
        return self._wrapped.destroy().result()

    def blocking(self) -> "BlockingCPMap[KeyType, ElementType]":
        return self

    def __repr__(self) -> str:
        return self._wrapped.__repr__()
