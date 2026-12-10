from typing import Any


class MgpIterable:
    def get(self) -> Any:
        pass

    def next(self) -> Any:
        pass


class Vertex:
    def is_valid(self) -> bool:  # type: ignore
        pass

    def underlying_graph_is_mutable(self) -> bool:  # type: ignore
        pass

    def iter_properties(self) -> MgpIterable:  # type: ignore
        pass

    def get_property(self, property_name: str) -> "Property":  # type: ignore
        pass

    def set_property(self, property_name: str, value: Any) -> "Property":  # type: ignore
        pass

    def get_id(self) -> "VertexId":  # type: ignore
        pass

    def label_at(self, index: int) -> "Label":  # type: ignore
        pass

    def labels_count(self) -> int:  # type: ignore
        pass

    def add_label(self, label: Any):
        pass

    def remove_label(self, label: Any):
        pass

    def iter_in_edges(self) -> MgpIterable:  # type: ignore
        pass

    def iter_out_edges(self) -> MgpIterable:  # type: ignore
        pass


class Edge:
    def is_valid(self) -> bool:  # type: ignore
        pass

    def underlying_graph_is_mutable(self) -> bool:  # type: ignore
        pass

    def iter_properties(self) -> MgpIterable:  # type: ignore
        pass

    def get_property(self, property_name: str) -> "Property":  # type: ignore
        pass

    def set_property(self, property_name: str, valuse: Any) -> "Property":  # type: ignore
        pass

    def get_type_name(self) -> str:  # type: ignore
        pass

    def get_id(self) -> "EdgeId":  # type: ignore
        pass

    def from_vertex(self) -> Vertex:  # type: ignore
        pass

    def to_vertex(self) -> Vertex:  # type: ignore
        pass


class Path:
    def is_valid(self) -> bool:  # type: ignore
        pass

    @staticmethod
    def make_with_start(vertex: Vertex) -> "Path":  # type: ignore
        pass


class Graph:
    def is_valid(self) -> bool:  # type: ignore
        pass


class CypherType:
    pass


class Message:
    def is_valid(self) -> bool:  # type: ignore
        pass

    def source_type(self) -> str:  # type: ignore
        pass

    def topic_name(self) -> str:  # type: ignore
        pass

    def key(self) -> bytes:  # type: ignore
        pass

    def timestamp(self) -> int:  # type: ignore
        pass

    def offset(self) -> int:  # type: ignore
        pass

    def payload(self) -> bytes:  # type: ignore
        pass


class Messages:
    def is_valid(self) -> bool:  # type: ignore
        pass

    def message_at(self, id: int) -> Message:  # type: ignore
        pass

    def total_messages(self) -> int:  # type: ignore
        pass


class UnknownError(Exception):
    pass


class UnableToAllocateError(Exception):
    pass


class InsufficientBufferError(Exception):
    pass


class OutOfRangeError(Exception):
    pass


class LogicErrorError(Exception):
    pass


class DeletedObjectError(Exception):
    pass


class InvalidArgumentError(Exception):
    pass


class KeyAlreadyExistsError(Exception):
    pass


class ImmutableObjectError(Exception):
    pass


class ValueConversionError(Exception):
    pass


class SerializationError(Exception):
    pass


class AuthorizationError(Exception):
    pass


def type_nullable(elem: Any):
    pass


def type_list(elem: Any):
    pass


def type_bool():
    pass


def type_string():
    pass


def type_int():
    pass


def type_float():
    pass


def type_number():
    pass


def type_map():
    pass


def type_node():
    pass


def type_relationship():
    pass


def type_path():
    pass


def type_date():
    pass


def type_local_time():
    pass


def type_local_date_time():
    pass


def type_duration():
    pass


def type_zoned_date_time():
    pass


def type_point_2d():
    pass


def type_point_3d():
    pass


def type_enum():
    pass


def type_any():
    pass


class Proc:
    def add_arg(self, name: str, cypher_type: Any):
        """No-op stub; Memgraph provides the real implementation at runtime."""

    def add_opt_arg(self, name: str, cypher_type: Any, default: Any):
        """No-op stub; Memgraph provides the real implementation at runtime."""

    def add_result(self, name: str, cypher_type: Any):
        """No-op stub; Memgraph provides the real implementation at runtime."""

    def add_deprecated_result(self, name: str, cypher_type: Any):
        """No-op stub; Memgraph provides the real implementation at runtime."""


class Func:
    def add_arg(self, name: str, cypher_type: Any):
        """No-op stub; Memgraph provides the real implementation at runtime."""

    def add_opt_arg(self, name: str, cypher_type: Any, default: Any):
        """No-op stub; Memgraph provides the real implementation at runtime."""


class Module:
    def add_read_procedure(self, wrapper) -> Proc:  # type: ignore
        """Stub; Memgraph provides the real implementation at runtime."""
        return Proc()

    def add_write_procedure(self, wrapper) -> Proc:  # type: ignore
        """Stub; Memgraph provides the real implementation at runtime."""
        return Proc()

    def add_batch_read_procedure(self, wrapper, initializer, cleanup) -> Proc:  # type: ignore
        """Stub; Memgraph provides the real implementation at runtime."""
        return Proc()

    def add_batch_write_procedure(self, wrapper, initializer, cleanup) -> Proc:  # type: ignore
        """Stub; Memgraph provides the real implementation at runtime."""
        return Proc()

    def add_function(self, wrapper) -> Func:  # type: ignore
        """Stub; Memgraph provides the real implementation at runtime."""
        return Func()


class Utils:
    @staticmethod
    def is_enterprise_valid() -> bool:
        """Stub; Memgraph provides the real implementation at runtime."""
        return False


class Logger:
    def info(self, out: str):
        """No-op stub; Memgraph provides the real implementation at runtime."""

    def warning(self, out: str):
        """No-op stub; Memgraph provides the real implementation at runtime."""

    def critical(self, out: str):
        """No-op stub; Memgraph provides the real implementation at runtime."""

    def error(self, out: str):
        """No-op stub; Memgraph provides the real implementation at runtime."""

    def trace(self, out: str):
        """No-op stub; Memgraph provides the real implementation at runtime."""

    def debug(self, out: str):
        """No-op stub; Memgraph provides the real implementation at runtime."""


_LOGGER = Logger()


class _MODULE:
    @staticmethod
    def add_read_procedure(wrapper):
        pass

    @staticmethod
    def add_write_procedure(wrapper):
        pass

    @staticmethod
    def add_transformation(wrapper):
        pass

    @staticmethod
    def add_function(wrapper):
        pass


class SOURCE_TYPE_KAFKA:
    pass


class SOURCE_TYPE_PULSAR:
    pass
