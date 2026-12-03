import pickle
from copy import copy, deepcopy
from enum import StrEnum
from typing import Annotated, Any, Generic, NewType, TypeVar, cast
from uuid import UUID

import pytest

from iceaxe.__tests__.helpers import pyright_raises
from iceaxe.base import (
    DBModelMetaclass,
    SharedFieldsSet,
    TableBase,
)
from iceaxe.field import DBFieldInfo, Field
from iceaxe.schemas.db_memory_serializer import DatabaseMemorySerializer


class _AnnotatedDummy:
    def __get_pydantic_core_schema__(self, source_type, handler):
        return handler(source_type)


AnnotatedPayload = Annotated[dict[str, Any] | None, _AnnotatedDummy()]


def test_autodetect():
    class WillAutodetect(TableBase):
        pass

    assert WillAutodetect in DBModelMetaclass.get_registry()


def test_not_autodetect():
    class WillNotAutodetect(TableBase, autodetect=False):
        pass

    assert WillNotAutodetect not in DBModelMetaclass.get_registry()


def test_not_autodetect_generic(clear_registry):
    T = TypeVar("T")

    class GenericSuperclass(TableBase, Generic[T], autodetect=False):
        value: T

    class WillAutodetect(GenericSuperclass[int]):
        pass

    assert DBModelMetaclass.get_registry() == [WillAutodetect]


def test_generic_concrete_subclass_preserves_bound_annotations(clear_registry):
    T = TypeVar("T", bound=StrEnum)

    class MyEnum(StrEnum):
        A = "A"

    class GenericBase(TableBase, Generic[T], autodetect=False):
        typed_value: T
        user_id: UUID

    class Concrete(GenericBase[MyEnum], TableBase):
        pass

    assert {
        key: info.annotation for key, info in Concrete.get_client_fields().items()
    } == {
        "typed_value": MyEnum,
        "user_id": UUID,
    }
    assert list(DatabaseMemorySerializer().delegate([Concrete]))


def test_model_fields():
    class User(TableBase):
        id: int
        name: str

    # Check the main fields
    assert isinstance(User.model_fields["id"], DBFieldInfo)
    assert User.model_fields["id"].annotation == int  # noqa: E721
    assert User.model_fields["id"].is_required() is True

    assert isinstance(User.model_fields["name"], DBFieldInfo)
    assert User.model_fields["name"].annotation == str  # noqa: E721
    assert User.model_fields["name"].is_required() is True

    # Change tracking is stored outside the pydantic schema
    assert set(User.model_fields) == {"id", "name"}
    assert "modified_attrs" not in User(id=1, name="a").model_dump()


class TrackedUser(TableBase, autodetect=False):
    id: int
    name: str


def test_modified_tracking_is_lazy_and_survives_copies():
    # Defined at module level so pickle can import it.
    user = TrackedUser(id=1, name="a")
    assert not hasattr(user, "_iceaxe_modified_attrs")
    assert not hasattr(user, "_iceaxe_modified_callbacks")
    assert user.get_modified_attributes() == {}

    user.name = "b"
    assert user.get_modified_attributes() == {"name": "b"}
    assert not hasattr(user, "_iceaxe_modified_callbacks")

    for copied in (
        copy(user),
        user.model_copy(),
        deepcopy(user),
        pickle.loads(pickle.dumps(user)),
    ):
        assert copied == user
        assert copied.get_modified_attributes() == {"name": "b"}
        assert copied.modified_attrs is not user.modified_attrs

    calls = []
    user.register_modified_callback(calls.append)
    user.id = 2
    assert calls == [user]

    user.clear_modified_attributes()
    assert user.get_modified_attributes() == {}


def with_shared_fields_set(user: TrackedUser) -> SharedFieldsSet:
    shared = SharedFieldsSet(user.__pydantic_fields_set__)
    object.__setattr__(user, "__pydantic_fields_set__", shared)
    return shared


def test_shared_fields_set_refuses_mutation():
    shared = SharedFieldsSet({"id"})
    for mutate in (
        lambda: shared.add("name"),
        lambda: shared.update({"name"}),
        lambda: shared.discard("id"),
        lambda: shared.remove("id"),
        lambda: shared.pop(),
        lambda: shared.clear(),
        lambda: shared.difference_update({"id"}),
        lambda: shared.intersection_update(set()),
        lambda: shared.symmetric_difference_update({"name"}),
    ):
        with pytest.raises(TypeError, match="shared"):
            mutate()
    with pytest.raises(TypeError, match="shared"):
        shared |= {"name"}
    assert shared == {"id"}
    assert shared | {"name"} == {"id", "name"}


def test_shared_fields_set_copies_are_plain_sets():
    shared = SharedFieldsSet({"id"})
    for copied in (copy(shared), deepcopy(shared), pickle.loads(pickle.dumps(shared))):
        assert type(copied) is set
        assert copied == {"id"}


def test_table_base_unshares_fields_set_before_writes():
    first = TrackedUser(id=1, name="a")
    second = TrackedUser(id=2, name="b")
    shared = with_shared_fields_set(first)
    object.__setattr__(second, "__pydantic_fields_set__", shared)

    first.name = "changed"
    assert type(first.__pydantic_fields_set__) is set
    assert second.__pydantic_fields_set__ is shared

    fields_set = second.model_fields_set
    assert type(fields_set) is set
    fields_set.add("extra")
    assert "extra" not in shared

    third = TrackedUser(id=3, name="c")
    with_shared_fields_set(third)
    for copied in (
        copy(third),
        deepcopy(third),
        pickle.loads(pickle.dumps(third)),
        third.model_copy(update={"name": "d"}),
    ):
        assert type(copied.__pydantic_fields_set__) is set


def test_model_fields_assignment_is_supported():
    class User(TableBase, autodetect=False):
        id: int

    user_cls = cast(Any, User)
    fields = user_cls.model_fields
    user_cls.model_fields = fields

    assert user_cls.model_fields is fields


def test_instance_model_fields_access_is_supported():
    class User(TableBase, autodetect=False):
        id: int

    user = User(id=1)
    user.id = 2

    assert user.id == 2
    assert user.model_fields["id"] is User.model_fields["id"]
    assert user.modified_attrs["id"] == 2


def test_model_fields_with_annotated_metadata():
    class Event(TableBase, autodetect=False):
        metadata: AnnotatedPayload = Field(default=None, is_json=True)

    field = Event.model_fields["metadata"]
    assert isinstance(field, DBFieldInfo)
    assert field.annotation == dict[str, Any] | None
    assert field.default is None
    assert field.is_json is True


def test_model_fields_with_simple_uuid_subclass():
    class CustomUUID(UUID):
        pass

    class Event(TableBase, autodetect=False):
        id: CustomUUID
        maybe_id: CustomUUID | None = None
        ids: list[CustomUUID]

    raw_uuid = UUID("12345678-1234-5678-1234-567812345678")
    event = cast(
        Any,
        Event,
    )(
        id=raw_uuid,
        maybe_id=str(raw_uuid),
        ids=[raw_uuid, str(raw_uuid)],
    )

    assert event.model_fields["id"].annotation == CustomUUID
    assert isinstance(event.id, CustomUUID)
    assert isinstance(event.maybe_id, CustomUUID)
    assert all(isinstance(value, CustomUUID) for value in event.ids)


def test_uuid_newtype_ids_are_typechecked():
    UserId = NewType("UserId", UUID)
    OrganizationId = NewType("OrganizationId", UUID)

    class User(TableBase, autodetect=False):
        id: UserId = Field(primary_key=True)
        organization_id: OrganizationId

    raw_id = UUID("12345678-1234-5678-1234-567812345678")
    user_id = UserId(raw_id)
    organization_id = OrganizationId(raw_id)

    User(id=user_id, organization_id=organization_id)
    with pyright_raises("reportArgumentType"):
        User(id=organization_id, organization_id=user_id)  # type: ignore


def test_metaclass_resets_construction_state_after_model_error(clear_registry):
    class BrokenType:
        @classmethod
        def __get_pydantic_core_schema__(cls, source_type, handler):
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):

        class BrokenModel(TableBase, autodetect=False):
            value: BrokenType

    assert DBModelMetaclass.is_constructing is False

    class WorkingModel(TableBase, autodetect=False):
        id: int

    assert cast(Any, WorkingModel).id.key == "id"
