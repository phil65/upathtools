"""Filesystem implementation for browsing Pydantic BaseModel instance data."""

import json
from typing import TYPE_CHECKING, Any, Literal, overload

from upathtools.filesystems.base import BaseAsyncFileSystem, BaseUPath, FileInfo


if TYPE_CHECKING:
    from pydantic import BaseModel


class BaseModelInstanceInfo(FileInfo, total=False):
    """Info dict for BaseModel instance paths."""

    entry_kind: Literal["instance", "nested_object", "value", "special", "key", "item", "field"]
    class_name: str
    is_basemodel: bool
    field_count: int
    data: str
    is_collection: bool
    size: int | None
    value_type: str
    value: str
    description: str
    is_nested: bool
    index: int


class BaseModelInstancePath(BaseUPath[BaseModelInstanceInfo]):
    """UPath implementation for browsing Pydantic BaseModel instance data."""

    __slots__ = ()

    def iterdir(self):
        if not self.is_dir():
            raise NotADirectoryError(str(self))
        yield from super().iterdir()

    @property
    def path(self) -> str:
        path = super().path
        return "/" if path == "." else path


class BaseModelInstanceFileSystem(
    BaseAsyncFileSystem[BaseModelInstancePath, BaseModelInstanceInfo]
):
    """Filesystem for browsing Pydantic BaseModel instance data and values."""

    protocol = "basemodel-instance"
    upath_cls = BaseModelInstancePath
    loop_bound = False  # in-process: works on any event loop

    def __init__(self, instance: BaseModel, **kwargs: Any) -> None:
        """Initialize the filesystem.

        Args:
            instance: BaseModel instance to browse
            kwargs: Additional keyword arguments for the filesystem
        """
        super().__init__(**kwargs)
        self.instance = instance

    @overload
    async def _ls(
        self,
        path: str,
        detail: Literal[True] = ...,
        **kwargs: Any,
    ) -> list[BaseModelInstanceInfo]: ...

    @overload
    async def _ls(self, path: str, detail: bool, **kwargs: Any) -> list[str]: ...

    async def _ls(
        self,
        path: str,
        detail: bool = True,
        **kwargs: Any,
    ) -> list[BaseModelInstanceInfo] | list[str]:
        """List instance fields and values."""
        path = self._strip_protocol(path).strip("/")

        try:
            objects = _get_objects_on_path(self.instance, path)
        except FileNotFoundError:
            return []

        obj = objects[-1]
        children: list[tuple[str, Any]] = []
        kind: Literal["field", "item", "key"] = "field"
        if _is_basemodel_instance(obj):
            children = [(name, getattr(obj, name)) for name in type(obj).model_fields]
            special = ["__json__", "__dict__", "__schema__"]
            if not path:
                special.append("__model_dump__")
        elif _is_list_like(obj):
            kind = "item"
            children = [(str(i), value) for i, value in enumerate(obj)]
            special = ["__json__", "__length__", "__type__"]
        elif _is_dict_like(obj):
            kind = "key"
            children = [(str(key), value) for key, value in obj.items()]
            special = ["__json__", "__keys__", "__values__"]
        else:  # Primitive value
            special = ["__value__", "__type__", "__str__", "__repr__"]

        if not detail:
            return self._with_parent(path, [name for name, _ in children] + special)

        result = []
        for index, (name, value) in enumerate(children):
            # An object inside of itself can be opened, but find() would never end
            is_dir = _is_navigable(value) and not any(value is parent for parent in objects)
            text = str(value)
            info = BaseModelInstanceInfo(
                name=name,
                type="directory" if is_dir else "file",
                entry_kind=kind,
                value_type=type(value).__name__,
                value=f"{text[:100]}..." if len(text) > 100 else text,  # noqa: PLR2004
                is_nested=_is_basemodel_instance(value),
            )
            if kind == "field":
                info["is_collection"] = _is_list_like(value) or _is_dict_like(value)
            elif kind == "item":
                info["index"] = index
            result.append(info)
        result.extend(
            BaseModelInstanceInfo(
                name=name,
                type="file",
                entry_kind="special",
                size=0,
                description=f"Special path for {name[2:-2]} information",
            )
            for name in special
        )
        return self._with_parent(path, result)

    async def _isdir(self, path: str) -> bool:
        """Check if path is a directory (BaseModel instance, list, or dict)."""
        path = self._strip_protocol(path).strip("/")

        if not path:
            # Root is always a directory
            return True

        try:
            return _is_navigable(_get_objects_on_path(self.instance, path)[-1])
        except FileNotFoundError:
            return False

    async def _cat_file(
        self, path: str, start: int | None = None, end: int | None = None, **kwargs: Any
    ) -> bytes:
        """Get field values, JSON representation, or other information."""
        data = self._get_content(path)
        return data[start:end]

    def _get_content(self, path: str) -> bytes:  # noqa: PLR0911
        """Get the raw content bytes for a path."""
        path = self._strip_protocol(path).strip("/")

        if not path:
            # Return instance JSON
            if _is_basemodel_instance(self.instance):
                return self.instance.model_dump_json(indent=2).encode()
            return json.dumps(self.instance, indent=2, default=str).encode()

        parts = path.split("/")

        # Handle special paths
        if parts[-1].startswith("__") and parts[-1].endswith("__"):
            special_path = parts[-1]
            field_path = "/".join(parts[:-1])

            try:
                target_obj = _get_objects_on_path(self.instance, field_path)[-1]
            except FileNotFoundError:
                raise FileNotFoundError(f"Path {field_path} not found") from None

            match special_path:
                case "__json__":
                    if _is_basemodel_instance(target_obj):
                        return target_obj.model_dump_json(indent=2).encode()
                    return json.dumps(target_obj, indent=2, default=str).encode()

                case "__dict__":
                    if _is_basemodel_instance(target_obj):
                        return json.dumps(target_obj.model_dump(), indent=2).encode()
                    if hasattr(target_obj, "__dict__"):
                        return json.dumps(target_obj.__dict__, indent=2, default=str).encode()
                    return json.dumps(dict(target_obj), indent=2, default=str).encode()

                case "__schema__":
                    if _is_basemodel_instance(target_obj):
                        return json.dumps(target_obj.model_json_schema(), indent=2).encode()

                    raise FileNotFoundError("Schema only available for BaseModel instances")

                case "__model_dump__":
                    if _is_basemodel_instance(target_obj):
                        return json.dumps(target_obj.model_dump(), indent=2).encode()

                    raise FileNotFoundError("model_dump only available for BaseModel instances")

                case "__value__":
                    return str(target_obj).encode()

                case "__type__":
                    return str(type(target_obj)).encode()

                case "__str__":
                    return str(target_obj).encode()

                case "__repr__":
                    return repr(target_obj).encode()

                case "__length__":
                    if hasattr(target_obj, "__len__"):
                        return str(len(target_obj)).encode()

                    raise FileNotFoundError(f"Length not available for {type(target_obj)}")

                case "__keys__":
                    if _is_dict_like(target_obj):
                        return json.dumps(list(target_obj.keys()), indent=2).encode()

                    raise FileNotFoundError("Keys only available for dict-like objects")

                case "__values__":
                    if _is_dict_like(target_obj):
                        return json.dumps(list(target_obj.values()), indent=2, default=str).encode()

                    raise FileNotFoundError("Values only available for dict-like objects")

                case _:
                    raise FileNotFoundError(f"Unknown special path: {special_path}")

        # Regular field/item path
        try:
            field_value = _get_objects_on_path(self.instance, path)[-1]
        except FileNotFoundError:
            raise FileNotFoundError(f"Path {path} not found") from None

        # Return the field value
        if _is_basemodel_instance(field_value):
            return field_value.model_dump_json(indent=2).encode()
        return json.dumps(field_value, indent=2, default=str).encode()

    async def _info(self, path: str, **kwargs: Any) -> BaseModelInstanceInfo:
        """Get detailed info about an instance field or value."""
        path = self._strip_protocol(path).strip("/")

        if not path:
            # Root instance info
            return BaseModelInstanceInfo(
                name=type(self.instance).__name__,
                type="directory",
                entry_kind="instance",
                class_name=f"{type(self.instance).__module__}.{type(self.instance).__name__}",
                is_basemodel=_is_basemodel_instance(self.instance),
                field_count=len(type(self.instance).model_fields)
                if _is_basemodel_instance(self.instance)
                else 0,
                data=str(self.instance)[:200] + "..."
                if len(str(self.instance)) > 200  # noqa: PLR2004
                else str(self.instance),
            )

        parent, _, name = path.rpartition("/")
        if name.startswith("__") and name.endswith("__"):  # listed with the other entries
            for info in await self._ls(parent):
                if info["name"] == path:
                    return info

        try:
            field_value = _get_objects_on_path(self.instance, path)[-1]
        except FileNotFoundError as exc:
            raise FileNotFoundError(f"Path {path} not found") from exc

        return BaseModelInstanceInfo(
            name=path,
            type="directory" if _is_navigable(field_value) else "file",
            entry_kind="value",
            value_type=type(field_value).__name__,
            value=str(field_value)[:200] + "..."
            if len(str(field_value)) > 200  # noqa: PLR2004
            else str(field_value),
            is_basemodel=_is_basemodel_instance(field_value),
            is_collection=_is_list_like(field_value) or _is_dict_like(field_value),
            size=len(field_value) if hasattr(field_value, "__len__") else None,
        )


def _is_basemodel_instance(obj: Any) -> bool:
    """Check if object is a BaseModel instance."""
    return hasattr(type(obj), "model_fields") and hasattr(obj, "model_dump")


def _is_list_like(obj: Any) -> bool:
    """Check if object is list-like."""
    return isinstance(obj, (list, tuple, set))


def _is_dict_like(obj: Any) -> bool:
    """Check if object is dict-like."""
    return isinstance(obj, dict)


def _get_child(obj: Any, name: str) -> Any:
    """Get a field, item or value by its name in a path."""
    if _is_dict_like(obj):
        if name in obj:
            return obj[name]
        # Keys that are no strings are listed by their text
        for key, value in obj.items():
            if str(key) == name:
                return value
    elif _is_list_like(obj):
        if name.isdecimal() and int(name) < len(obj):
            return list(obj)[int(name)]
    elif _is_basemodel_instance(obj) and hasattr(obj, name):
        return getattr(obj, name)
    msg = f"{name} not found in {type(obj).__name__}"
    raise FileNotFoundError(msg)


def _is_navigable(obj: Any) -> bool:
    """Check if object has fields, items or keys."""
    return _is_basemodel_instance(obj) or _is_list_like(obj) or _is_dict_like(obj)


def _get_objects_on_path(instance: BaseModel, path: str) -> list[Any]:
    """Get the objects that a path leads through, from the instance to the one at the path."""
    objects: list[Any] = [instance]
    for part in path.split("/") if path else ():
        objects.append(_get_child(objects[-1], part))
    return objects


if __name__ == "__main__":
    import asyncio

    from pydantic import BaseModel, Field

    class Address(BaseModel):
        street: str
        city: str
        country: str = "USA"

    class User(BaseModel):
        name: str = Field(min_length=1, max_length=50)
        age: int = Field(ge=0, le=120)
        email: str
        address: Address
        tags: list[str] = []

    async def main() -> None:
        user = User(
            name="John Doe",
            age=30,
            email="john@example.com",
            address=Address(street="123 Main St", city="New York"),
            tags=["developer", "python"],
        )

        fs = BaseModelInstanceFileSystem(user)
        print("Fields:", fs.ls("/", detail=False))
        print("User info:", fs.info("/"))
        print("Address info:", fs.info("/address"))
        print("Tags:", fs.cat_file("/tags"))

    asyncio.run(main())
