"""Pydantic UPath types."""

import json
from typing import TYPE_CHECKING

from pydantic import BaseModel, ValidationError
import pytest
import upath

from upathtools.pydantic_type import UPath, UPathDir, UPathExists, UPathFile


if TYPE_CHECKING:
    from pathlib import Path


class Model(BaseModel):
    any_path: UPath | None = None
    existing: UPathExists | None = None
    file: UPathFile | None = None
    folder: UPathDir | None = None


def test_strings_become_upaths(tmp_path: Path) -> None:
    model = Model(any_path="memory://x/y.txt")
    assert isinstance(model.any_path, upath.UPath)
    assert model.any_path.protocol == "memory"
    model = Model(any_path=str(tmp_path / "missing"))
    assert model.any_path.name == "missing"  # ty: ignore[possibly-missing-attribute]


def test_upath_instances_pass_through() -> None:
    p = upath.UPath("memory://a")
    assert Model(any_path=p).any_path is p


def test_validators(tmp_path: Path) -> None:
    f = tmp_path / "f.txt"
    f.write_text("x")
    model = Model(existing=str(tmp_path), file=str(f), folder=str(tmp_path))
    assert model.file is not None
    assert model.file.read_text() == "x"
    with pytest.raises(ValidationError, match="does not exist"):
        Model(existing=str(tmp_path / "missing"))
    with pytest.raises(ValidationError, match="not a file"):
        Model(file=str(tmp_path))
    with pytest.raises(ValidationError, match="not a directory"):
        Model(folder=str(f))


def test_json_round_trip(tmp_path: Path) -> None:
    model = Model(any_path=str(tmp_path))
    dumped = model.model_dump_json()
    # compare the decoded value: JSON escapes the backslashes of a Windows path
    assert json.loads(dumped)["any_path"] == str(tmp_path)
    assert Model.model_validate_json(dumped).any_path == model.any_path


def test_json_schema() -> None:
    schema = Model.model_json_schema()
    any_path = schema["properties"]["any_path"]["anyOf"][0]
    assert any_path == {"type": "string", "format": "path"}
