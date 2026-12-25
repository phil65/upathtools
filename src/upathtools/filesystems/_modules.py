"""Finding Python modules without running their code."""

import ast
from importlib.machinery import ModuleSpec
import io
import os
import pkgutil
import sys
import tokenize
from typing import TYPE_CHECKING, Any

import fsspec


if TYPE_CHECKING:
    from collections.abc import Iterator
    from types import ModuleType


class ModuleEntry:
    """A module that was found, but not necessarily imported."""

    def __init__(self, name: str, source: ModuleType | ModuleSpec | None = None) -> None:
        """Initialize the entry.

        Args:
            name: Full name of the module
            source: The imported module, or the spec of a module that isn't imported
        """
        self.name = name
        self.file: str | None = None
        self.search_path: list[str] | None = None  # None: not a package
        self._loader: Any = None
        self._doc: str | None = None
        if source is None:
            return
        if isinstance(source, ModuleSpec):
            path = source.submodule_search_locations
            self.file = source.origin if source.has_location else None
            self._loader = source.loader
        else:
            path = getattr(source, "__path__", None)
            self.file = getattr(source, "__file__", None)
            self._doc = source.__doc__
        self.search_path = None if path is None else list(path)

    @property
    def is_package(self) -> bool:
        """Whether the module can have submodules."""
        return self.search_path is not None

    @property
    def size(self) -> int:
        """Size of the module's file (0 if unknown)."""
        try:
            return os.path.getsize(self.file) if self.file else 0  # noqa: PTH202
        except OSError:
            return 0

    @property
    def mtime(self) -> float | None:
        """Modification time of the module's file."""
        try:
            return os.path.getmtime(self.file) if self.file else None  # noqa: PTH204
        except OSError:
            return None

    @property
    def doc(self) -> str | None:
        """The docstring, from the source if the module isn't imported."""
        if self._loader is None or not hasattr(self._loader, "get_source"):
            return self._doc
        try:
            source = self._loader.get_source(self.name)
        except ImportError:  # also for a file that can't be decoded
            return None
        return _read_docstring(source) if source else None

    def read(self) -> bytes:
        """Read the module's file."""
        if not self.file:
            msg = f"No source file for {self.name}"
            raise FileNotFoundError(msg)
        with fsspec.open(self.file, "rb") as f:
            return f.read()

    def submodules(self) -> Iterator[tuple[str, ModuleEntry]]:
        """Yield names and entries of the modules in a package."""
        for item in pkgutil.iter_modules(self.search_path or []):
            name = f"{self.name}.{item.name}"
            entry = _find(name, self.search_path) or ModuleEntry(name)
            if item.ispkg and entry.search_path is None:
                entry.search_path = []
            yield item.name, entry


def _read_docstring(source: str) -> str | None:
    """Get the docstring of a module, reading only the start (listings do it for each module)."""
    strings: list[str] = []
    try:
        for token in tokenize.generate_tokens(io.StringIO(source).readline):
            if token.type == tokenize.STRING:
                strings.append(token.string)
            elif token.type not in (tokenize.COMMENT, tokenize.NL):
                is_statement = token.type == tokenize.NEWLINE or token.string == ";"
                doc = ast.literal_eval(" ".join(strings)) if strings and is_statement else None
                return _clean(doc) if isinstance(doc, str) else None
    except SyntaxError, ValueError:
        pass
    return None


def _clean(doc: str) -> str:
    """Remove the indentation like the compiler, so that an import doesn't change the text."""
    first, *rest = doc.expandtabs().split("\n")
    margin = min((len(line) - len(line.lstrip(" ")) for line in rest if line.strip(" ")), default=0)
    return "\n".join([first.lstrip(" "), *(line[margin:] for line in rest)])


def _namespace_folders(name: str, search_path: list[str]) -> list[str]:
    """Get the folders of a namespace package, also those in a zip file."""
    folders: list[str] = []
    for path in search_path:
        importer = pkgutil.get_importer(path)
        spec = importer.find_spec(name) if importer else None
        if spec and spec.loader is None:
            folders += spec.submodule_search_locations or []
    return folders


def _find(name: str, search_path: list[str] | None) -> ModuleEntry | None:
    """Find a module in the search path of its parent (None: a top-level module)."""
    if module := sys.modules.get(name):
        return ModuleEntry(name, module)
    for finder in sys.meta_path:
        try:
            spec = finder.find_spec(name, search_path)
        except (KeyError, ModuleNotFoundError) as e:
            # a namespace package, which needs its parent in sys.modules (KeyError until 3.14)
            entry = ModuleEntry(name)
            entry.search_path = _namespace_folders(name, search_path or [])
            if isinstance(e, KeyError) or entry.search_path:
                return entry
            continue
        except AttributeError, ImportError:
            continue
        except SyntaxError, ValueError:  # it exists: zipimport compiles modules here
            return ModuleEntry(name)
        if spec is not None:
            return ModuleEntry(name, spec)
    return None


def find_module(name: str) -> ModuleEntry:
    """Find a module without importing it or its parents.

    Modules that a package adds when it is imported are only found after that.

    Args:
        name: Full name of the module

    Raises:
        FileNotFoundError: If there is no such module
    """
    if module := sys.modules.get(name):  # also one whose parent is no package (`os.path`)
        return ModuleEntry(name, module)
    parent, _, _ = name.rpartition(".")
    search_path = find_module(parent).search_path if parent else None
    entry = None if parent and search_path is None else _find(name, search_path)
    if entry is None:
        msg = f"Module {name} not found"
        raise FileNotFoundError(msg)
    return entry
