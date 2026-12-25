"""CLI command parser and executor for filesystem operations.

This module provides a shell-like interface for executing commands on filesystems and paths.
"""

from collections.abc import Sequence
from dataclasses import dataclass
import shlex
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from upath import UPath

SHORT_TO_LONG = {
    "r": "recursive",
    "i": "ignore_case",
    "v": "invert_match",
    "w": "whole_word",
    "F": "fixed_string",
    "m": "max_count",
    "B": "context_before",
    "A": "context_after",
    "n": "n",
    "a": "all_",
    "l": "long",
    "h": "human_readable",
    "s": "summarize",
    "d": "max_depth",
    "f": "force",
    "p": "parents",
    "R": "recursive",
}

# Per-command option definitions: cli_name -> (kwarg_name, value_type)
# bool options are flags (take no separate value argument); int/float/str consume one value.
type OptionType = type[bool | int | float | str]
type OptionSpec = tuple[str, OptionType]

COMMAND_OPTIONS: dict[str, dict[str, OptionSpec]] = {
    "grep": {
        "recursive": ("recursive", bool),
        "ignore_case": ("ignore_case", bool),
        "invert_match": ("invert_match", bool),
        "whole_word": ("whole_word", bool),
        "fixed_string": ("fixed_string", bool),
        "max_count": ("max_count", int),
        "include": ("include", str),
        "exclude": ("exclude", str),
        "context_before": ("context_before", int),
        "context_after": ("context_after", int),
        "binary_files": ("binary_files", str),
        "encoding": ("encoding", str),
        "errors": ("errors", str),
    },
    "find": {
        "name": ("name", str),
        "iname": ("iname", str),
        "type": ("type_", str),
        "type_": ("type_", str),
        "maxdepth": ("maxdepth", int),
        "mindepth": ("mindepth", int),
        "size_min": ("size_min", int),
        "size_max": ("size_max", int),
        "regex": ("regex", str),
        "newer_than": ("newer_than", float),
        "older_than": ("older_than", float),
    },
    "head": {
        "n": ("n", int),
        "encoding": ("encoding", str),
        "errors": ("errors", str),
        "as_bytes": ("as_bytes", bool),
    },
    "tail": {
        "n": ("n", int),
        "encoding": ("encoding", str),
        "errors": ("errors", str),
        "as_bytes": ("as_bytes", bool),
    },
    "cat": {
        "encoding": ("encoding", str),
        "errors": ("errors", str),
    },
    "wc": {
        "encoding": ("encoding", str),
        "errors": ("errors", str),
    },
    "ls": {
        "all": ("all_", bool),
        "all_": ("all_", bool),
        "long": ("long", bool),
        "human_readable": ("human_readable", bool),
        "recursive": ("recursive", bool),
        "sort_by": ("sort_by", str),
        "reverse": ("reverse", bool),
    },
    "du": {
        "human_readable": ("human_readable", bool),
        "summarize": ("summarize", bool),
        "max_depth": ("max_depth", int),
    },
    "diff": {
        "context_lines": ("context_lines", int),
        "encoding": ("encoding", str),
        "errors": ("errors", str),
    },
}

# find-style options written with a single dash (e.g. `find . -name "*.py"`)
FIND_OPTIONS = {
    "name": "name",
    "iname": "iname",
    "type": "type",
    "maxdepth": "maxdepth",
    "mindepth": "mindepth",
    "regex": "regex",
}


@dataclass
class CLIResult[TData]:
    """Result from CLI command execution."""

    data: TData
    command: str

    def __str__(self) -> str:
        """Format result as string."""
        if isinstance(self.data, list):
            return "\n".join(str(item) for item in self.data)
        return str(self.data)

    def __iter__(self):
        """Allow iteration over results."""
        if isinstance(self.data, Sequence):
            yield from self.data
        else:
            yield self.data


async def execute_cli_async(command: str, base: UPath) -> CLIResult:  # noqa: PLR0911
    """Execute a CLI-style command on a filesystem/path asynchronously.

    Args:
        command: Shell-like command string (e.g., "grep pattern file.txt -i")
        base: Base UPath to execute command relative to

    Returns:
        CLIResult with command output

    Examples:
        >>> path = UPath(".")
        >>> result = await execute_cli_async("grep TODO *.py -r", path)
        >>> for match in result:
        ...     print(match)
    """
    from upathtools.cli_ops import acat, adiff, adu, afind, agrep, ahead, als, atail, awc

    parts = shlex.split(command)
    if not parts:
        msg = "Empty command"
        raise ValueError(msg)

    cmd = parts[0]
    args, kwargs = _parse_args(parts[1:], cmd=cmd)

    match cmd:
        case "grep":
            if len(args) < 1:
                msg = "grep requires pattern argument"
                raise ValueError(msg)

            pattern = args[0]
            path = args[1] if len(args) > 1 else "."
            grep_results = [result async for result in agrep(pattern, path, base, **kwargs)]
            return CLIResult(grep_results, f"grep {pattern} {path}")
        case "find":
            path = args[0] if args else "."
            find_results = [i async for i in afind(path, base, **kwargs)]
            return CLIResult(find_results, f"find {path}")
        case "head":
            if not args:
                msg = "head requires file argument"
                raise ValueError(msg)

            result = await ahead(args[0], base, **kwargs)
            return CLIResult(result, f"head {args[0]}")
        case "tail":
            if not args:
                msg = "tail requires file argument"
                raise ValueError(msg)

            result = await atail(args[0], base, **kwargs)
            return CLIResult(result, f"tail {args[0]}")

        case "cat":
            if not args:
                msg = "cat requires file argument(s)"
                raise ValueError(msg)

            result = await acat(*args, base=base, **kwargs)
            return CLIResult(result, f"cat {' '.join(args)}")

        case "wc":
            if not args:
                msg = "wc requires file argument"
                raise ValueError(msg)

            result = await awc(args[0], base, **kwargs)
            return CLIResult(result, f"wc {args[0]}")

        case "ls":
            path = args[0] if args else "."
            ls_results = await als(path, base, **kwargs)
            return CLIResult(ls_results, f"ls {path}")
        case "du":
            path = args[0] if args else "."
            du_results = await adu(path, base, **kwargs)
            return CLIResult(du_results, f"du {path}")
        case "diff":
            if len(args) < 2:  # noqa: PLR2004
                msg = "diff requires two file arguments"
                raise ValueError(msg)

            result = await adiff(args[0], args[1], base, **kwargs)
            return CLIResult(result, f"diff {args[0]} {args[1]}")
        case _:
            msg = f"Unknown command: {cmd}"
            raise ValueError(msg)


def execute_cli(command: str, base: UPath) -> CLIResult:
    """Execute a CLI-style command on a filesystem/path (sync wrapper)."""
    from upathtools.cli_ops import _run_sync

    return _run_sync(execute_cli_async, command, base)


def _coerce_value(value: str, opt_type: OptionType) -> Any:
    """Convert an option string value to the declared option type."""
    if opt_type is str:
        return value
    if opt_type is int:
        return int(value)
    if opt_type is float:
        return float(value)
    low = value.lower()
    if low in ("true", "1", "yes"):
        return True
    if low in ("false", "0", "no"):
        return False
    msg = f"Invalid boolean value: {value!r}"
    raise ValueError(msg)


def _parse_args(
    args: list[str],
    *,
    cmd: str = "",
    find_style: bool | None = None,
) -> tuple[list[str], dict[str, Any]]:
    """Parse positional args and flags from command arguments.

    Args:
        args: List of argument strings
        cmd: Command name used to look up option types
        find_style: Accept find's single-dash long options (`-name`, `-type`, ...)

    Returns:
        Tuple of (positional_args, kwargs_dict)
    """
    use_find_style = (cmd == "find") if find_style is None else find_style
    options = COMMAND_OPTIONS.get(cmd, {})
    positional: list[str] = []
    kwargs: dict[str, Any] = {}
    i = 0

    while i < len(args):
        arg = args[i]

        if arg == "--":
            positional.extend(args[i + 1 :])
            break

        if use_find_style and arg.startswith("-") and arg[1:] in FIND_OPTIONS:
            opt_key = FIND_OPTIONS[arg[1:]]
            dest, opt_type = options.get(opt_key, (opt_key, str))
            if i + 1 < len(args):
                kwargs[dest] = _coerce_value(args[i + 1], opt_type)
                i += 1
        elif arg.startswith("--"):
            # Long option
            raw = arg[2:]
            if "=" in raw:
                raw_key, val = raw.split("=", 1)
                key = raw_key.replace("-", "_")
                spec = options.get(key)
                if spec is not None:
                    dest, opt_type = spec
                    kwargs[dest] = _coerce_value(val, opt_type)
                else:
                    kwargs[key] = _parse_value(val)
            else:
                key = raw.replace("-", "_")
                spec = options.get(key)
                if spec is not None:
                    dest, opt_type = spec
                    if opt_type is bool:
                        kwargs[dest] = True
                    elif i + 1 < len(args):
                        kwargs[dest] = _coerce_value(args[i + 1], opt_type)
                        i += 1
                    else:
                        msg = f"Option --{raw} requires a value"
                        raise ValueError(msg)
                else:
                    kwargs[key] = True
        elif arg.startswith("-") and len(arg) > 1:
            # Short options
            for idx, char in enumerate(arg[1:]):
                flag_name = SHORT_TO_LONG.get(char, char)
                spec = options.get(flag_name)
                if spec is not None:
                    dest, opt_type = spec
                    if opt_type is bool:
                        kwargs[dest] = True
                    elif idx + 1 < len(arg[1:]):
                        # Attached value, e.g. -n5
                        kwargs[dest] = _coerce_value(arg[idx + 2 :], opt_type)
                        break
                    elif i + 1 < len(args):
                        kwargs[dest] = _coerce_value(args[i + 1], opt_type)
                        i += 1
                    else:
                        msg = f"Option -{char} requires a value"
                        raise ValueError(msg)
                elif char in "nBAmdc" and i + 1 < len(args) and not args[i + 1].startswith("-"):
                    kwargs[flag_name] = _parse_value(args[i + 1])
                    i += 1
                else:
                    kwargs[flag_name] = True
        else:
            positional.append(arg)

        i += 1

    return positional, kwargs


def _parse_value(value: str) -> Any:
    """Parse a string value to appropriate type."""
    if value.lower() == "true":
        return True
    if value.lower() == "false":
        return False
    try:
        return int(value)
    except ValueError:
        pass
    try:
        return float(value)
    except ValueError:
        pass
    return value
