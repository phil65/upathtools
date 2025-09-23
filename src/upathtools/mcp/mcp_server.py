"""MCP server for UPathTools.

This module provides a FastMCP server implementation for UPathTools which allows
accessing various filesystems through a common interface.
"""

from __future__ import annotations

import argparse
import base64
import logging
import mimetypes
import os
from typing import TYPE_CHECKING, Any, Literal

from dotenv import load_dotenv
from fsspec.core import url_to_fs
from mcp.server.fastmcp import FastMCP
import upath
from upath import UPath

from upathtools import register_all_filesystems
from upathtools.async_ops import list_files, read_folder, read_folder_as_text, read_path


if TYPE_CHECKING:
    import fsspec

logger = logging.getLogger(__name__)
load_dotenv()

mcp = FastMCP("upathtools_service")

register_all_filesystems()

# Global variables to store the fixed filesystem configuration
FIXED_FS = None
FIXED_FS_PATH = None
FIXED_FS_URL = None


def _get_fixed_filesystem(
    url: str,
) -> tuple[fsspec.AbstractFileSystem | None, str | None, str | None]:
    """Get a fixed filesystem from URL.

    Args:
        url: Filesystem URL with optional auth information

    Returns:
        Tuple of (filesystem, base_path, url)
    """
    if not url:
        return None, None, None

    try:
        fs, path = url_to_fs(url)
    except Exception:
        logger.exception("Failed to initialize fixed filesystem from %s", url)
        return None, None, None
    else:
        return fs, path, url


def init_server(base_fs_url: str = ""):
    """Initialize the MCP server with fixed filesystem if specified.

    Args:
        base_fs_url: Base filesystem URL to use
    """
    global FIXED_FS, FIXED_FS_PATH, FIXED_FS_URL

    # Use environment variable if no URL provided
    if not base_fs_url:
        base_fs_url = os.environ.get("UPATHTOOLS_BASE_FS", "")

    # Set up fixed filesystem if specified
    if base_fs_url:
        FIXED_FS, FIXED_FS_PATH, FIXED_FS_URL = _get_fixed_filesystem(base_fs_url)
        if FIXED_FS:
            fs_name = type(FIXED_FS).__name__
            logger.info("Fixed fs initialized: %s at %s", fs_name, FIXED_FS_PATH)
            _register_fixed_filesystem_tools(FIXED_FS, FIXED_FS_PATH, FIXED_FS_URL)
        else:
            logger.warning("Failed to initialize fixed fs, using general tools only")


# General tools that work with any URI


@mcp.tool()
async def list_directory(
    uri: str,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    detail: bool = False,
) -> dict[str, Any]:
    """List files and directories matching a pattern.

    Args:
        uri: Resource URI, e.g. file:///path/to/dir or s3://bucket/prefix
        pattern: Glob pattern to match files (e.g. "**/*.py", "*.txt")
        recursive: Whether to search subdirectories
        include_dirs: Whether to include directories in results
        exclude: List of patterns to exclude
        max_depth: Maximum directory depth for recursive search
        detail: Include file details in results

    Returns:
        Dictionary with matching files information
    """
    logger.debug("Listing directory content: %s, pattern: %s", uri, pattern)
    try:
        path = UPath(uri)

        # Get directory listing with all specified parameters
        entries = await list_files(
            path,
            pattern=pattern,
            recursive=recursive,
            include_dirs=include_dirs,
            exclude=exclude,
            max_depth=max_depth,
            detail=detail,
        )

        if not entries:
            return {
                "status": "success",
                "message": "No matching files found",
                "entries": [],
            }

        # Format the result based on detail flag
        if detail:
            return {"status": "success", "count": len(entries), "entries": entries}

        # For non-detail mode, return path strings in a user-friendly format
        result = [str(entry) for entry in entries]
        return {
            "status": "success",
            "count": len(result),
            "entries": result,
            "formatted": "\n".join(result) if result else "No matching files found",
        }

    except Exception as e:
        logger.exception("Failed to list directory content")
        return {"status": "error", "error": str(e)}


@mcp.tool()
async def read_file(
    uri: str,
    mode: Literal["rt", "rb"] = "rt",
    encoding: str = "utf-8",
) -> dict[str, Any]:
    """Read file content from any supported filesystem.

    Args:
        uri: Resource URI, e.g. file:///path/to/file or s3://bucket/file.txt
        mode: Read mode ("rt" for text, "rb" for binary)
        encoding: File encoding for text mode

    Returns:
        Dictionary with content and metadata
    """
    logger.debug("Reading file content: %s", uri)
    try:
        path = UPath(uri)

        # Check if path exists
        if not path.exists():
            return {"status": "error", "error": f"File not found: {uri}"}

        # Check if it's a directory
        if path.is_dir():
            return {"status": "error", "error": f"Path is a directory: {uri}"}

        # Read file content directly using read_path
        data = await read_path(path, mode=mode, encoding=encoding)
        stats = path.stat()

        mime_type = mimetypes.guess_type(str(path))[0]
        is_binary = mode == "rb"

        if is_binary:
            if isinstance(data, str):  # Should not happen with rb mode
                data = data.encode("utf-8")
            return {
                "status": "success",
                "content": base64.b64encode(data).decode("ascii"),
                "mime_type": mime_type or "application/octet-stream",
                "size": stats.st_size,
                "path": str(path),
                "is_binary": True,
            }

        if isinstance(data, bytes):  # Should not happen with rt mode
            data = data.decode(encoding)
        return {
            "status": "success",
            "content": data,
            "mime_type": mime_type or "text/plain",
            "size": stats.st_size,
            "path": str(path),
            "is_binary": False,
        }
    except Exception as e:
        logger.exception("Failed to read file")
        return {"status": "error", "error": str(e)}


@mcp.tool()
async def write_file(
    uri: str,
    content: str,
    mode: Literal["wt", "wb"] = "wt",
    encoding: str = "utf-8",
    is_base64: bool = False,
) -> dict[str, Any]:
    """Write content to a file.

    Args:
        uri: Resource URI, e.g. file:///path/to/file
        content: File content (base64 encoded if is_base64=True)
        mode: Write mode ("wt" for text, "wb" for binary)
        encoding: File encoding for text mode
        is_base64: Whether content is base64 encoded (for binary data)

    Returns:
        Dictionary with status information
    """
    logger.debug("Writing file: %s", uri)
    try:
        path = UPath(uri)

        # Convert content if base64 encoded
        if is_base64:
            data = base64.b64decode(content)
            mode = "wb"  # Force binary mode for base64 data
        else:
            data = content
            # mode remains as specified

        # Ensure parent directory exists
        parent = path.parent
        if not parent.exists():
            parent.mkdir(parents=True, exist_ok=True)

        # Write the file
        with path.open(mode) as f:
            f.write(data)

        # Get file stats
        stats = path.stat()
    except Exception as e:
        logger.exception("Failed to write file")
        return {"status": "error", "error": str(e)}
    else:
        return {
            "status": "success",
            "uri": uri,
            "size": stats.st_size,
            "message": f"File successfully written to {uri}",
        }


@mcp.tool()
async def copy_file(
    source_uri: str,
    dest_uri: str,
    create_dirs: bool = True,
) -> dict[str, Any]:
    """Copy a file from source to destination.

    Args:
        source_uri: Source file URI
        dest_uri: Destination file URI
        create_dirs: Create parent directories if they don't exist

    Returns:
        Dictionary with status information
    """
    logger.debug("Copying file from %s to %s", source_uri, dest_uri)
    try:
        source_path = UPath(source_uri)
        dest_path = UPath(dest_uri)

        # Check if source exists
        if not source_path.exists():
            return {"status": "error", "error": f"Source file not found: {source_uri}"}

        # Ensure parent directory exists if requested
        if create_dirs:
            parent = dest_path.parent
            if not parent.exists():
                parent.mkdir(parents=True, exist_ok=True)

        # Read source file
        content = await read_path(source_path, mode="rb")

        # Write to destination
        with dest_path.open("wb") as f:
            f.write(content)
    except Exception as e:
        logger.exception("Failed to copy file")
        return {"status": "error", "error": str(e)}
    else:
        return {
            "status": "success",
            "source": source_uri,
            "destination": dest_uri,
            "message": f"File successfully copied from {source_uri} to {dest_uri}",
        }


@mcp.tool()
async def delete_file(uri: str) -> dict[str, Any]:
    """Delete a file.

    Args:
        uri: Resource URI to delete

    Returns:
        Dictionary with status information
    """
    logger.debug("Deleting file: %s", uri)
    try:
        path = UPath(uri)
        if not path.exists():
            return {"status": "error", "error": f"File not found: {uri}"}
        path.unlink()
    except Exception as e:
        logger.exception("Failed to delete file")
        return {"status": "error", "error": str(e)}
    else:
        return {
            "status": "success",
            "uri": uri,
            "message": f"File successfully deleted: {uri}",
        }


@mcp.tool()
async def file_info(uri: str) -> dict[str, Any]:
    """Get detailed metadata for a file.

    Args:
        uri: Resource URI

    Returns:
        Dictionary with file metadata
    """
    logger.debug("Getting file info: %s", uri)
    try:
        path = UPath(uri)

        # Check if path exists
        if not path.exists():
            return {"status": "error", "error": f"File not found: {uri}"}

        # Get file stats
        stats = path.stat()

        is_dir = path.is_dir()
        mime_type = None if is_dir else mimetypes.guess_type(str(path))[0]

        return {
            "status": "success",
            "path": str(path),
            "size": stats.st_size,
            "modified": stats.st_mtime,
            "type": "directory" if is_dir else "file",
            "mime_type": mime_type,
            "exists": True,
            "is_directory": is_dir,
            "permissions": stats.st_mode & 0o777,
        }
    except Exception as e:
        logger.exception("Failed to get file info")
        return {"status": "error", "error": str(e)}


@mcp.tool()
async def read_folder_contents(
    uri: str,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    mode: Literal["rt", "rb"] = "rt",
    encoding: str = "utf-8",
    load_parallel: bool = True,
    chunk_size: int = 50,
) -> dict[str, Any]:
    """Read contents of multiple files in a directory.

    Args:
        uri: Resource URI of directory
        pattern: Glob pattern to filter files (e.g. "**/*.py", "*.txt")
        recursive: Whether to search subdirectories
        include_dirs: Whether to include directories in results
        exclude: List of patterns to exclude
        max_depth: Maximum directory depth for recursive search
        mode: Read mode ("rt" for text, "rb" for binary)
        encoding: File encoding for text mode
        load_parallel: Whether to load files concurrently
        chunk_size: Number of files to process in parallel

    Returns:
        Dictionary with file contents mapped by relative path
    """
    logger.debug("Reading directory contents: %s, pattern: %s", uri, pattern)
    try:
        path = UPath(uri)

        # Check if path exists and is a directory
        if not path.exists():
            return {"status": "error", "error": f"Directory not found: {uri}"}

        if not path.is_dir():
            return {"status": "error", "error": f"Path is not a directory: {uri}"}

        # Read folder contents with all parameters
        contents = await read_folder(
            path,
            pattern=pattern,
            recursive=recursive,
            include_dirs=include_dirs,
            exclude=exclude,
            max_depth=max_depth,
            mode=mode,
            encoding=encoding,
            load_parallel=load_parallel,
            chunk_size=chunk_size,
        )

        if not contents:
            return {
                "status": "success",
                "message": "No matching files found",
                "files": {},
                "count": 0,
            }

        # For binary content, convert bytes to base64
        if mode == "rb":
            processed_contents = {}
            for rel_path, content in contents.items():
                if isinstance(content, bytes):
                    processed_contents[rel_path] = base64.b64encode(content).decode(
                        "ascii"
                    )
                else:
                    processed_contents[rel_path] = content

            return {
                "status": "success",
                "count": len(processed_contents),
                "files": processed_contents,
                "is_binary": True,
            }

        # For text content, return as is
        return {
            "status": "success",
            "count": len(contents),
            "files": contents,
            "is_binary": False,
        }
    except Exception as e:
        logger.exception("Failed to read directory contents")
        return {"status": "error", "error": str(e)}


@mcp.tool()
async def read_folder_as_markdown(
    uri: str,
    pattern: str = "**/*",
    recursive: bool = True,
    include_dirs: bool = False,
    exclude: list[str] | None = None,
    max_depth: int | None = None,
    encoding: str = "utf-8",
    load_parallel: bool = True,
    chunk_size: int = 50,
) -> dict[str, Any]:
    """Read files in a directory and format as a markdown document.

    The output is a markdown document with file content preceded by filename headers.

    Args:
        uri: Resource URI of directory
        pattern: Glob pattern to filter files (e.g. "**/*.py", "*.txt")
        recursive: Whether to search subdirectories
        include_dirs: Whether to include directories in results
        exclude: List of patterns to exclude
        max_depth: Maximum directory depth for recursive search
        encoding: File encoding
        load_parallel: Whether to load files concurrently
        chunk_size: Number of files to process in parallel

    Returns:
        Dictionary containing the formatted markdown text
    """
    logger.debug("Reading directory as markdown: %s, pattern: %s", uri, pattern)
    try:
        path = UPath(uri)

        # Check if path exists and is a directory
        if not path.exists():
            return {"status": "error", "error": f"Directory not found: {uri}"}

        if not path.is_dir():
            return {"status": "error", "error": f"Path is not a directory: {uri}"}

        # Use read_folder_as_text to get markdown-formatted content
        markdown_content = await read_folder_as_text(
            path,
            pattern=pattern,
            recursive=recursive,
            include_dirs=include_dirs,
            exclude=exclude,
            max_depth=max_depth,
            encoding=encoding,
            load_parallel=load_parallel,
            chunk_size=chunk_size,
        )

        if not markdown_content or markdown_content.isspace():
            return {
                "status": "success",
                "message": "No matching files found or all files were empty",
                "markdown": "",
            }
    except Exception as e:
        logger.exception("Failed to read directory as markdown.")
        return {"status": "error", "error": str(e)}
    else:
        return {"status": "success", "markdown": markdown_content}


# Fixed filesystem tools
def _register_fixed_filesystem_tools(
    fs: fsspec.AbstractFileSystem,
    base_path: str,
    fs_url: str,
):
    """Register tools for the fixed filesystem.

    Args:
        fs: Filesystem instance
        base_path: Base path within the filesystem
        fs_url: Original URL used to create the filesystem
    """
    global mcp
    fs_type = type(fs).__name__
    base_desc = f"on {fs_type}"
    if base_path:
        if base_path.endswith("/"):
            base_path = base_path[:-1]  # Remove trailing slash
        base_desc += f" at {base_path}"

    @mcp.tool()
    async def fs_list(
        path: str = "", pattern: str = "*", recursive: bool = False, detail: bool = False
    ) -> dict[str, Any]:
        """List files in the configured filesystem.

        This tool lists files in the preconfigured {base_desc}.

        Args:
            path: Relative path within the filesystem
            pattern: File pattern to match
            recursive: Whether to list recursively
            detail: Whether to include detailed information

        Returns:
            Dictionary with file listing information
        """
        logger.debug("Listing in fixed filesystem at %s", path)
        try:
            full_path = f"{base_path}/{path}".rstrip("/")

            if recursive:
                # Use glob for recursive listing with pattern
                if pattern != "*":
                    full_pattern = f"{full_path}/{pattern}"
                else:
                    full_pattern = f"{full_path}/**"

                entries: Any = fs.glob(full_pattern)
                if base_path and base_path != "/":
                    # Convert to relative paths
                    entries = [entry.replace(f"{base_path}/", "", 1) for entry in entries]
            else:
                # Use ls for non-recursive listing
                entries = fs.ls(full_path, detail=detail)
                if detail and isinstance(entries, list):
                    # Convert paths to relative
                    for entry in entries:
                        if "name" in entry and base_path and base_path != "/":
                            entry["name"] = entry["name"].replace(f"{base_path}/", "", 1)
                elif not detail and base_path and base_path != "/":
                    # Convert to relative paths
                    entries = [entry.replace(f"{base_path}/", "", 1) for entry in entries]

            if detail:
                return {
                    "status": "success",
                    "entries": entries,
                    "count": len(entries),
                }
            return {
                "status": "success",
                "entries": entries,
                "count": len(entries),
                "formatted": "\n".join(entries) if entries else "No matching files found",
            }

        except Exception as e:
            logger.exception("Failed to list in fixed filesystem")
            return {"status": "error", "error": str(e)}

    @mcp.tool()
    async def fs_read(
        path: str, mode: Literal["rt", "rb"] = "rt", encoding: str = "utf-8"
    ) -> dict[str, Any]:
        """Read a file from the configured filesystem.

        This tool reads file content from the preconfigured {base_desc}.

        Args:
            path: Relative path to the file
            mode: Read mode ("rt" for text, "rb" for binary)
            encoding: File encoding for text mode

        Returns:
            Dictionary with file content and metadata
        """
        logger.debug("Reading from fixed filesystem: %s", path)
        try:
            full_path = f"{base_path}/{path}"

            # Check if path exists
            try:
                info = fs.info(full_path)
                is_dir = info.get("type", "") == "directory"
            except FileNotFoundError:
                return {"status": "error", "error": f"File not found: {path}"}

            if is_dir:
                return {"status": "error", "error": f"Path is a directory: {path}"}

            # Read the file
            with fs.open(full_path, mode=mode) as f:
                data = f.read()

            # Get metadata
            info = fs.info(full_path)
            size = info.get("size", 0)
            mime_type = mimetypes.guess_type(path)[0]
            is_binary = mode == "rb"

            if is_binary:
                if isinstance(data, str):  # Should not happen with rb mode
                    data = data.encode("utf-8")
                return {
                    "status": "success",
                    "content": base64.b64encode(data).decode("ascii"),
                    "mime_type": mime_type or "application/octet-stream",
                    "size": size,
                    "path": path,
                    "is_binary": True,
                }

            if isinstance(data, bytes):  # Should not happen with rt mode
                data = data.decode(encoding)
        except Exception as e:
            logger.exception("Failed to read from fixed filesystem")
            return {"status": "error", "error": str(e)}
        else:
            return {
                "status": "success",
                "content": data,
                "mime_type": mime_type or "text/plain",
                "size": size,
                "path": path,
                "is_binary": False,
            }

    @mcp.tool()
    async def fs_write(
        path: str,
        content: str,
        mode: Literal["wt", "wb"] = "wt",
        encoding: str = "utf-8",
        is_base64: bool = False,
    ) -> dict[str, Any]:
        """Write content to a file in the configured filesystem.

        This tool writes file content to the preconfigured {base_desc}.

        Args:
            path: Relative path to write
            content: Content to write (base64 encoded if is_base64=True)
            mode: Write mode ("wt" for text, "wb" for binary)
            encoding: File encoding for text mode
            is_base64: Whether the content is base64 encoded

        Returns:
            Dictionary with status information
        """
        logger.debug("Writing to fixed filesystem: %s", path)
        try:
            full_path = f"{base_path}/{path}"

            # Convert content if base64 encoded
            if is_base64:
                data = base64.b64decode(content)
                mode = "wb"  # Force binary mode
            else:
                data = content

            # Ensure parent directory exists
            parent_path = os.path.dirname(full_path)
            if parent_path and not fs.exists(parent_path):
                fs.makedirs(parent_path, exist_ok=True)

            # Write the file
            with fs.open(full_path, mode=mode) as f:
                f.write(data)

            # Get file info
            info = fs.info(full_path)
            size = info.get("size", 0)
        except Exception as e:
            logger.exception("Failed to write to fixed filesystem")
            return {"status": "error", "error": str(e)}
        else:
            return {
                "status": "success",
                "path": path,
                "size": size,
                "message": f"File successfully written to {path}",
            }

    @mcp.tool()
    async def fs_delete(path: str) -> dict[str, Any]:
        """Delete a file from the configured filesystem.

        This tool deletes a file from the preconfigured {base_desc}.

        Args:
            path: Relative path to delete

        Returns:
            Dictionary with status information
        """
        logger.debug("Deleting from fixed filesystem: %s", path)
        try:
            full_path = f"{base_path}/{path}"

            # Check if path exists
            if not fs.exists(full_path):
                return {"status": "error", "error": f"File not found: {path}"}

            # Delete the file
            fs.rm(full_path)
        except Exception as e:
            logger.exception("Failed to delete from fixed filesystem")
            return {"status": "error", "error": str(e)}
        else:
            return {
                "status": "success",
                "path": path,
                "message": f"File successfully deleted: {path}",
            }

    @mcp.tool()
    async def fs_copy(
        source_path: str, dest_path: str, create_dirs: bool = True
    ) -> dict[str, Any]:
        """Copy a file within the configured filesystem.

        This tool copies a file within the preconfigured {base_desc}.

        Args:
            source_path: Relative path of source file
            dest_path: Relative path of destination
            create_dirs: Whether to create parent directories

        Returns:
            Dictionary with status information
        """
        logger.debug("Copying in fixed fs: %s to %s", source_path, dest_path)
        try:
            full_source = f"{base_path}/{source_path}"
            full_dest = f"{base_path}/{dest_path}"

            # Check if source exists
            if not fs.exists(full_source):
                return {
                    "status": "error",
                    "error": f"Source file not found: {source_path}",
                }

            # Ensure parent directory exists if requested
            if create_dirs:
                parent_path = upath.UPath(full_dest)
                if parent_path and not fs.exists(parent_path):
                    fs.makedirs(parent_path, exist_ok=True)

            # Copy the file
            fs.copy(full_source, full_dest)
        except Exception as e:
            logger.exception("Failed to copy in fixed filesystem")
            return {"status": "error", "error": str(e)}
        else:
            return {
                "status": "success",
                "source": source_path,
                "destination": dest_path,
                "message": f"File successfully copied from {source_path} to {dest_path}",
            }

    @mcp.tool()
    async def fs_info(path: str) -> dict[str, Any]:
        """Get information about a file in the configured filesystem.

        This tool gets metadata for a file in the preconfigured {base_desc}.

        Args:
            path: Relative path to the file

        Returns:
            Dictionary with file metadata
        """
        logger.debug("Getting info from fixed filesystem: %s", path)
        try:
            full_path = f"{base_path}/{path}"

            # Check if path exists
            if not fs.exists(full_path):
                return {"status": "error", "error": f"File not found: {path}"}

            # Get file info
            info = fs.info(full_path)

            # Determine file type
            is_dir = info.get("type", "") == "directory"
            mime_type = None if is_dir else mimetypes.guess_type(path)[0]

            return {
                "status": "success",
                "path": path,
                "size": info.get("size", 0),
                "modified": info.get("mtime", None),
                "type": "directory" if is_dir else "file",
                "mime_type": mime_type,
                "exists": True,
                "is_directory": is_dir,
                "details": info,
            }
        except Exception as e:
            logger.exception("Failed to get info from fixed filesystem")
            return {"status": "error", "error": str(e)}


def main():
    """Run the MCP server."""
    parser = argparse.ArgumentParser(description="UPathTools MCP server")
    parser.add_argument(
        "--transport",
        type=str,
        choices=["stdio", "sse"],
        default="stdio",
        help="Transport method (stdio or sse)",
    )
    parser.add_argument(
        "--host",
        type=str,
        default=default_host,
        help=f"Host for server (default: {default_host})",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=default_port,
        help=f"Port for server (default: {default_port})",
    )
    parser.add_argument(
        "--base-fs",
        type=str,
        default=os.environ.get("UPATHTOOLS_BASE_FS", ""),
        help="Base filesystem URL to use for fixed filesystem mode",
    )

    args = parser.parse_args()

    # Update host and port if command line arguments are provided
    if args.host != default_host or args.port != default_port:
        # Recreate the MCP with new host and port
        global mcp
        mcp = FastMCP(
            "upathtools_service",
            log_level=default_log_level,
            host=args.host,
            port=args.port,
        )

    # Initialize server with fixed filesystem if specified
    init_server(args.base_fs)

    # Run the server with the specified transport
    if args.transport == "sse":
        mcp.run("sse")
    else:
        mcp.run("stdio")


if __name__ == "__main__":
    main()
