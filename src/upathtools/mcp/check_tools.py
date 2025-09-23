"""Test script to verify MCP tools."""

import asyncio
import os
import sys

from upathtools.mcp.mcp_server import (
    FIXED_FS,
    FIXED_FS_PATH,
    FIXED_FS_URL,
    init_server,
    mcp,
)


async def check_tools():
    """Check available MCP tools."""
    # List all defined tools
    tools = await mcp.list_tools()

    # Group tools by type
    general_tools = []
    fixed_fs_tools = []

    for tool in tools:
        if tool.name.startswith("fs_"):
            fixed_fs_tools.append(tool)
        else:
            general_tools.append(tool)

    # Show fixed filesystem info if available
    if FIXED_FS:
        print("\n=== FIXED FILESYSTEM MODE ===")
        print(f"Type: {type(FIXED_FS).__name__}")
        print(f"Base Path: {FIXED_FS_PATH}")
        print(f"URL: {FIXED_FS_URL}")
        print(f"Tools: {len(fixed_fs_tools)}")

    # Show general tools
    print("\n=== GENERAL TOOLS ===")
    if general_tools:
        for tool in general_tools:
            print(f"\n- {tool.name}: {tool.description}")
    else:
        print("No general tools available")

    # Show fixed filesystem tools
    if fixed_fs_tools:
        print("\n=== FIXED FILESYSTEM TOOLS ===")
        for tool in fixed_fs_tools:
            print(f"\n- {tool.name}: {tool.description}")


if __name__ == "__main__":
    # Check if --base-fs is provided for testing
    base_fs = None
    for i, arg in enumerate(sys.argv[1:], 1):
        if arg == "--base-fs" and i < len(sys.argv):
            base_fs = sys.argv[i + 1]
            break

    if base_fs:
        print(f"Testing with base filesystem: {base_fs}")
        init_server(base_fs)
    else:
        # Check if environment variable is set
        env_fs = os.environ.get("UPATHTOOLS_BASE_FS")
        if env_fs:
            print(f"Testing with environment base filesystem: {env_fs}")
            init_server()

    asyncio.run(check_tools())
