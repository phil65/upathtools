"""MCP server for UPathTools.

This module provides an MCP (Model Control Protocol) server that exposes
UPathTools functionality to language models through a set of tools.
"""

from upathtools.mcp.mcp_server import main


__all__ = ["main"]
