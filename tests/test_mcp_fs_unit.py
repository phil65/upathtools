from fastmcp import Client, FastMCP

from upathtools.filesystems.remote_filesystems.mcp_fs import MCPFileSystem


async def test_info_root_and_resource_paths() -> None:
    mcp = FastMCP("test")

    @mcp.resource("res://hello")
    def hello() -> str:
        return "hi"

    async with Client(mcp) as client:
        fs = MCPFileSystem(client=client, asynchronous=True)

        root_info = await fs._info("/")
        assert root_info == {
            "name": "/",
            "type": "directory",
            "size": 0,
            "uri": None,
            "mime_type": None,
            "description": None,
            "title": None,
        }
        assert await fs._exists("/")
        assert await fs._info("") == root_info

        [resource_path] = await fs._ls("/", detail=False)
        info = await fs._info(resource_path.lstrip("/"))
        assert info["name"] == resource_path
        assert info["uri"] == "res://hello"
