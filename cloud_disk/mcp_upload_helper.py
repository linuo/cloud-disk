from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def upload(server_script: str, local_path: str, remote_dir: str) -> dict[str, object]:
    params = StdioServerParameters(
        command=sys.executable,
        args=[server_script],
        env=os.environ.copy(),
    )
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            result = await session.call_tool(
                "upload_file",
                {"local_file_path": local_path, "remote_path": remote_dir},
            )
    for content in result.content:
        text = getattr(content, "text", "")
        if text:
            return json.loads(text)
    raise RuntimeError("Baidu MCP uploader returned no text result")


def main() -> None:
    if len(sys.argv) != 4:
        raise SystemExit("usage: mcp_upload_helper.py SERVER_SCRIPT LOCAL_PATH REMOTE_DIR")
    payload = asyncio.run(upload(*sys.argv[1:]))
    print(json.dumps(payload, ensure_ascii=False))


if __name__ == "__main__":
    main()
