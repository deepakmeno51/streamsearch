"""Act as an MCP client: start the StreamSearch MCP server over stdio, list its tools, call two of them.
STREAMSEARCH_API_KEY=ss_... python scripts/mcp_demo.py "connection pool exhaustion" """
import asyncio
import json
import os
import sys

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

QUERY = sys.argv[1] if len(sys.argv) > 1 else "connection pool exhaustion"


async def main() -> None:
    params = StdioServerParameters(command=sys.executable, args=["-m", "streamsearch.mcp_server"], env=dict(os.environ))
    async with stdio_client(params) as (read, write), ClientSession(read, write) as session:
        await session.initialize()
        print("tools:", [t.name for t in (await session.list_tools()).tools])
        found = await session.call_tool("search_documents", {"query": QUERY, "top_k": 3})
        payload = json.loads(found.content[0].text)
        for item in payload["results"]:
            print(f"- {item['title']}  {item['url']}")
        if payload["results"]:
            doc = await session.call_tool("get_document", {"document_id": payload["results"][0]["document_id"]})
            print("\nfirst document, first 200 characters:\n", json.loads(doc.content[0].text)["content"][:200])
        print("\nsources:", (await session.call_tool("get_source_status", {})).content[0].text[:300])


asyncio.run(main())
