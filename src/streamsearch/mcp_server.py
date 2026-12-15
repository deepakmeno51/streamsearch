"""MCP server (stdio). Configure with STREAMSEARCH_API_KEY and STREAMSEARCH_URL.
Claude Desktop / any MCP client: command `python -m streamsearch.mcp_server`."""
import os

from mcp.server.fastmcp import FastMCP

from streamsearch.sdk import StreamSearch
from streamsearch.tools import run_tool


def build_server(client: StreamSearch) -> FastMCP:
    server = FastMCP("streamsearch")

    @server.tool()
    def search_documents(query: str, top_k: int = 5, source: str | None = None) -> dict:
        """Search authorised StreamSearch records and return titles, snippets and source urls."""
        return run_tool(client, "search_documents", {"query": query, "top_k": top_k, "source": source})

    @server.tool()
    def get_document(document_id: str) -> dict:
        """Fetch one document's full content if the API key may read it."""
        return run_tool(client, "get_document", {"document_id": document_id})

    @server.tool()
    def get_source_status() -> dict:
        """List registered data sources and their status."""
        return run_tool(client, "get_source_status", {})

    @server.tool()
    def search_latest_updates(query: str, days: int = 7, top_k: int = 5) -> dict:
        """Search records updated in the last N days, favouring recent ones."""
        return run_tool(client, "search_latest_updates", {"query": query, "days": days, "top_k": top_k})

    return server


def main() -> None:
    client = StreamSearch(os.environ["STREAMSEARCH_API_KEY"], os.getenv("STREAMSEARCH_URL", "http://localhost:8000"))
    build_server(client).run()


if __name__ == "__main__":
    main()
