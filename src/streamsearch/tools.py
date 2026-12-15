"""Tool definitions shared by the Groq agent and the MCP server. Every call goes through the SDK,
so the caller's API key and permissions apply. Neither the LLM nor MCP can reach the indexes directly."""
from datetime import date, timedelta

from streamsearch.sdk import StreamSearch, StreamSearchError

TOOLS = [
    {"name": "search_documents",
     "description": "Search authorised StreamSearch records (GitHub issues, Q&A, feeds). Returns titles, snippets, urls.",
     "parameters": {"type": "object", "properties": {
         "query": {"type": "string"}, "top_k": {"type": "integer", "description": "1-10, default 5"},
         "source": {"type": "string", "description": "optional source filter, e.g. github"}},
         "required": ["query"]}},
    {"name": "get_document",
     "description": "Fetch one document's full content by document_id, if the caller may read it.",
     "parameters": {"type": "object", "properties": {"document_id": {"type": "string"}},
                    "required": ["document_id"]}},
    {"name": "get_source_status",
     "description": "List registered data sources and their status.",
     "parameters": {"type": "object", "properties": {}}},
    {"name": "search_latest_updates",
     "description": "Search only records updated in the last N days, favouring recent ones.",
     "parameters": {"type": "object", "properties": {
         "query": {"type": "string"}, "days": {"type": "integer", "description": "default 7"},
         "top_k": {"type": "integer"}}, "required": ["query"]}},
]


def _trim(response) -> dict:
    return {"results": [{"document_id": r.document_id, "title": r.title, "source": r.source, "url": r.url,
                         "snippet": r.snippet, "updated": r.source_updated_at} for r in response.results]}


def run_tool(client: StreamSearch, name: str, args: dict) -> dict:
    try:
        if name == "search_documents":
            source = [args["source"]] if args.get("source") else None
            return _trim(client.search(str(args["query"]), top_k=max(1, min(int(args.get("top_k", 5)), 10)), source=source))
        if name == "search_latest_updates":
            since = date.today() - timedelta(days=int(args.get("days", 7)))
            return _trim(client.search(str(args["query"]), top_k=max(1, min(int(args.get("top_k", 5)), 10)),
                                       date_from=since, recency_weight=0.3))
        if name == "get_document":
            doc = client.get_document(str(args["document_id"]))
            return {**doc, "content": doc["content"][:4000]}
        if name == "get_source_status":
            return {"sources": client.list_sources()}
        return {"error": f"unknown tool {name}"}
    except StreamSearchError as exc:
        return {"error": str(exc)}
    except (KeyError, ValueError, TypeError) as exc:
        return {"error": f"bad arguments: {exc}"}
