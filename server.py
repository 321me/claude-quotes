"""Claude quotes web server: exposes the read-only tastytrade tools in core.py to Claude
over MCP. Requests must carry "Authorization: Bearer <CONNECTOR_KEY>"."""
from __future__ import annotations

import contextlib
import hmac
import os

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Mount, Route

import core

mcp = FastMCP(
    "Claude quotes (tastytrade, read-only)",
    stateless_http=True,
    json_response=True,
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)
mcp.tool()(core.get_quotes)
mcp.tool()(core.get_option_chain)
mcp.tool()(core.get_account_positions)
mcp.tool()(core.get_technicals)
mcp.tool()(core.get_events)


class KeyCheck(BaseHTTPMiddleware):
    """Only requests carrying the private connector key reach the tools."""

    async def dispatch(self, request: Request, call_next):
        if request.url.path in ("/", "/healthz"):
            return await call_next(request)
        key = os.environ.get("CONNECTOR_KEY", "")
        got = request.headers.get("authorization", "")
        if not key or not hmac.compare_digest(got.encode(), f"Bearer {key}".encode()):
            return JSONResponse({"error": "unauthorised"}, status_code=401)
        return await call_next(request)


async def health(_: Request):
    return PlainTextResponse("ok")


@contextlib.asynccontextmanager
async def lifespan(_app):
    async with mcp.session_manager.run():
        yield


mcp_app = mcp.streamable_http_app()  # serves the MCP endpoint at /mcp
app = Starlette(
    routes=[Route("/", health), Route("/healthz", health), Mount("/", app=mcp_app)],
    lifespan=lifespan,
)
app.add_middleware(KeyCheck)
