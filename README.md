# Claude quotes

A small read-only bridge so Claude can fetch live tastytrade quotes, option chains
and positions. It cannot place, change or cancel orders (no such code, and the
tastytrade token only has the "read" scope).

Hosted on Render. Settings on Render (Environment): TASTY_CLIENT_SECRET,
TASTY_REFRESH_TOKEN, CONNECTOR_KEY. Never commit any of them.

Start command: `uvicorn server:app --host 0.0.0.0 --port $PORT`
Claude connector URL: `https://<your-service>.onrender.com/mcp`
with request header `Authorization: Bearer <CONNECTOR_KEY>`.
