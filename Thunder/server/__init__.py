
from aiohttp import web


def __getattr__(name):
    # Lazy: a module-level import closes the file_properties -> server -> stream_routes cycle.
    if name == "routes":
        from .stream_routes import routes as _routes
        return _routes
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


async def web_server():
    from .hls_fallback import cleanup_hls_jobs, routes as hls_routes
    from .stream_routes import routes

    web_app = web.Application(client_max_size=50 * 1024 * 1024)
    # HLS routes must precede stream_routes' catch-all /{path:.+} handler.
    web_app.add_routes(hls_routes)
    web_app.add_routes(routes)
    web_app.on_cleanup.append(cleanup_hls_jobs)
    return web_app
