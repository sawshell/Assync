import asyncio
import socket
import unittest
from time import perf_counter

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer

from src.async_crawler import AsyncCrawler


class ShortTimeoutCrawler(AsyncCrawler):
    """Use a short read timeout so the test does not wait several seconds."""

    TIMEOUT = aiohttp.ClientTimeout(connect=5, sock_read=0.05)


class AsyncCrawlerTests(unittest.IsolatedAsyncioTestCase):
    """Test real HTTP requests against a local server with a fresh loop per test."""

    async def asyncSetUp(self) -> None:
        """Start a local server and register cleanup for both server and client."""
        # Track how many slow handlers overlap and the largest number observed.
        self.active = 0
        self.peak = 0
        # Save the transport objects to check whether requests share a connection.
        self.transports = []
        app = web.Application()
        app.router.add_get("/ok", self.ok)
        app.router.add_get("/empty", self.empty)
        app.router.add_get("/error", self.error)
        app.router.add_get("/slow/{name}", self.slow)
        self.server = TestServer(app)
        await self.server.start_server()
        self.addAsyncCleanup(self.server.close)
        self.crawler = AsyncCrawler(max_concurrent=2, respect_robots=False, requests_per_second=1000, max_retries=0)
        self.addAsyncCleanup(self.crawler.close)

    def url(self, path: str) -> str:
        return str(self.server.make_url(path))

    async def ok(self, request: web.Request) -> web.Response:
        self.transports.append(request.transport)
        return web.Response(text="Hello")

    async def empty(self, request: web.Request) -> web.Response:
        return web.Response(status=204)

    async def error(self, request: web.Request) -> web.Response:
        raise web.HTTPInternalServerError()

    async def slow(self, request: web.Request) -> web.Response:
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            await asyncio.sleep(0.15)
            return web.Response(text=request.match_info["name"])
        finally:
            self.active -= 1

    async def test_fetch_url_reuses_connection_and_logs_success(self) -> None:
        url = self.url("/ok")
        with self.assertLogs("src.async_crawler", level="INFO") as logs:
            self.assertEqual(await self.crawler.fetch_url(url), "Hello")
            self.assertEqual(await self.crawler.fetch_url(url), "Hello")
        self.assertIn(f"GET {url} started", logs.output[0])
        self.assertIn(f"GET {url} completed: HTTP 200", logs.output[1])
        self.assertIsNotNone(self.transports[0])
        self.assertIs(self.transports[0], self.transports[1])

    async def test_batch_keeps_only_successes_including_empty_text(self) -> None:
        ok, empty, missing, error = map(self.url, ("/ok", "/empty", "/missing", "/error"))
        with self.assertLogs("src.async_crawler", level="WARNING") as logs:
            result = await self.crawler.fetch_urls([ok, missing, empty, error, ok])
        self.assertEqual(result, {ok: "Hello", empty: ""})
        self.assertEqual(len(self.transports), 1)
        output = "\n".join(logs.output)
        self.assertIn(f"{missing} failed: ClientResponseError (HTTP 404)", output)
        self.assertIn(f"{error} failed: ClientResponseError (HTTP 500)", output)

    async def test_batch_handles_connection_error(self) -> None:
        # A local socket that is bound but not listening refuses the connection.
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            host, port = sock.getsockname()
            url = f"http://{host}:{port}/"
            with self.assertLogs("src.async_crawler", level="WARNING") as logs:
                self.assertEqual(await self.crawler.fetch_urls([url]), {})
        self.assertIn(f"{url} failed: ClientConnectorError", logs.output[0])

    async def test_read_timeout_does_not_stop_batch(self) -> None:
        crawler = ShortTimeoutCrawler(respect_robots=False, requests_per_second=1000, max_retries=0)
        self.addAsyncCleanup(crawler.close)
        slow, ok = self.url("/slow/timeout"), self.url("/ok")
        with self.assertLogs("src.async_crawler", level="WARNING") as logs:
            self.assertEqual(await crawler.fetch_urls([slow, ok]), {ok: "Hello"})
        self.assertIn(f"{slow} failed:", logs.output[0])
        self.assertIn("Timeout", logs.output[0])

    async def test_single_url_exposes_http_error(self) -> None:
        with self.assertLogs("src.async_crawler", level="WARNING"):
            with self.assertRaises(aiohttp.ClientResponseError) as error:
                await self.crawler.fetch_url(self.url("/missing"))
        self.assertEqual(error.exception.status, 404)

    async def test_concurrent_fetch_is_faster_and_respects_limit(self) -> None:
        urls = [self.url(f"/slow/{index}") for index in range(4)]

        start = perf_counter()
        sequential = {url: await self.crawler.fetch_url(url) for url in urls}
        sequential_time = perf_counter() - start
        self.assertEqual(self.peak, 1)

        start = perf_counter()
        concurrent = await self.crawler.fetch_urls(urls)
        concurrent_time = perf_counter() - start
        self.assertEqual(self.peak, 2)
        self.assertEqual(concurrent, sequential)
        self.assertLess(concurrent_time, sequential_time)

    async def test_close_releases_session(self) -> None:
        await self.crawler.close()  # No session has been created yet.
        await self.crawler.fetch_url(self.url("/ok"))
        session = self.crawler._session
        assert session is not None
        await self.crawler.close()
        self.assertTrue(session.closed)
        await self.crawler.close()
