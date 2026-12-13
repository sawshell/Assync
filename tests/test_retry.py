import asyncio
import unittest
from collections import Counter
from unittest.mock import AsyncMock, call, patch

import aiohttp
from aiohttp import web
from aiohttp.test_utils import TestServer

from src.async_crawler import (
    AsyncCrawler, NetworkError, ParseError, PermanentError, RetryStrategy, TransientError,
)


class RetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_timeout_backoff_and_statistics(self):
        strategy = RetryStrategy(backoff_base=0.1, backoff_factor=2)
        load = AsyncMock(side_effect=[asyncio.TimeoutError(), TransientError(), 'ok'])
        with patch('src.async_crawler.asyncio.sleep', new_callable=AsyncMock) as sleep:
            with self.assertLogs('src.async_crawler', level='INFO'):
                result = await strategy.execute_with_retry(load, 'https://example.test/')
        self.assertEqual(result, 'ok')
        self.assertEqual(sleep.await_args_list, [call(0.1), call(0.2)])
        stats = strategy.get_stats()
        self.assertEqual(stats['errors_by_type'], {'TransientError': 2})
        self.assertEqual(stats['successful_retries'], 1)
        self.assertEqual(stats['retries'], 2)

    async def test_network_budget_and_disabled_retries(self):
        for allowed, attempts in [([NetworkError], 2), ([], 1)]:
            strategy = RetryStrategy(retry_on=allowed, retry_limits={NetworkError: 1}, backoff_base=0)
            load = AsyncMock(side_effect=ConnectionRefusedError())
            with self.assertLogs('src.async_crawler'), self.assertRaises(ConnectionRefusedError):
                await strategy.execute_with_retry(load, 'https://example.test/')
            self.assertEqual(load.await_count, attempts)
            self.assertEqual(strategy.get_stats()['errors_by_type'], {'NetworkError': attempts})

    async def test_permanent_and_parse_errors_are_never_retried(self):
        strategy = RetryStrategy(retry_on=[PermanentError, ParseError])
        for kind in (PermanentError, ParseError):
            load = AsyncMock(side_effect=kind('error'))
            with self.assertLogs('src.async_crawler'), self.assertRaises(kind):
                await strategy.execute_with_retry(load, 'https://example.test/')
            load.assert_awaited_once()
        self.assertEqual(strategy.get_stats()['retries'], 0)

    async def test_rate_limit_respects_retry_after(self):
        strategy = RetryStrategy(backoff_base=0.5)
        error = aiohttp.ClientResponseError(request_info=unittest.mock.Mock(), history=(),
                                            status=429, headers={'Retry-After': '4'})
        with patch('src.async_crawler.asyncio.sleep', new_callable=AsyncMock) as sleep:
            with self.assertLogs('src.async_crawler'):
                await strategy.execute_with_retry(AsyncMock(side_effect=[error, 'ok']), 'url')
        sleep.assert_awaited_once_with(4)

    async def test_real_requests_and_no_nested_retries(self):
        hits = Counter()

        async def page(request):
            path = request.path
            hits[path] += 1
            if path == '/slow':
                if hits[path] == 1:
                    await asyncio.sleep(0.2)
                return web.Response(text='ok')
            if path == '/503' and hits[path] == 3:
                return web.Response(text='ok')
            return web.Response(status=int(path[1:]))

        app = web.Application()
        app.router.add_get('/{path}', page)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        strategy = RetryStrategy(max_retries=2, backoff_base=0.01)
        client = AsyncCrawler(respect_robots=False, requests_per_second=1000,
                              connect_timeout=1, read_timeout=0.08, total_timeout=2,
                              timeout_factor=2, retry_strategy=strategy)
        self.addAsyncCleanup(client.close)
        timeout = client._timeout(2)
        self.assertEqual((timeout.connect, timeout.sock_read, timeout.total), (2, 0.16, 4))
        with self.assertLogs('src.async_crawler'):
            pages = await client.fetch_urls([str(server.make_url('/' + p))
                                             for p in ('slow', '503', '404', '401', '403', '500')])
            outer = RetryStrategy(max_retries=1, backoff_base=0)
            with self.assertRaises(aiohttp.ClientResponseError):
                await outer.execute_with_retry(client.fetch_url, str(server.make_url('/502')))
        self.assertEqual(len(pages), 2)
        self.assertEqual(hits, {'/slow': 2, '/503': 3, '/404': 1, '/401': 1, '/403': 1, '/500': 2, '/502': 2})
        stats = client.get_stats()
        self.assertEqual(stats['errors_by_type'], {'TransientError': 5, 'PermanentError': 3})
        self.assertEqual(stats['successful_retries'], 2)
        self.assertEqual(stats['retries'], 4)
        self.assertGreater(stats['average_retry_time'], 0)
        self.assertEqual(stats['permanent_urls'], sorted(str(server.make_url('/' + p)) for p in ('401', '403', '404')))
