import asyncio
import unittest
from time import perf_counter
from unittest.mock import AsyncMock, patch

from aiohttp import web
from aiohttp.test_utils import TestServer

from src.async_crawler import AsyncCrawler, RateLimiter, RobotsBlocked, RobotsParser


class RateLimiterTests(unittest.IsolatedAsyncioTestCase):
    async def test_concurrent_requests_are_spaced(self):
        limiter = RateLimiter(25)
        times = []

        async def send():
            await limiter.acquire('one.test')
            times.append(perf_counter())

        await asyncio.gather(send(), send(), send())
        for first, second in zip(times, times[1:]):
            self.assertGreaterEqual(second - first, 0.038)
        self.assertEqual(limiter.get_stats()['total_requests'], 3)

    async def test_per_domain_and_global_limits(self):
        for separate in (True, False):
            limiter = RateLimiter(2, per_domain=separate, min_delay=0.6, jitter=0.1)
            with patch('src.async_crawler.perf_counter', side_effect=[1, 1, 2, 4]), \
                    patch('src.async_crawler.random.uniform', return_value=0.05), \
                    patch('src.async_crawler.asyncio.sleep', new_callable=AsyncMock) as sleep:
                await limiter.acquire('one.test')
                await limiter.acquire('two.test')
                if separate:
                    sleep.assert_not_awaited()
                else:
                    sleep.assert_awaited_once()
                    self.assertAlmostEqual(sleep.await_args.args[0], 0.65)
                    self.assertEqual(limiter.get_stats()['requests_per_second'], 0)


class PolitenessTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.hits = []
        self.rules = ('User-agent: *\nDisallow: /other\n\nUser-agent: MyBot\n'
                      'Disallow: /private/\nAllow: /private/help\nCrawl-delay: 0.06\n')
        app = web.Application()
        app.router.add_get('/{path:.*}', self.site)
        self.server = TestServer(app)
        await self.server.start_server()
        self.addAsyncCleanup(self.server.close)
        self.root = str(self.server.make_url('/'))
        self.client = AsyncCrawler(user_agent='MyBot/1.0', requests_per_second=1000, backoff_base=0.04)
        self.addAsyncCleanup(self.client.close)

    async def site(self, request):
        self.hits.append((request.path, request.headers['User-Agent'], perf_counter()))
        if request.path == '/robots.txt':
            return web.Response(text=self.rules)
        if request.path == '/redirect':
            raise web.HTTPFound('/private/profile')
        if request.path == '/retry' and len(self.hits) < 4:
            raise web.HTTPServiceUnavailable()
        if request.path == '/':
            return web.Response(text='<a href="/private/profile">Profile</a><a href="/private/help">Help</a>')
        return web.Response(text='ok')

    async def test_specific_rules_and_cache(self):
        parser = RobotsParser()
        await asyncio.gather(*(parser.fetch_robots(self.root + path) for path in ('a', 'b', 'c')))
        self.assertEqual(len(self.hits), 1)
        self.assertFalse(parser.can_fetch(self.root + 'other'))
        self.assertTrue(parser.can_fetch(self.root + 'other', 'MyBot/1.0'))
        self.assertFalse(parser.can_fetch(self.root + 'private/profile', 'MyBot/1.0'))
        self.assertTrue(parser.can_fetch(self.root + 'private/help', 'MyBot/1.0'))
        self.assertEqual(parser.get_crawl_delay('MyBot/1.0'), 0.06)

    async def test_crawl_never_contacts_blocked_page(self):
        with self.assertLogs('src.async_crawler', level='WARNING') as logs:
            pages = await self.client.crawl([self.root])
        self.assertIn('private/profile', '\n'.join(logs.output))
        self.assertEqual(len(pages), 2)
        self.assertEqual([hit[0] for hit in self.hits], ['/robots.txt', '/', '/private/help'])
        self.assertTrue(all(hit[1] == 'MyBot/1.0' for hit in self.hits))
        stats = self.client.get_stats()
        self.assertEqual((stats['processed'], stats['blocked'], stats['failed']), (2, 1, 0))
        self.assertGreaterEqual(stats['average_delay'], 0.059)
        self.assertGreaterEqual(self.hits[2][2] - self.hits[1][2], 0.05)

    async def test_redirect_cannot_skip_rules(self):
        with self.assertLogs('src.async_crawler', level='WARNING'):
            with self.assertRaises(RobotsBlocked):
                await self.client.fetch_url(self.root + 'redirect')
        self.assertEqual([hit[0] for hit in self.hits], ['/robots.txt', '/redirect'])

    async def test_retry_backoff(self):
        self.rules = 'User-agent: *\nAllow: /'
        with self.assertLogs('src.async_crawler', level='WARNING'):
            self.assertEqual(await self.client.fetch_url(self.root + 'retry'), 'ok')
        times = [hit[2] for hit in self.hits if hit[0] == '/retry']
        self.assertEqual(len(times), 3)
        self.assertGreaterEqual(times[1] - times[0], 0.039)
        self.assertGreaterEqual(times[2] - times[1], 0.079)
        self.assertEqual(self.client.get_stats()['total_requests'], 4)
