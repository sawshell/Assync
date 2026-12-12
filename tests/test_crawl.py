import asyncio
import unittest
from collections import Counter

from aiohttp import web
from aiohttp.test_utils import TestServer

from src.async_crawler import AsyncCrawler, CrawlerQueue, SemaphoreManager


class CrawlTests(unittest.IsolatedAsyncioTestCase):
    async def test_queue_priority_order_and_stats(self):
        queue = CrawlerQueue()
        queue.add_url('last')
        queue.add_url('first', 2)
        queue.add_url('second', 2)
        self.assertFalse(queue.add_url('first'))
        self.assertEqual(await queue.get_next(), 'first')
        queue.mark_processed('first')
        self.assertEqual(await queue.get_next(), 'second')
        queue.mark_failed('second', '404')
        self.assertEqual(queue.get_stats(), dict(queued=1, active=0, processed=1, failed=1))
        self.assertEqual(await queue.get_next(), 'last')
        self.assertIsNone(await queue.get_next())
        self.assertFalse(queue.add_url('second'))

    async def test_both_request_limits(self):
        manager = SemaphoreManager(max_concurrent=3, max_per_domain=2)
        active = Counter()
        peaks = Counter()
        totals = []

        async def request(host):
            async with manager.slot('https://' + host):
                active[host] += 1
                totals.append(manager.active_tasks)
                peaks[host] = max(peaks[host], active[host])
                await asyncio.sleep(0.01)
                active[host] -= 1

        await asyncio.gather(*(request(host) for host in ['a.test'] * 4 + ['b.test'] * 4))
        self.assertEqual(max(totals), 3)
        self.assertEqual(max(peaks.values()), 2)
        self.assertEqual(manager.active_tasks, 0)

    async def test_limits_filters_cycles_and_new_run(self):
        hits = Counter()
        links = {
            '/': ['/a', '/b', '/a#top', '/skip', '/other', 'https://outside.test/a'],
            '/a': ['/', '/c'], '/b': ['/c#intro'], '/c': ['/deep'], '/deep': [],
        }

        async def page(request):
            hits[request.path] += 1
            html = ''.join(f'<a href="{link}">link</a>' for link in links[request.path])
            return web.Response(text=html, content_type='text/html')

        app = web.Application()
        app.router.add_get('/{path:.*}', page)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        root = str(server.make_url('/'))
        crawler = AsyncCrawler(max_depth=2, max_per_domain=1, respect_robots=False, requests_per_second=1000)
        self.addAsyncCleanup(crawler.close)
        options = dict(include_patterns=[r'/(a|b|c|skip|deep)?$'], exclude_patterns=['skip'])
        results = await crawler.crawl([root, root], **options)
        self.assertEqual(hits, {'/': 1, '/a': 1, '/b': 1, '/c': 1})
        self.assertEqual(crawler.visited_urls, set(results))
        self.assertEqual(crawler.depths[root + 'c'], 2)
        self.assertEqual(crawler.get_stats()['processed'], 4)
        self.assertGreater(crawler.get_stats()['pages_per_second'], 0)
        limited = await crawler.crawl([root], max_pages=2, **options)
        self.assertEqual(len(limited), 2)
        self.assertEqual(len(results), 4)
        self.assertEqual(len(crawler.visited_urls), 2)
        self.assertEqual(crawler.get_stats()['queued'], 2)

    async def test_failure_counts_towards_page_budget(self):
        async def missing(request):
            raise web.HTTPNotFound()

        app = web.Application()
        app.router.add_get('/', missing)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        crawler = AsyncCrawler(max_depth=0, respect_robots=False)
        self.addAsyncCleanup(crawler.close)
        root = str(server.make_url('/'))
        with self.assertLogs('src.async_crawler', level='INFO'):
            result = await crawler.crawl([root, root + 'other'], max_pages=1)
        self.assertEqual(result, {})
        self.assertIn('404', crawler.failed_urls[root])
        self.assertEqual(crawler.get_stats()['queued'], 1)
        self.assertEqual(crawler.get_stats()['failed'], 1)
        self.assertEqual(crawler.get_stats()['requests'], 0)
