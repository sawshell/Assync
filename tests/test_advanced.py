import asyncio
import json
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

from aiohttp import web
from aiohttp.test_utils import TestServer

from crawler import AdvancedCrawler, SitemapParser


class AdvancedTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.hits = Counter()
        app = web.Application()
        app.router.add_get('/{path:.*}', self.site)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        self.base = str(server.make_url('/'))
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)

    async def site(self, request):
        self.hits[request.path] += 1
        if request.path == '/robots.txt':
            return web.Response(text='User-agent: *\nDisallow: /private')
        if request.path in ('/map', '/nested'):
            paths = ['nested', 'bad'] if request.path == '/map' else ['map', 'list']
            entries = ''.join(f'<sitemap><loc>{self.base}{path}</loc></sitemap>' for path in paths)
            return web.Response(text=f'<sitemapindex>{entries}</sitemapindex>')
        if request.path == '/bad':
            return web.Response(text='<urlset>')
        if request.path == '/list':
            entries = ''.join(f'<url><loc>{self.base}{p}</loc></url>' for p in ['a', 'a', 'private', 'skip', 'missing'])
            return web.Response(text=f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{entries}'
                                     '<url><loc>https://outside.test/</loc></url></urlset>')
        if request.path == '/missing':
            raise web.HTTPNotFound()
        return web.Response(text='<title>Book</title><a href="/b">next</a>')

    async def test_nested_maps_cycles_and_scope(self):
        client = AdvancedCrawler(rate_limit=1000)
        self.addAsyncCleanup(client.close)
        parser = SitemapParser(client)
        with self.assertLogs('src.async_crawler', level='WARNING'):
            links = await parser.fetch_sitemap(self.base + 'map')
        self.assertEqual(links, [self.base + p for p in ['a', 'private', 'skip', 'missing']])
        self.assertIn(self.base + 'bad', parser.errors)
        self.assertEqual(self.hits['/map'], 1)

    async def test_stats_filters_and_reports(self):
        client = AdvancedCrawler(sitemap_url=self.base + 'list', rate_limit=1000, exclude_patterns=['skip'])
        self.addAsyncCleanup(client.close)
        with self.assertLogs('src.async_crawler', level='WARNING'):
            await client.crawl()
        stats = client.get_stats()
        self.assertEqual((stats['total_pages'], stats['successful'], stats['failed'], stats['blocked']), (3, 2, 1, 1))
        self.assertEqual(stats['top_domains'], {'127.0.0.1': 2})
        self.assertEqual(stats['status_codes'], {'200': 4, '404': 1})
        self.assertEqual(self.hits['/private'] + self.hits['/skip'], 0)
        client.export_to_html_report(self.path / 'report.html')
        self.assertIn('<meter', (self.path / 'report.html').read_text(encoding='utf-8'))
        await client.crawl(max_pages=0)
        self.assertEqual(client.get_stats()['total_pages'], 0)

    async def test_cli_overrides_config(self):
        config = self.path / 'config.json'
        config.write_text(json.dumps({'start_urls': [self.base + 'a'], 'max_pages': 10, 'rate_limit': 1000}))
        process = await asyncio.create_subprocess_exec(
            sys.executable, '-X', 'utf8', 'crawler.py', '--config', str(config), '--max-pages', '1',
            '--output', str(self.path / 'pages.json'), '--stats', str(self.path / 'stats.json'),
            '--report', str(self.path / 'report.html'), '--log-file', str(self.path / 'run.log'),
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        output, stderr = await asyncio.wait_for(process.communicate(), 15)
        self.assertEqual(process.returncode, 0, stderr.decode())
        self.assertEqual(json.loads(output)['successful'], 1)
        self.assertEqual(len(json.loads((self.path / 'pages.json').read_bytes())), 1)
        self.assertEqual(json.loads((self.path / 'stats.json').read_bytes()), json.loads(output))
        self.assertIn('time', json.loads((self.path / 'run.log').read_bytes().splitlines()[0]))
        self.assertFalse(self.hits['/b'])
