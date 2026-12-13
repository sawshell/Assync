import argparse
import asyncio
import gc
import json
import tracemalloc
from http.client import HTTPConnection
from pathlib import Path
from time import perf_counter
from urllib.parse import urlsplit

from aiohttp import web

from crawler import AdvancedCrawler, configure_logging, run
from src.async_crawler import HTMLParser


async def site(request):
    base = f'http://{request.host}'
    if request.path == '/robots.txt':
        return web.Response(text='User-agent: *\nDisallow: /private\n')
    if request.path == '/index.xml':
        xml = f'<sitemapindex><sitemap><loc>{base}/pages.xml</loc></sitemap></sitemapindex>'
        return web.Response(text=xml, content_type='application/xml')
    if request.path == '/pages.xml':
        urls = ''.join(f'<url><loc>{base}/{path}</loc></url>' for path in ('1', '2', 'private'))
        return web.Response(text=f'<urlset>{urls}</urlset>', content_type='application/xml')
    await asyncio.sleep(0.01)
    link = '<a href="/3">Next</a>' if request.path == '/1' else ''
    return web.Response(text=f'<title>Page {request.path}</title><main>Example{link}</main>',
                        content_type='text/html')


def sequential(urls):
    connection = HTTPConnection(urlsplit(urls[0]).netloc, timeout=5)
    parser = HTMLParser()
    pages = {}
    try:
        for url in urls:
            connection.request('GET', urlsplit(url).path)
            response = connection.getresponse()
            if response.status != 200:
                raise RuntimeError(response.status)
            pages[url] = parser._parse(response.read().decode(), url)
        return pages
    finally:
        connection.close()


async def benchmark(base):
    results = []
    for count in (100, 500, 1000):
        urls = [f'{base}/{n}' for n in range(count)]
        row = {'pages': count}
        for mode in ('sync', 'async'):
            gc.collect()
            tracemalloc.start()
            started = perf_counter()
            try:
                if mode == 'sync':
                    # The local HTTP server needs its event loop while this client waits.
                    pages = await asyncio.to_thread(sequential, urls)
                else:
                    client = AdvancedCrawler(urls, max_pages=count, max_depth=0, max_concurrent=10,
                                             respect_robots=False, rate_limit=100000)
                    try:
                        pages = await client.crawl()
                    finally:
                        await client.close()
                row[mode + '_seconds'] = round(perf_counter() - started, 3)
                row[mode + '_peak_mib'] = round(tracemalloc.get_traced_memory()[1] / 2**20, 2)
                if set(pages) != set(urls):
                    raise RuntimeError('Incomplete benchmark run')
                del pages
                if mode == 'async':
                    del client
            finally:
                tracemalloc.stop()
        row['speedup'] = round(row['sync_seconds'] / row['async_seconds'], 2)
        results.append(row)
        print(row, flush=True)
    path = Path('reports/day7/benchmark.json')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(results, indent=2), encoding='utf-8')


async def main(measure):
    app = web.Application()
    app.router.add_get('/{path:.*}', site)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner, '127.0.0.1', 0).start()
        host, port = runner.addresses[0]
        base = f'http://{host}:{port}'
        if measure:
            await benchmark(base)
        else:
            configure_logging('logs/day7.log', 'INFO')
            client = AdvancedCrawler.from_config('config.json', start_urls=[], sitemap_url=base + '/index.xml',
                                                 rate_limit=8, output='reports/day7/demo.jsonl')
            return await run(client, 'reports/day7/demo-stats.json', 'reports/day7/demo.html')
    finally:
        await runner.cleanup()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--benchmark', action='store_true')
    raise SystemExit(asyncio.run(main(parser.parse_args().benchmark)))
