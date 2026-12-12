import asyncio
import json
import logging

from aiohttp import web

from src.async_crawler import AsyncCrawler


PAGES = {
    "/catalog/": """
        <title>Catalog</title><meta name="description" content="A local catalog">
        <main><h1>Books</h1><p>Choose a book from the catalog.</p>
        <a href="python">Python</a><a href="/about">About</a>
        <img src="cover.png" alt="Book cover"></main>
    """,
    "/catalog/python": """
        <title>Learn Python</title><main><h1>Learn Python</h1><h2>Chapters</h2>
        <ol><li>Functions</li><li>Async I/O</li></ol><a href="./">Back to catalog</a></main>
    """,
    "/about": """
        <title>About</title><main><h1>About the catalog</h1>
        <table><tr><th>Topic</th><th>Books</th></tr><tr><td>Python</td><td>1</td></tr></table>
        <a href="/catalog/">Catalog</a></main>
    """,
}


async def page(request: web.Request) -> web.Response:
    return web.Response(text=PAGES[request.path], content_type="text/html")


async def main() -> None:
    app = web.Application()
    for path in PAGES:
        app.router.add_get(path, page)

    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    crawler = AsyncCrawler(max_concurrent=3, respect_robots=False, requests_per_second=1000)
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        host, port = runner.addresses[0]
        urls = [f"http://{host}:{port}{path}" for path in PAGES]
        pages = await asyncio.gather(*(crawler.fetch_and_parse(url) for url in urls))
        summary = [
            {
                "url": data["url"],
                "title": data["title"],
                "headings": data["headings"],
                "text_length": len(data["text"]),
                "links_count": len(data["links"]),
                "links": data["links"],
                "images_count": len(data["images"]),
            }
            for data in pages
        ]
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    finally:
        await crawler.close()
        await runner.cleanup()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    asyncio.run(main())
