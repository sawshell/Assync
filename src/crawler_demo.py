import asyncio
import logging
from time import perf_counter

from aiohttp import web

from src.async_crawler import AsyncCrawler


async def page(request: web.Request) -> web.Response:
    """Отвечает с задержкой. Шестая страница возвращает ошибку 404."""
    page_id = int(request.match_info["page_id"])
    # Пока этот обработчик ждёт, сервер может принимать другие запросы.
    await asyncio.sleep(0.2 * page_id)
    if page_id == 6:
        raise web.HTTPNotFound()
    return web.Response(text=f"Page {page_id}")


async def main() -> None:
    """Сравнивает загрузку страниц по очереди и одновременно на локальном сервере."""
    app = web.Application()
    app.router.add_get(r"/pages/{page_id:\d+}", page)
    # runner подготавливает и останавливает сервер. Статусы запросов пишет сам клиент.
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        # Сервер доступен только на этом компьютере, а порт 0 просит систему выбрать свободный порт.
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        host, port = runner.addresses[0]
        urls = [f"http://{host}:{port}/pages/{index}" for index in range(1, 7)]

        times = []
        for concurrent in (False, True):
            # Для каждого замера создаём новый клиент, чтобы не брать соединения из прошлого запуска.
            crawler = AsyncCrawler(max_concurrent=5)
            mode = "Concurrent" if concurrent else "Sequential"
            logging.info("%s downloads", mode)
            try:
                started = perf_counter()
                if concurrent:
                    results = await crawler.fetch_urls(urls)
                else:
                    results = {}
                    for url in urls:
                        # Ждём завершения этого запроса, прежде чем начать следующий.
                        results.update(await crawler.fetch_urls([url]))
                elapsed = perf_counter() - started
                times.append(elapsed)
                logging.info("%s: %d/%d pages in %.2f s", mode, len(results), len(urls), elapsed)
            finally:
                await crawler.close()

        logging.info("Speedup: %.2fx", times[0] / times[1])
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    asyncio.run(main())
