import asyncio
import csv
import json
import logging
from collections import Counter
from datetime import datetime
from pathlib import Path
from time import perf_counter

import aiofiles
import aiosqlite
from aiohttp import web

from src.async_crawler import AsyncCrawler, RetryStrategy
from src.storage import FIELDS, CSVStorage, JSONStorage, SQLiteStorage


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
            # В первом задании измеряем только время ожидания ответов учебного сервера.
            crawler = AsyncCrawler(max_concurrent=5, respect_robots=False, requests_per_second=1000)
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


async def crawl_demo() -> None:
    """Начинает с главной страницы учебного сайта и сохраняет результаты обхода в файл."""
    pages = {
        "/": '<title>Библиотека</title><a href="/books">Книги</a>'
             '<a href="/news">Новости</a><a href="/missing">Архив</a>'
             '<a href="/private">Личный кабинет</a><a href="https://example.org/">Другой сайт</a>',
        "/books": '<title>Книги</title><a href="/python">Учебник Python</a>',
        "/news": '<title>Новости</title><a href="/python#intro">Новинка</a><a href="/">Главная</a>',
        "/python": '<title>Учебник Python</title><p>Введение</p><a href="/chapter">Первая глава</a>',
        "/chapter": '<title>Первая глава</title>',
        "/private": '<title>Личный кабинет</title>',
    }

    async def library(request: web.Request) -> web.Response:
        """Отвечает с небольшой задержкой, чтобы было видно, как меняется очередь."""
        await asyncio.sleep(0.25)
        if request.path not in pages:
            raise web.HTTPNotFound()
        return web.Response(text=pages[request.path], content_type="text/html")

    app = web.Application()
    app.router.add_get("/{path:.*}", library)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    crawler = AsyncCrawler(max_concurrent=3, max_per_domain=2, max_depth=2,
                           respect_robots=False, requests_per_second=1000)
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        host, port = runner.addresses[0]
        results = await crawler.crawl([f"http://{host}:{port}/"], exclude_patterns=[r"/private"])
        report = {
            "stats": crawler.get_stats(), "depths": crawler.depths,
            "visited_urls": sorted(crawler.visited_urls), "failed_urls": crawler.failed_urls,
            "processed_urls": results,
        }
        path = Path("reports/day3/crawl.json")
        path.parent.mkdir(parents=True, exist_ok=True)
        async with aiofiles.open(path, "w", encoding="utf-8") as output:
            await output.write(json.dumps(report, ensure_ascii=False, indent=2))
        print(f"Результаты обхода: {path}")
    finally:
        await crawler.close()
        await runner.cleanup()


async def politeness_demo() -> None:
    """Показывает, какие страницы бот пропустил и какие запросы действительно дошли до сайта."""
    received = []

    async def site(request: web.Request) -> web.Response:
        """Просит бота делать паузы и открывает для него только одну страницу личного кабинета."""
        received.append(request.path)
        if request.path == "/robots.txt":
            return web.Response(text=(
                "User-agent: MyBot\nDisallow: /private/\nAllow: /private/help\nCrawl-delay: 0.6\n"
            ))
        if request.path == "/":
            return web.Response(content_type="text/html", text=(
                '<a href="/books">Книги</a><a href="/private/profile">Профиль</a>'
                '<a href="/private/help">Справка</a>'
            ))
        return web.Response(text="Страница библиотеки", content_type="text/html")

    app = web.Application()
    app.router.add_get("/{path:.*}", site)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    crawler = AsyncCrawler(max_concurrent=5, requests_per_second=2, respect_robots=True,
                           min_delay=0.5, jitter=0.05, user_agent="MyBot/1.0")
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        host, port = runner.addresses[0]
        await crawler.crawl([f"http://{host}:{port}/"])
        stats = crawler.get_stats()
        print("Сервер получил:", ", ".join(received))
        print("Пропустили по правилам сайта:", ", ".join(sorted(crawler.blocked_urls)))
        print(f"Запросов за последнюю секунду: {stats['requests_per_second']}. "
              f"Средняя пауза: {stats['average_delay']:.3f} с. Запретов: {stats['blocked']}.")
    finally:
        await crawler.close()
        await runner.cleanup()


async def retry_demo() -> None:
    """Сравнивает, сколько раз клиент обратился к каждой странице и какие ошибки удалось пережить."""
    hits = Counter()
    responses = {"/busy": [503, 503], "/rate": [429], "/broken": [500, 500],
                 "/gone": [404], "/private": [403], "/login": [401], "/slow": []}

    async def site(request: web.Request) -> web.Response:
        """Сначала выдаёт запланированные ошибки, а после них возвращает обычную страницу."""
        path = request.path
        hits[path] += 1
        if path == "/robots.txt":
            return web.Response(text="User-agent: *\nAllow: /\n")
        if path == "/":
            links = ''.join(f'<a href="{address}">{address}</a>' for address in responses)
            return web.Response(text=links, content_type="text/html")
        if path == "/slow" and hits[path] == 1:
            await asyncio.sleep(0.35)
        if hits[path] <= len(responses[path]):
            return web.Response(status=responses[path][hits[path] - 1])
        return web.Response(text="Страница открылась", content_type="text/html")

    app = web.Application()
    app.router.add_get("/{path:.*}", site)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    strategy = RetryStrategy(max_retries=3, backoff_base=0.1)
    crawler = AsyncCrawler(retry_strategy=strategy, read_timeout=0.15, total_timeout=2,
                           requests_per_second=30, max_concurrent=3)
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        host, port = runner.addresses[0]
        pages = await crawler.crawl([f"http://{host}:{port}/"])
        report = {"stats": crawler.get_stats(), "attempts_by_path": dict(hits),
                  "errors": strategy.history, "failed_urls": crawler.failed_urls,
                  "processed_urls": sorted(pages)}
        path = Path("reports/day5/errors.json")
        path.parent.mkdir(parents=True, exist_ok=True)
        async with aiofiles.open(path, "w", encoding="utf-8") as output:
            await output.write(json.dumps(report, ensure_ascii=False, indent=2))
        print("Запросы к серверу:", dict(hits))
        print("Ошибки по типам:", report["stats"]["errors_by_type"])
        print(f"Успешных повторов: {report['stats']['successful_retries']}. "
              f"Среднее время повтора: {report['stats']['average_retry_time']:.3f} с.")
        print(f"Отчёт об ошибках: {path}")
    finally:
        await crawler.close()
        await runner.cleanup()


async def read_saved_pages(folder: Path) -> dict:
    """Открывает три готовых файла и возвращает записи в одинаковом виде для сравнения."""
    def read_files():
        """Читает небольшую учебную выгрузку. На время чтения другие задачи могут продолжать работу."""
        with (folder / 'pages.json').open(encoding='utf-8') as source:
            pages = json.load(source)
        with (folder / 'pages.csv').open(encoding='utf-8-sig', newline='') as source:
            return pages, list(csv.DictReader(source))

    pages, csv_rows = await asyncio.to_thread(read_files)
    async with aiosqlite.connect(folder / 'pages.db') as db:
        db.row_factory = aiosqlite.Row
        async with db.execute(f"SELECT {', '.join(FIELDS)} FROM pages") as cursor:
            db_rows = [dict(row) async for row in cursor]
    # В ячейках таблицы ссылки и описание хранятся как текст. Вернём им прежний вид.
    for row in csv_rows + db_rows:
        row['links'] = json.loads(row['links'])
        row['metadata'] = json.loads(row['metadata'])
        row['status_code'] = int(row['status_code'])
    return {'JSON': pages, 'CSV': csv_rows, 'SQLite': db_rows}


async def storage_demo() -> None:
    """Один раз обходит каталог из Дня 2 и проверяет, что все три копии совпадают с оригиналом."""
    from src.parser_demo import PAGES, page as catalog_page

    folder = Path('reports/day6') / datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    stores = [JSONStorage(folder / 'pages.json'), CSVStorage(folder / 'pages.csv', encoding='utf-8-sig'),
              SQLiteStorage(folder / 'pages.db')]
    app = web.Application()
    for path in PAGES:
        app.router.add_get(path, catalog_page)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    crawler = AsyncCrawler(storage=stores, requests_per_second=20)
    try:
        await web.TCPSite(runner, '127.0.0.1', 0).start()
        host, port = runner.addresses[0]
        pages = await crawler.crawl([f'http://{host}:{port}/catalog/'])
    finally:
        await crawler.close()
        await runner.cleanup()
    print(f'Папка с результатами: {folder}')
    print('Записано:', dict(crawler.saved_counts))
    if crawler.storage_errors or not pages:
        print('Не удалось получить полную выгрузку:', crawler.storage_errors)
        return
    expected = [{field: pages[url][field] for field in FIELDS} for url in sorted(pages)]
    for name, rows in (await read_saved_pages(folder)).items():
        if sorted(rows, key=lambda row: row['url']) != expected:
            raise ValueError(f'Данные в {name} отличаются от загруженных страниц')
        print(f'{name}: прочитано {len(rows)}, все поля совпадают. Заголовки:',
              ', '.join(row['title'] for row in rows))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    asyncio.run(main())
