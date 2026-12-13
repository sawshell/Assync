import asyncio
import csv
import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock

import aiosqlite
from aiohttp import web
from aiohttp.test_utils import TestServer

from src.async_crawler import AsyncCrawler
from src.crawler_demo import read_saved_pages
from src.storage import CSVStorage, DataStorage, JSONStorage, SQLiteStorage


class StorageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.page = {'url': 'https://example.test/', 'title': 'A, "B"', 'text': 'one\ntwo\n\u041a\u043d\u0438\u0433\u0430',
                     'links': ['https://example.test/a?b=1&c=2'], 'metadata': {'description': 'a, b'},
                     'crawled_at': datetime.now(timezone.utc), 'status_code': 201, 'content_type': 'text/html'}

    async def test_parallel_saves_reopen_and_round_trip(self):
        expected = []
        for start in (0, 5):
            rows = [dict(self.page, url=f'https://example.test/{n}') for n in range(start, start + 5)]
            for store in (JSONStorage(self.folder / 'pages.json'),
                          CSVStorage(self.folder / 'pages.csv', encoding='utf-8-sig'),
                          SQLiteStorage(self.folder / 'pages.db')):
                try:
                    await asyncio.gather(*(store.save(row) for row in rows))
                finally:
                    await store.close()
            expected.extend(dict(row, crawled_at=row['crawled_at'].isoformat()) for row in rows)
        for name, rows in (await read_saved_pages(self.folder)).items():
            self.assertEqual(sorted(rows, key=lambda r: r['url']), expected, name)

    async def test_json_lines_and_csv_encoding(self):
        lines = JSONStorage(self.folder / 'pages.jsonl')
        table = CSVStorage(self.folder / 'book.csv', encoding='cp1251')
        try:
            for _ in range(2):
                await lines.save(self.page)
                await table.save({'text': self.page['text'], 'title': self.page['title']})
        finally:
            await lines.close()
            await table.close()
        rows = lines.path.read_text(encoding='utf-8').splitlines()
        self.assertEqual(len(rows), 2)
        self.assertEqual(json.loads(rows[0])['metadata'], self.page['metadata'])
        with table.path.open(encoding='cp1251', newline='') as stream:
            self.assertEqual([r['text'] for r in csv.DictReader(stream)], [self.page['text']] * 2)

    async def test_append_without_final_newline(self):
        lines = JSONStorage(self.folder / 'pages.jsonl')
        table = CSVStorage(self.folder / 'pages.csv', encoding='utf-8-sig')
        lines.path.write_bytes(b'{"title":"first"}')
        table.path.write_text('title\nfirst', encoding='utf-8-sig')
        try:
            for store in (lines, table):
                await store.save({'title': 'second'})
                await store.save({'title': 'third'})
        finally:
            await lines.close()
            await table.close()
        expected = [{'title': name} for name in ('first', 'second', 'third')]
        self.assertEqual([json.loads(line) for line in lines.path.read_text().splitlines()], expected)
        with table.path.open(encoding='utf-8-sig', newline='') as stream:
            self.assertEqual(list(csv.DictReader(stream)), expected)

    async def test_sqlite_batch_is_atomic(self):
        store = SQLiteStorage(self.folder / 'pages.db')
        await store.init_db()
        try:
            with self.assertRaises(sqlite3.IntegrityError):
                await store.save_many([self.page, dict(self.page, url=None)])
            await store.save_many([self.page, dict(self.page, url='https://example.test/2')])
        finally:
            await store.close()
        async with aiosqlite.connect(store.path) as db:
            self.assertEqual(await db.execute_fetchall('SELECT count(*) FROM pages'), [(2,)])
            self.assertGreaterEqual(len(await db.execute_fetchall('PRAGMA index_list(pages)')), 2)

    async def test_storage_errors_do_not_restart_download_or_other_writes(self):
        hits = []

        async def page(request):
            hits.append(request.path)
            return web.Response(status=201, text='<title>A</title><a href="/b">B</a>', content_type='text/html')

        app = web.Application()
        app.router.add_get('/{path:.*}', page)
        server = TestServer(app)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        flaky = AsyncMock(spec=DataStorage)
        flaky.save.side_effect = [OSError('busy'), None, None]
        broken = AsyncMock(spec=DataStorage)
        broken.save.side_effect = OSError('disk full')
        output = JSONStorage(self.folder / 'pages.json')
        client = AsyncCrawler(storage=[flaky, broken, output], respect_robots=False,
                              requests_per_second=1000, storage_retries=1)
        try:
            with self.assertLogs('src.async_crawler', level='WARNING'):
                pages = await client.crawl([str(server.make_url('/'))])
        finally:
            await client.close()
        self.assertEqual(hits, ['/', '/b'])
        self.assertEqual(len(pages), 2)
        self.assertFalse(client.failed_urls)
        self.assertEqual(len(client.storage_errors), 2)
        self.assertEqual(flaky.save.await_count, 3)
        self.assertEqual(broken.save.await_count, 4)
        broken.close.assert_awaited_once()
        self.assertIsInstance(flaky.save.await_args.args[0]['crawled_at'], datetime)
        rows = json.loads(output.path.read_text(encoding='utf-8'))
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]['status_code'], 201)
        self.assertEqual(rows[0]['content_type'], 'text/html')
