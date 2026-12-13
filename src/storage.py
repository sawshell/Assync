import asyncio
import codecs
import csv
import io
import json
from abc import ABC, abstractmethod
from datetime import datetime
from pathlib import Path

import aiofiles
import aiosqlite


FIELDS = ('url', 'title', 'text', 'links', 'metadata', 'crawled_at', 'status_code', 'content_type')


def _row(data: dict) -> dict:
    row = dict(data)
    if isinstance(row.get('crawled_at'), datetime):
        row['crawled_at'] = row['crawled_at'].isoformat()
    return row


def _flat_row(data: dict) -> dict:
    row = _row(data)
    for key, value in row.items():
        if isinstance(value, (list, dict)):
            row[key] = json.dumps(value, ensure_ascii=False)
    return row


class DataStorage(ABC):
    @abstractmethod
    async def save(self, data: dict) -> None:
        ...

    @abstractmethod
    async def close(self) -> None:
        ...


class _FileStorage(DataStorage):
    def __init__(self, path):
        self.path = Path(path)
        self._lock = asyncio.Lock()
        self._file = None

    async def _needs_newline(self, encoding='utf-8'):
        # Inspect only the last character, even for large exports.
        encoder = codecs.getincrementalencoder(encoding)()
        encoder.encode('')  # Skip any byte order mark.
        newline = encoder.encode('\n')
        async with aiofiles.open(self.path, 'rb') as stream:
            size = await stream.seek(0, 2)
            if not size:
                return False
            await stream.seek(max(0, size - len(newline)))
            return await stream.read() != newline

    async def close(self) -> None:
        async with self._lock:
            if self._file is not None:
                await self._file.close()
                self._file = None

    async def _write(self, payload, restore=b''):
        position = await self._file.tell()
        try:
            await self._file.write(payload)
            await self._file.flush()
        except OSError:
            # Undo a partial write before the caller retries this record.
            await self._file.seek(position)
            if restore:
                await self._file.write(restore)
            await self._file.truncate()
            raise


class JSONStorage(_FileStorage):
    def __init__(self, path, *, indent: int | None = 2, jsonl: bool | None = None):
        super().__init__(path)
        self.lines = self.path.suffix.lower() == '.jsonl' if jsonl is None else jsonl
        self.indent = None if self.lines else indent

    async def _open(self):
        await asyncio.to_thread(self.path.parent.mkdir, parents=True, exist_ok=True)
        if self.lines:
            stream = await aiofiles.open(self.path, 'ab', buffering=65536)
            try:
                self._separator = b'\n' if await self._needs_newline() else b''
            except BaseException:
                await stream.close()
                raise
            self._file = stream
            return
        try:
            stream = await aiofiles.open(self.path, 'r+b', buffering=65536)
        except FileNotFoundError:
            stream = await aiofiles.open(self.path, 'x+b', buffering=65536)
        try:
            size = await stream.seek(0, 2)
            if size:
                await stream.seek(0)
                raw = await stream.read()
                existing = await asyncio.to_thread(json.loads, raw)
                if not isinstance(existing, list):
                    raise ValueError('Expected a JSON array')
                self._has_rows = bool(existing)
                self._end = raw.rindex(b']')
            else:
                await stream.write(b'[]')
                self._has_rows = False
                self._end = 1
        except BaseException:
            await stream.close()
            raise
        self._file = stream

    async def save(self, data: dict) -> None:
        text = await asyncio.to_thread(json.dumps, _row(data), ensure_ascii=False, indent=self.indent)
        payload = text.encode('utf-8')
        async with self._lock:
            if self._file is None:
                await self._open()
            if self.lines:
                await self._write(self._separator + payload + b'\n')
                self._separator = b''
                return
            # Replace only the closing bracket, not the preceding records.
            await self._file.seek(self._end)
            prefix = b',\n' if self._has_rows else b'\n'
            await self._write(prefix + payload + b'\n]', restore=b']')
            self._end += len(prefix) + len(payload) + 1
            self._has_rows = True


class CSVStorage(_FileStorage):
    def __init__(self, path, *, encoding: str = 'utf-8'):
        super().__init__(path)
        self.encoding = encoding
        self._columns = None

    def _format(self, data: dict) -> str:
        output = io.StringIO(newline='')
        writer = csv.DictWriter(output, fieldnames=self._columns or list(data))
        if self._columns is None:
            writer.writeheader()
        writer.writerow(_flat_row(data))
        return output.getvalue()

    async def save(self, data: dict) -> None:
        async with self._lock:
            if self._file is None:
                await asyncio.to_thread(self.path.parent.mkdir, parents=True, exist_ok=True)
                stream = await aiofiles.open(self.path, 'a+', encoding=self.encoding,
                                             newline='', buffering=65536)
                try:
                    await stream.seek(0)
                    self._columns = next(csv.reader([await stream.readline()])) or None
                    await stream.seek(0, 2)
                    self._separator = '\r\n' if await self._needs_newline(self.encoding) else ''
                except BaseException:
                    await stream.close()
                    raise
                self._file = stream
            payload = await asyncio.to_thread(self._format, data)
            await self._write(self._separator + payload)
            self._separator = ''
            if self._columns is None:
                self._columns = list(data)


class SQLiteStorage(DataStorage):
    def __init__(self, path):
        self.path = Path(path)
        self._lock = asyncio.Lock()
        self._db = None

    async def init_db(self) -> None:
        async with self._lock:
            await self._connect()

    async def _connect(self):
        if self._db is not None:
            return
        await asyncio.to_thread(self.path.parent.mkdir, parents=True, exist_ok=True)
        db = await aiosqlite.connect(self.path)
        try:
            await db.executescript('''
                CREATE TABLE IF NOT EXISTS pages (
                    id INTEGER PRIMARY KEY, url TEXT NOT NULL, title TEXT, text TEXT,
                    links TEXT, metadata TEXT, crawled_at TEXT NOT NULL,
                    status_code INTEGER, content_type TEXT
                );
                CREATE INDEX IF NOT EXISTS pages_url ON pages(url);
                CREATE INDEX IF NOT EXISTS pages_time ON pages(crawled_at);
            ''')
        except BaseException:
            await db.close()
            raise
        self._db = db

    async def save(self, data: dict) -> None:
        await self.save_many([data])

    async def save_many(self, records) -> None:
        rows = await asyncio.to_thread(lambda: [_flat_row(item) for item in records])
        if not rows:
            return
        async with self._lock:
            await self._connect()
            try:
                await self._db.executemany('''
                    INSERT INTO pages (url, title, text, links, metadata, crawled_at, status_code, content_type)
                    VALUES (:url, :title, :text, :links, :metadata, :crawled_at, :status_code, :content_type)
                ''', rows)
                await self._db.commit()
            except BaseException:
                await self._db.rollback()
                raise

    async def close(self) -> None:
        async with self._lock:
            if self._db is not None:
                await self._db.close()
                self._db = None
