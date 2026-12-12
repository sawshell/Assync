import asyncio
import heapq
import logging
import math
import random
import re
from collections import deque
from contextlib import asynccontextmanager
from time import perf_counter
from urllib.parse import urldefrag, urljoin, urlsplit

import aiohttp
from bs4 import BeautifulSoup, ParserRejectedMarkup
from protego import Protego
from yarl import URL


# Этот логгер сообщает о начале загрузки, её результате и ошибках.
logger = logging.getLogger(__name__)


class CrawlerQueue:
    """Хранит адреса в порядке очереди и помнит, чем закончилась каждая загрузка."""

    def __init__(self) -> None:
        """В начале обхода нет ни ожидающих страниц, ни результатов."""
        self._waiting: list[tuple[int, int, str]] = []
        self._known: set[str] = set()
        self.visited_urls: set[str] = set()
        self.failed_urls: dict[str, str] = {}
        self.blocked_urls: set[str] = set()
        self._active: set[str] = set()

    def add_url(self, url: str, priority: int = 0) -> bool:
        """Принимает адрес один раз. Чем больше приоритет, тем раньше его выдадим."""
        if url in self._known:
            return False
        # Первым выходит наименьшее число, поэтому меняем знак приоритета.
        # При равенстве первым пойдёт тот, кто раньше встал в очередь.
        heapq.heappush(self._waiting, (-priority, len(self._known), url))
        self._known.add(url)
        return True

    async def get_next(self) -> str | None:
        """Выдаёт один адрес для загрузки или None, если очередь пуста."""
        if not self._waiting:
            return None
        _, _, url = heapq.heappop(self._waiting)
        self.visited_urls.add(url)
        self._active.add(url)
        return url

    def mark_processed(self, url: str) -> None:
        """Отмечает, что страница загружена и данные из неё прочитаны."""
        self._active.remove(url)

    def mark_failed(self, url: str, error: str) -> None:
        """Сохраняет причину ошибки рядом с адресом страницы."""
        self._active.remove(url)
        self.failed_urls[url] = error

    def mark_blocked(self, url: str) -> None:
        """Снимает задание с учёта без ошибки: сайт попросил не открывать эту страницу."""
        self._active.remove(url)
        self.blocked_urls.add(url)

    def get_stats(self) -> dict:
        """Показывает, сколько адресов ждут, обрабатываются и уже дали результат."""
        return {
            "queued": len(self._waiting), "active": len(self._active),
            "processed": (len(self.visited_urls) - len(self._active)
                          - len(self.failed_urls) - len(self.blocked_urls)),
            "failed": len(self.failed_urls),
        }


class SemaphoreManager:
    """Ограничивает число запросов ко всем сайтам вместе и к каждому по отдельности."""

    def __init__(self, max_concurrent: int, max_per_domain: int) -> None:
        """Задаёт два лимита. Нулевой лимит не позволил бы начать ни одну загрузку."""
        if max_concurrent < 1 or max_per_domain < 1:
            raise ValueError("Лимиты запросов должны быть больше нуля")
        self._global = asyncio.Semaphore(max_concurrent)
        self._domains: dict[str, asyncio.Semaphore] = {}
        self.max_per_domain = max_per_domain
        self.active_tasks = 0

    @asynccontextmanager
    async def slot(self, url: str):
        """Ждёт свободного места для запроса и возвращает его даже при ошибке."""
        host = urlsplit(url).hostname
        if not host:
            raise aiohttp.InvalidURL(url)
        if host not in self._domains:
            self._domains[host] = asyncio.Semaphore(self.max_per_domain)
        # Если сайт уже занят, не отнимаем общее место у других сайтов.
        async with self._domains[host], self._global:
            self.active_tasks += 1
            try:
                yield
            finally:
                self.active_tasks -= 1


class RateLimiter:
    """Следит за тем, чтобы запросы не уходили один за другим слишком быстро."""

    def __init__(self, requests_per_second: float = 1.0, per_domain: bool = True,
                 *, min_delay: float = 0, jitter: float = 0) -> None:
        """Переводит скорость в секунды: два запроса в секунду означают паузу в полсекунды."""
        if not math.isfinite(requests_per_second) or requests_per_second <= 0:
            raise ValueError("Скорость должна быть положительным числом")
        if any(not math.isfinite(n) or n < 0 for n in (min_delay, jitter)):
            raise ValueError("Задержки должны быть конечными и неотрицательными")
        self.interval = max(1 / requests_per_second, min_delay)
        self.per_domain = per_domain
        self.jitter = jitter
        self._last: dict[str, float] = {}
        self._recent: deque[float] = deque()
        self._first = self._latest = 0.0
        self._count = 0

    async def acquire(self, domain: str | None = None, *, crawl_delay: float = 0) -> None:
        """Ждёт до ближайшего момента, когда можно отправить запрос, не задерживая другие задачи."""
        host = (domain or "").lower()
        extra = random.uniform(0, self.jitter) if self.jitter else 0
        while True:
            now = perf_counter()
            previous = self._last.get(host)
            if not self.per_domain and self._count:
                previous = self._latest
            ready = previous + self.interval if previous is not None else now
            if host in self._last:
                ready = max(ready, self._last[host] + crawl_delay)
            if previous is not None and ready + extra > now:
                await asyncio.sleep(ready + extra - now)
                # Пока мы ждали, другая задача могла успеть отправить свой запрос.
                continue
            break
        # Между проверкой и записью времени нет await: две задачи не займут один момент.
        self._last[host] = self._latest = now
        if not self._count:
            self._first = now
        self._count += 1
        self._recent.append(now)
        self._trim(now)

    def _trim(self, now: float) -> None:
        """Для текущей скорости нужны только запросы за последнюю секунду."""
        while self._recent and self._recent[0] <= now - 1:
            self._recent.popleft()

    def get_stats(self) -> dict:
        """Измеряет промежутки между началами запросов, а не время ожидания ответов."""
        self._trim(perf_counter())
        average = (self._latest - self._first) / (self._count - 1) if self._count > 1 else 0.0
        return {"requests_per_second": len(self._recent), "average_delay": average,
                "total_requests": self._count}


class RobotsParser:
    """Читает правила сайта один раз и запоминает, какие страницы можно посещать."""

    def __init__(self, download=None) -> None:
        """Если парсер работает вместе с клиентом, он пользуется теми же ограничениями загрузки."""
        self._download = download
        self._cache: dict[str, Protego] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._current: Protego | None = None

    async def fetch_robots(self, base_url: str) -> dict:
        """Ищет robots.txt в корне сайта, даже если передали адрес отдельной статьи."""
        origin = str(URL(base_url).origin())
        address = origin + "/robots.txt"
        # Если сразу пришли пять задач, файл запрашивает первая, остальные ждут её результат.
        async with self._locks.setdefault(origin, asyncio.Lock()):
            if origin not in self._cache:
                try:
                    if self._download is not None:
                        text, _ = await self._download(address, crawl_delay=0)
                    else:
                        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
                            async with session.get(address, allow_redirects=False) as response:
                                response.raise_for_status()
                                if response.status >= 300:
                                    raise aiohttp.ClientError("Перенаправление robots.txt")
                                text = await response.text(encoding="utf-8", errors="replace")
                except aiohttp.ClientResponseError as error:
                    if error.status not in (404, 410):
                        raise
                    text = ""
                self._cache[origin] = Protego.parse(text.lstrip("\ufeff"))
            self._current = self._cache[origin]
            return {"url": address, "crawl_delay": self.get_crawl_delay()}

    def can_fetch(self, url: str, user_agent: str = "*") -> bool:
        """Проверяет разрешение именно для этой страницы и имени нашего бота."""
        rules = self._cache.get(str(URL(url).origin()))
        return rules is not None and rules.can_fetch(url, user_agent)

    def get_crawl_delay(self, user_agent: str = "*", *, url: str | None = None) -> float:
        """Возвращает паузу в секундах. Без адреса берёт правила последнего прочитанного сайта."""
        rules = self._cache.get(str(URL(url).origin())) if url else self._current
        return float(rules.crawl_delay(user_agent) or 0) if rules else 0.0


class RobotsBlocked(aiohttp.ClientError):
    """Сайт запретил посещение страницы. Повторять такой запрос не нужно."""


class AsyncCrawler:
    """Загружает несколько страниц с помощью одной HTTP-сессии."""

    # connect ограничивает ожидание соединения, sock_read — следующей порции данных.
    TIMEOUT = aiohttp.ClientTimeout(connect=5, sock_read=5)

    def __init__(self, max_concurrent: int = 10, *, max_per_domain: int | None = None,
                 max_depth: int = 2, requests_per_second: float = 1.0, per_domain: bool = True,
                 respect_robots: bool = True, min_delay: float = 0, jitter: float = 0,
                 user_agent: str = "StudyCrawler/1.0", max_retries: int = 2,
                 backoff_base: float = 0.5) -> None:
        """Задаёт глубину обхода, число одновременных загрузок и паузы между ними."""
        if max_retries < 0 or not math.isfinite(backoff_base) or backoff_base < 0:
            raise ValueError("Проверьте число повторов и начальную задержку")
        if not user_agent.strip() or '\r' in user_agent or '\n' in user_agent:
            raise ValueError("Укажите имя бота в одну строку")
        self.user_agent = user_agent
        self.max_retries = max_retries
        self.backoff_base = backoff_base
        self.respect_robots = respect_robots
        self.rate_limiter = RateLimiter(requests_per_second, per_domain, min_delay=min_delay, jitter=jitter)
        self.robots = RobotsParser(self._request)
        if max_depth < 0:
            raise ValueError("Глубина не может быть отрицательной")
        self.max_depth = max_depth
        self.max_concurrent = max_concurrent
        self.semaphores = SemaphoreManager(
            max_concurrent, max_concurrent if max_per_domain is None else max_per_domain
        )
        self._crawl_lock = asyncio.Lock()
        self._reset_crawl()
        # До первого запроса сессии ещё нет.
        self._session: aiohttp.ClientSession | None = None

    async def fetch_url(self, url: str) -> str:
        """Возвращает текст страницы. При ошибке пишет в лог и передаёт исключение дальше."""
        text, _ = await self._download(url)
        return text

    async def fetch_and_parse(self, url: str, *, follow_redirects: bool = True) -> dict:
        """Загружает страницу и собирает из неё текст, ссылки и другие данные."""
        html, final_url = await self._download(url, follow_redirects=follow_redirects)
        # После перенаправления ссылки считаем от нового адреса. В результате
        # оставляем исходный, чтобы было видно, какую страницу запросили.
        data = await HTMLParser().parse_html(html, final_url)
        data["url"] = url
        return data

    async def _download(self, url: str, *, follow_redirects: bool = True) -> tuple[str, str]:
        """Проверяет каждый новый адрес, даже если на него отправил сам сервер."""
        for _ in range(11):
            try:
                target = URL(url).with_fragment(None)
                if target.scheme not in ("http", "https") or not target.host:
                    raise ValueError(url)
                url = str(target)
            except ValueError as error:
                raise aiohttp.InvalidURL(url) from error
            delay = 0.0
            if self.respect_robots:
                await self.robots.fetch_robots(url)
                if not self.robots.can_fetch(url, self.user_agent):
                    self.blocked_urls.add(url)
                    logger.warning("robots.txt запрещает %s для %s", url, self.user_agent)
                    raise RobotsBlocked(f"robots.txt: {url}")
                delay = self.robots.get_crawl_delay(self.user_agent, url=url)
            try:
                return await self._request(url, crawl_delay=delay)
            except aiohttp.ClientResponseError as error:
                if not follow_redirects or error.status not in (301, 302, 303, 307, 308):
                    raise
                if not error.headers or not error.headers.get("Location"):
                    raise
                url = urljoin(url, error.headers["Location"])
        raise aiohttp.ClientError("Слишком много перенаправлений")

    async def _request(self, url: str, *, crawl_delay: float) -> tuple[str, str]:
        """При временном сбое ждёт перед повтором. Каждая следующая пауза вдвое длиннее."""
        attempt = 0
        while True:
            try:
                return await self._attempt(url, crawl_delay)
            except aiohttp.ClientResponseError as error:
                if error.status not in (408, 429, 500, 502, 503, 504) or attempt == self.max_retries:
                    raise
                retry_after = (error.headers or {}).get("Retry-After", "")
            except (asyncio.TimeoutError, aiohttp.ClientConnectionError):
                if attempt == self.max_retries:
                    raise
                retry_after = ""
            pause = self.backoff_base * 2 ** attempt
            if retry_after.isdecimal():
                pause = max(pause, int(retry_after))
            logger.warning("Повторим запрос %s через %.2f с", url, pause)
            attempt += 1
            await asyncio.sleep(pause)

    async def _attempt(self, url: str, crawl_delay: float) -> tuple[str, str]:
        """Отправляет один запрос, когда есть свободное место и прошла нужная пауза."""
        # Если все места заняты, запрос ждёт, а другие задачи продолжают работать.
        # При выходе из async with место освобождается, даже если произошла ошибка.
        async with self.semaphores.slot(url):
            if self._session is None or self._session.closed:
                # Создаём сессию здесь, когда цикл событий уже работает.
                # Та же сессия позволяет следующим запросам использовать открытые соединения.
                self._session = aiohttp.ClientSession(timeout=self.TIMEOUT, headers={"User-Agent": self.user_agent})

            await self.rate_limiter.acquire(urlsplit(url).hostname, crawl_delay=crawl_delay)
            logger.info("GET %s started", url)
            try:
                # async with освобождает ответ даже при ошибке чтения.
                async with self._session.get(url, allow_redirects=False) as response:
                    if 300 <= response.status < 400:
                        raise aiohttp.ClientResponseError(
                            response.request_info, response.history, status=response.status,
                            message="Перенаправление", headers=response.headers,
                        )
                    # Коды 4xx и 5xx считаем ошибками, а не успешной загрузкой страницы.
                    response.raise_for_status()
                    text = await response.text()
                    logger.info("GET %s completed: HTTP %s", url, response.status)
                    return text, str(response.url)
            except aiohttp.ClientResponseError as error:
                if 300 <= error.status < 400:
                    logger.info("Перенаправление с %s (HTTP %s)", url, error.status)
                elif urlsplit(url).path == "/robots.txt" and error.status in (404, 410):
                    logger.info("Сайт не опубликовал robots.txt: %s", url)
                else:
                    logger.warning(
                        "GET %s failed: %s (HTTP %s)", url, type(error).__name__, error.status
                    )
                raise
            except (asyncio.TimeoutError, aiohttp.ClientError, UnicodeError) as error:
                logger.warning("GET %s failed: %s", url, type(error).__name__)
                raise

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        """Загружает уникальные адреса и возвращает только успешные ответы."""

        async def fetch_one(url: str) -> tuple[str, str | None]:
            """Помечает неудачную загрузку значением None, не прерывая остальные."""
            try:
                return url, await self.fetch_url(url)
            except (asyncio.TimeoutError, aiohttp.ClientError, UnicodeError):
                return url, None

        # dict.fromkeys убирает повторы. gather запускает загрузки вместе,
        # а семафор решает, сколько запросов могут выполняться одновременно.
        results = await asyncio.gather(*(fetch_one(url) for url in dict.fromkeys(urls)))
        # Пустая строка может быть успешным ответом. Убираем только None.
        return {url: text for url, text in results if text is not None}

    def _reset_crawl(self) -> None:
        """Начинает новый учёт, не меняя результаты, которые уже вернули пользователю."""
        self.queue = CrawlerQueue()
        self.visited_urls = self.queue.visited_urls
        self.failed_urls = self.queue.failed_urls
        self.blocked_urls: set[str] = set()
        self.processed_urls: dict[str, dict] = {}
        self.depths: dict[str, int] = {}
        self._started = perf_counter()
        self._finished: float | None = None

    def get_stats(self) -> dict:
        """Считает среднее число успешно разобранных страниц за секунду с начала обхода."""
        stats = self.queue.get_stats()
        elapsed = (self._finished or perf_counter()) - self._started
        stats["pages_per_second"] = stats["processed"] / elapsed if elapsed else 0.0
        stats["requests"] = self.semaphores.active_tasks
        stats.update(self.rate_limiter.get_stats())
        stats["blocked"] = len(self.blocked_urls)
        return stats

    def _progress(self) -> None:
        """Показывает, сколько страниц уже готово и сколько ещё ждут своей очереди."""
        logger.info(
            "Готово: %(processed)d | В очереди: %(queued)d | В работе: %(active)d | "
            "Ошибок: %(failed)d | %(pages_per_second).2f стр/с | %(requests_per_second)d запр/с | "
            "Средняя пауза: %(average_delay).3f с | Запретов: %(blocked)d", self.get_stats()
        )

    async def crawl(self, start_urls: list[str], max_pages: int = 100, *,
                    same_domain_only: bool = True, include_patterns: list[str] | None = None,
                    exclude_patterns: list[str] | None = None) -> dict[str, dict]:
        """Начинает со стартовых страниц, затем открывает найденные на них ссылки."""
        if max_pages < 0:
            raise ValueError("Число страниц не может быть отрицательным")
        include = [re.compile(pattern) for pattern in include_patterns or []]
        exclude = [re.compile(pattern) for pattern in exclude_patterns or []]
        starts = [url for url in start_urls if HTMLParser._absolute_http_url(url, "")]
        hosts = {urlsplit(url).hostname for url in starts}

        def enqueue(url: str, depth: int) -> None:
            """Проверяет адрес до загрузки. Ссылки на разные места одной страницы считаем одной."""
            url = urldefrag(url.strip()).url
            if same_domain_only and urlsplit(url).hostname not in hosts:
                return
            if include and not any(pattern.search(url) for pattern in include):
                return
            if any(pattern.search(url) for pattern in exclude):
                return
            if self.queue.add_url(url, priority=-depth):
                self.depths[url] = depth

        async def worker() -> None:
            """Берёт по одной странице, пока на текущем уровне остаются задания."""
            for _ in jobs:
                url = await self.queue.get_next()
                if url is None:
                    return
                depth = self.depths[url]
                try:
                    # Иначе сервер мог бы сам отправить нас на запрещённый адрес.
                    page = await self.fetch_and_parse(url, follow_redirects=False)
                except RobotsBlocked:
                    self.queue.mark_blocked(url)
                except (aiohttp.ClientError, asyncio.TimeoutError, UnicodeError, ValueError) as error:
                    self.queue.mark_failed(url, f"{type(error).__name__}: {error}")
                else:
                    self.processed_urls[url] = page
                    self.queue.mark_processed(url)
                    if depth < self.max_depth:
                        for link in page["links"]:
                            enqueue(link, depth + 1)
                self._progress()

        # Два обхода одного клиента не должны стирать результаты друг друга.
        async with self._crawl_lock:
            self._reset_crawl()
            for url in starts:
                enqueue(url, 0)
            self._progress()
            while len(self.visited_urls) < max_pages:
                # Сначала закончим все страницы одного уровня. Новые ссылки подождут
                # следующего круга, даже если нашлись раньше остальных.
                count = min(self.queue.get_stats()["queued"], max_pages - len(self.visited_urls))
                if not count:
                    break
                jobs = iter(range(count))
                await asyncio.gather(*(worker() for _ in range(min(count, self.max_concurrent))))
            self._finished = perf_counter()
            return self.processed_urls

    async def close(self) -> None:
        """Закрывает сессию и её соединения после завершения загрузок."""
        if self._session is not None:
            await self._session.close()


class HTMLParser:
    """Достаёт нужные данные из текста HTML. Сам страницы не загружает."""

    def __init__(self, *, same_host_only: bool = False) -> None:
        self.same_host_only = same_host_only

    async def parse_html(self, html: str, url: str) -> dict:
        """Разбирает HTML и возвращает словарь с данными страницы."""
        # Пока отдельный поток разбирает страницу, цикл событий может принимать
        # ответы на другие запросы. Иначе ему пришлось бы ждать конца разбора.
        return await asyncio.to_thread(self._parse, html, url)

    def _parse(self, html: str, url: str) -> dict:
        result = {
            "url": url,
            "title": "",
            "text": "",
            "links": [],
            "metadata": {"title": "", "description": "", "keywords": ""},
            "images": [],
            "headings": [],
            "tables": [],
            "lists": [],
        }
        if not html.strip():
            logger.warning("Cannot parse %s: empty HTML", url)
            return result

        try:
            soup = BeautifulSoup(html, "lxml")
        except ParserRejectedMarkup:
            # Если lxml не справился, пробуем встроенный в Python парсер.
            logger.warning("Cannot parse %s with lxml: trying html.parser", url)
            try:
                soup = BeautifulSoup(html, "html.parser")
            except ParserRejectedMarkup:
                logger.warning("Cannot parse %s: both parsers rejected the markup", url)
                return result

        # Если не удалось прочитать, например, таблицу, текст и ссылки не пропадут.
        extractors = {
            "metadata": lambda: self.extract_metadata(soup),
            "text": lambda: self.extract_text(soup),
            "links": lambda: self.extract_links(soup, url),
            "images": lambda: self.extract_images(soup),
            "headings": lambda: self.extract_headings(soup),
            "tables": lambda: self.extract_tables(soup),
            "lists": lambda: self.extract_lists(soup),
        }
        for field, extract in extractors.items():
            try:
                result[field] = extract()
            except (TypeError, ValueError, AttributeError) as error:
                logger.warning("Cannot extract %s from %s: %s", field, url, type(error).__name__)
        result["title"] = result["metadata"]["title"]
        return result

    def extract_links(self, soup: BeautifulSoup, base_url: str) -> list[str]:
        """Превращает ссылки из HTML в полные адреса и убирает повторы."""
        base = soup.find("base", href=True)
        link_base = self._absolute_http_url(base["href"], base_url) if base else None
        host = urlsplit(base_url).hostname if self.same_host_only else None
        links = []
        for tag in soup.find_all("a", href=True):
            url = self._absolute_http_url(tag["href"], link_base or base_url)
            if url is None:
                continue
            if self.same_host_only and urlsplit(url).hostname != host:
                continue
            links.append(url)
        return list(dict.fromkeys(links))

    @staticmethod
    def _absolute_http_url(value: str, base_url: str) -> str | None:
        value = value.strip()
        if not value or "\\" in value or any(char.isspace() or ord(char) < 32 for char in value):
            return None
        try:
            original = urlsplit(value)
            if original.scheme and (original.scheme not in {"http", "https"} or not original.hostname):
                return None
            if value.startswith("//") and not original.hostname:
                return None

            # Например, для ../help берём адрес текущей страницы и поднимаемся на папку выше.
            absolute = urljoin(base_url, value)
            parsed = urlsplit(absolute)
            port = parsed.port  # Если порт написан неверно, здесь возникнет ошибка.
            if parsed.scheme in {"http", "https"} and parsed.hostname and port != 0:
                return absolute
        except ValueError:
            pass
        return None

    def extract_text(self, soup: BeautifulSoup, selector: str | None = None) -> str:
        """Берёт текст нужного блока. Без подсказки ищет основную часть страницы."""
        if selector is not None:
            parts = soup.select(selector)
        else:
            parts = [soup.find("main") or soup.find("article") or soup.body or soup]
        texts = [part.get_text(" ", strip=True) for part in parts]
        return " ".join(text for text in texts if text)

    def extract_metadata(self, soup: BeautifulSoup) -> dict:
        """Читает название вкладки, описание страницы и ключевые слова."""
        metadata = {"title": soup.title.get_text(" ", strip=True) if soup.title else ""}
        for name in ("description", "keywords"):
            tag = soup.find("meta", attrs={"name": lambda value: value and value.lower() == name})
            metadata[name] = tag.get("content", "").strip() if tag else ""
        return metadata

    def extract_images(self, soup: BeautifulSoup) -> list[dict[str, str]]:
        """Берёт адрес картинки и подпись, которая заменяет её, если она не видна."""
        return [
            {"src": tag.get("src", ""), "alt": tag.get("alt", "")}
            for tag in soup.find_all("img")
        ]

    def extract_headings(self, soup: BeautifulSoup) -> list[dict[str, str]]:
        return [
            {"level": tag.name, "text": tag.get_text(" ", strip=True)}
            for tag in soup.find_all(["h1", "h2", "h3"])
        ]

    def extract_tables(self, soup: BeautifulSoup) -> list[list[list[str]]]:
        # У каждой таблицы свой список строк, а в каждой строке свой список ячеек.
        tables = []
        for table in soup.find_all("table"):
            rows = []
            for row in table.find_all("tr"):
                if row.find_parent("table") is table:
                    cells = row.find_all(["th", "td"], recursive=False)
                    rows.append([cell.get_text(" ", strip=True) for cell in cells])
            tables.append(rows)
        return tables

    def extract_lists(self, soup: BeautifulSoup) -> list[dict]:
        # Вложенный список записываем отдельно, чтобы его пункты не повторялись.
        lists = []
        for tag in soup.find_all(["ul", "ol"]):
            items = []
            for item in tag.find_all("li", recursive=False):
                texts = [text.strip() for text in item.strings if text.find_parent("li") is item]
                items.append(" ".join(text for text in texts if text))
            lists.append({"type": tag.name, "items": items})
        return lists
