import asyncio
import logging
from urllib.parse import urljoin, urlsplit

import aiohttp
from bs4 import BeautifulSoup, ParserRejectedMarkup


# Этот логгер сообщает о начале загрузки, её результате и ошибках.
logger = logging.getLogger(__name__)


class AsyncCrawler:
    """Загружает несколько страниц с помощью одной HTTP-сессии."""

    # connect ограничивает ожидание соединения, sock_read — следующей порции данных.
    TIMEOUT = aiohttp.ClientTimeout(connect=5, sock_read=5)

    def __init__(self, max_concurrent: int = 10) -> None:
        """Задаёт, сколько загрузок может идти одновременно."""
        if max_concurrent < 1:
            raise ValueError("max_concurrent must be positive")
        # Один семафор ограничивает все загрузки этого клиента.
        self._semaphore = asyncio.Semaphore(max_concurrent)
        # До первого запроса сессии ещё нет.
        self._session: aiohttp.ClientSession | None = None

    async def fetch_url(self, url: str) -> str:
        """Возвращает текст страницы. При ошибке пишет в лог и передаёт исключение дальше."""
        text, _ = await self._download(url)
        return text

    async def fetch_and_parse(self, url: str) -> dict:
        """Загружает страницу и собирает из неё текст, ссылки и другие данные."""
        html, final_url = await self._download(url)
        # После перенаправления ссылки считаем от нового адреса. В результате
        # оставляем исходный, чтобы было видно, какую страницу запросили.
        data = await HTMLParser().parse_html(html, final_url)
        data["url"] = url
        return data

    async def _download(self, url: str) -> tuple[str, str]:
        # Если все места заняты, запрос ждёт, а другие задачи продолжают работать.
        # При выходе из async with место освобождается, даже если произошла ошибка.
        async with self._semaphore:
            if self._session is None or self._session.closed:
                # Создаём сессию здесь, когда цикл событий уже работает.
                # Та же сессия позволяет следующим запросам использовать открытые соединения.
                self._session = aiohttp.ClientSession(timeout=self.TIMEOUT)

            logger.info("GET %s started", url)
            try:
                # async with освобождает ответ даже при ошибке чтения.
                async with self._session.get(url) as response:
                    # Коды 4xx и 5xx считаем ошибками, а не успешной загрузкой страницы.
                    response.raise_for_status()
                    text = await response.text()
                    logger.info("GET %s completed: HTTP %s", url, response.status)
                    return text, str(response.url)
            except aiohttp.ClientResponseError as error:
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
