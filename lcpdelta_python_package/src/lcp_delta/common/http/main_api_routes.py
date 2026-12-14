import logging
import os
import ssl
from threading import Lock
from time import monotonic

import httpx

from lcp_delta.common.constants import MAIN_BASE_URL


_BACKUPS = {
    "one": "https://enact-mainapi-one.lcp.uk.com",
    "two": "https://enact-mainapi-two.lcp.uk.com",
}
_GATEWAY_ERRORS = {502, 503, 504}
_RECOVERY_INTERVAL = 30
_LOGGER = logging.getLogger(__name__)


class MainApiRoutes:
    """Select a production Main API route for operations that can be replayed."""

    def __init__(self):
        preferred = os.getenv("ENACT_MAIN_API_PREFERRED_BACKUP", "one").strip().lower()
        if preferred not in _BACKUPS:
            raise ValueError("ENACT_MAIN_API_PREFERRED_BACKUP must be 'one' or 'two'")
        self._backups = (_BACKUPS[preferred], *[url for name, url in _BACKUPS.items() if name != preferred])
        self._active = MAIN_BASE_URL
        self._next_probe = 0.0
        self._lock = Lock()

    def _candidates(self):
        with self._lock:
            if self._active == MAIN_BASE_URL:
                return (MAIN_BASE_URL, *self._backups)
            if monotonic() >= self._next_probe:
                self._next_probe = monotonic() + _RECOVERY_INTERVAL
                return (MAIN_BASE_URL, self._active, *[url for url in self._backups if url != self._active])
            return (self._active, *[url for url in self._backups if url != self._active])

    def _record_success(self, base_url):
        with self._lock:
            if base_url != self._active:
                if self._active == MAIN_BASE_URL:
                    self._next_probe = monotonic() + _RECOVERY_INTERVAL
                _LOGGER.info("Enact Main API route changed to %s", base_url)
                self._active = base_url

    @staticmethod
    def _is_connect_failure(error):
        cause = error.__cause__
        while cause is not None:
            if isinstance(cause, ssl.SSLError):
                return False
            cause = cause.__cause__
        return True

    def send(self, endpoint, request):
        candidates = self._candidates()
        path = endpoint[len(MAIN_BASE_URL):]
        for index, base_url in enumerate(candidates):
            try:
                response = request(f"{base_url}{path}")
            except (httpx.ConnectError, httpx.ConnectTimeout) as error:
                if index == len(candidates) - 1 or not self._is_connect_failure(error):
                    raise
                continue
            if response.is_success:
                self._record_success(base_url)
            if response.status_code not in _GATEWAY_ERRORS or index == len(candidates) - 1:
                return response

    async def send_async(self, endpoint, request):
        candidates = self._candidates()
        path = endpoint[len(MAIN_BASE_URL):]
        for index, base_url in enumerate(candidates):
            try:
                response = await request(f"{base_url}{path}")
            except (httpx.ConnectError, httpx.ConnectTimeout) as error:
                if index == len(candidates) - 1 or not self._is_connect_failure(error):
                    raise
                continue
            if response.is_success:
                self._record_success(base_url)
            if response.status_code not in _GATEWAY_ERRORS or index == len(candidates) - 1:
                return response
