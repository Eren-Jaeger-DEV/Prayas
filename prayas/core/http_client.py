import time
import logging
from urllib.parse import urlparse
import httpx
from prayas.core.config import settings

logger = logging.getLogger(__name__)

class RateLimitedClient:
    def __init__(self, min_delay: float = None):
        self.min_delay = min_delay if min_delay is not None else settings.MIN_DELAY_BETWEEN_REQUESTS
        self.last_request_time = {} # domain -> timestamp
        
        # Connect timeout: 30s, Read timeout: 120s
        self.timeout = httpx.Timeout(
            timeout=settings.REQUEST_TIMEOUT_SECONDS,
            connect=30.0,
            read=120.0
        )
        
        self.headers = {
            "User-Agent": "Prayas-CivicDataBot/1.0 (+https://github.com/yourrepo)"
        }
        
        self.client = httpx.Client(
            timeout=self.timeout,
            headers=self.headers,
            follow_redirects=True
        )

    def _wait_if_needed(self, url: str):
        parsed = urlparse(url)
        domain = parsed.netloc
        if not domain:
            return
            
        last_time = self.last_request_time.get(domain, 0.0)
        elapsed = time.time() - last_time
        if elapsed < self.min_delay:
            wait_time = self.min_delay - elapsed
            logger.debug(f"Rate limiting active. Waiting {wait_time:.2f}s before request to {domain}")
            time.sleep(wait_time)
            
        self.last_request_time[domain] = time.time()

    def request(self, method: str, url: str, **kwargs) -> httpx.Response:
        retries = settings.MAX_RETRIES
        backoff = 2.0
        
        for attempt in range(retries + 1):
            self._wait_if_needed(url)
            
            try:
                logger.debug(f"HTTP {method} {url} (Attempt {attempt + 1}/{retries + 1})")
                response = self.client.request(method, url, **kwargs)
                
                # Check for rate limiting or server error to trigger retry
                if response.status_code in [429, 503]:
                    logger.warning(f"Received HTTP {response.status_code} from {url}. Retrying...")
                    if attempt < retries:
                        time.sleep(backoff)
                        backoff *= 2.0
                        continue
                        
                return response
                
            except httpx.RequestError as e:
                logger.warning(f"Request connection error on attempt {attempt + 1}: {e}")
                if attempt < retries:
                    time.sleep(backoff)
                    backoff *= 2.0
                    continue
                raise e
        
        # If we exhausted retries and still got a rate limit or 503
        raise httpx.HTTPStatusError(
            f"Exhausted {retries} retries. Status code: {response.status_code}",
            request=response.request,
            response=response
        )

    def get(self, url: str, **kwargs) -> httpx.Response:
        return self.request("GET", url, **kwargs)

    def post(self, url: str, **kwargs) -> httpx.Response:
        return self.request("POST", url, **kwargs)

    def close(self):
        self.client.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

# Shared singleton client instance
http_client = RateLimitedClient()
