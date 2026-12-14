import time
from typing import Callable, Tuple, Type, TypeVar

T = TypeVar("T")


def retry(fn: Callable[[], T], attempts: int, backoff: float,
          exceptions: Tuple[Type[BaseException], ...] = (Exception,),
          on_retry: Callable[[int, BaseException], None] = None) -> T:
    """Call fn(); on failure wait backoff * 2**n seconds and try again, up to `attempts` times."""
    last: BaseException = RuntimeError("retry() called with attempts < 1")
    for n in range(max(1, attempts)):
        try:
            return fn()
        except exceptions as exc:  # noqa: PERF203
            last = exc
            if n == attempts - 1:
                break
            if on_retry:
                on_retry(n + 1, exc)
            time.sleep(backoff * (2 ** n))
    raise last
