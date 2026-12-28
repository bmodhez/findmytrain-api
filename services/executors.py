"""Dedicated bounded ThreadPoolExecutors isolated from asyncio's default DNS pool."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Any, Callable, TypeVar

T = TypeVar("T")

MONGO_EXECUTOR = ThreadPoolExecutor(
    max_workers=6,
    thread_name_prefix="fmt_mongo",
)
PARSE_EXECUTOR = ThreadPoolExecutor(
    max_workers=2,
    thread_name_prefix="fmt_parse",
)


async def run_in_mongo_executor(
    func: Callable[..., T],
    *args: Any,
    **kwargs: Any,
) -> T:
    """Run blocking PyMongo calls off asyncio's default getaddrinfo/DNS pool."""
    loop = asyncio.get_running_loop()
    call = partial(func, *args, **kwargs) if kwargs else partial(func, *args)
    return await loop.run_in_executor(MONGO_EXECUTOR, call)


async def run_in_parse_executor(
    func: Callable[..., T],
    *args: Any,
    **kwargs: Any,
) -> T:
    """Run CPU-bound HTML/JSON parsing off asyncio's default getaddrinfo/DNS pool."""
    loop = asyncio.get_running_loop()
    call = partial(func, *args, **kwargs) if kwargs else partial(func, *args)
    return await loop.run_in_executor(PARSE_EXECUTOR, call)
