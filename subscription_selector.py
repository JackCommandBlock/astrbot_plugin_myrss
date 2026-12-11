"""Pure helpers for resolving ``/myrss -`` selectors.

The command has two deliberately separate paths:

* ASCII digits are list indexes only, even when they are out of range;
* all other values are keywords and may refresh feed metadata remotely.

Keeping that boundary here makes it testable without importing the AstrBot plugin.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

_INDEX_RE = re.compile(r"[0-9]+")
_SIGNED_INDEX_RE = re.compile(r"[+-][0-9]+")


@dataclass
class RemoveSelectorResult:
    """Resolved matches plus refresh diagnostics for the remove command."""

    matches: list[str] = field(default_factory=list)
    remote_info: dict[str, dict[str, Any]] = field(default_factory=dict)
    failures: dict[str, str] = field(default_factory=dict)
    is_index: bool = False


def parse_remove_selector(selector: str, item_count: int) -> tuple[str, int | None]:
    """Return ``("index", value)`` or ``("keyword", None)``.

    A numeric-looking value never falls through to keyword matching. Signed values are
    also treated as invalid indexes instead of searches.
    """

    value = str(selector or "").strip()
    if _INDEX_RE.fullmatch(value) or _SIGNED_INDEX_RE.fullmatch(value):
        index = int(value)
        return "index", index if 0 <= index < item_count else None
    return "keyword", None


def feed_info_matches(selector: str, feed_url: str, info: Mapping[str, Any] | None) -> bool:
    """Match one keyword against a feed URL and its channel metadata."""

    needle = str(selector or "").strip().casefold()
    if not needle:
        return False
    fields = [str(feed_url or "")]
    if isinstance(info, Mapping):
        fields.extend(str(info.get(key) or "") for key in ("title", "description"))
    return any(needle in value.casefold() for value in fields if value)


async def resolve_remove_selector(
    urls: Sequence[str],
    selector: str,
    local_metadata: Mapping[str, Mapping[str, Any]],
    refresh_metadata: Callable[[str], Awaitable[Mapping[str, Any] | None]],
) -> RemoveSelectorResult:
    """Resolve one remove selector without modifying the subscription database.

    Index selectors return before any remote callback is invoked. Keyword selectors
    refresh every current group subscription (with bounded concurrency), then match
    against both fresh remote metadata and the local cache.
    """

    feed_urls = [str(url) for url in urls]
    kind, index = parse_remove_selector(selector, len(feed_urls))
    if kind == "index":
        matches = [feed_urls[index]] if index is not None else []
        return RemoveSelectorResult(matches=matches, is_index=True)

    semaphore = asyncio.Semaphore(4)

    async def refresh_one(feed_url: str) -> tuple[str, Mapping[str, Any] | None, str]:
        async with semaphore:
            try:
                info = await refresh_metadata(feed_url)
            except Exception as exc:
                return feed_url, None, f"{type(exc).__name__}: {exc}"
        if not isinstance(info, Mapping):
            return feed_url, None, "远端未返回可解析的频道信息"
        return feed_url, info, ""

    refreshed = await asyncio.gather(*(refresh_one(url) for url in feed_urls))

    result = RemoveSelectorResult()
    for feed_url, remote, error in refreshed:
        local = local_metadata.get(feed_url, {})
        if remote is not None:
            result.remote_info[feed_url] = dict(remote)
        elif error:
            result.failures[feed_url] = error
        if feed_info_matches(selector, feed_url, local) or (
            remote is not None and feed_info_matches(selector, feed_url, remote)
        ):
            result.matches.append(feed_url)
    return result
