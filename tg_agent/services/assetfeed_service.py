"""AssetFeed models API: AI-text detection, OCR and embeddings.

One HTTP path for the three AssetFeed models the factory uses
(https://assetfeed.com/models):

* ``detect_ai_text`` — ``POST /api/v1/ai-detector/checks``: the AI-written share of a
  text of 50 or more words (20 languages), its verdict and per-segment scores. Feeds
  ``assetfeed detect`` and the ``ai_detect`` pipeline node.
* ``ocr_images`` — the OpenAI-compatible ``POST /api/v1/models/chat/completions`` with
  ``image_url`` parts: the text in up to 8 images. Feeds ``assetfeed ocr`` and
  ``dialogs ocr``.
* ``embed_texts`` / ``AssetFeedEmbeddings`` — the OpenAI-compatible
  ``POST /api/v1/models/embeddings`` with the ``input_type`` extension (``query`` vs
  ``document``). The semantic-search provider ``assetfeed`` (``settings semantic
  --provider assetfeed``).

The key is ``ASSETFEED_API_KEY`` (``.env`` of the project root is auto-loaded); the
embeddings provider also takes the ``settings semantic --api-key`` secret. Keys never
reach an error message: every text built from a response is redacted first.
"""

from __future__ import annotations

import asyncio
import base64
import math
import mimetypes
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
from langchain_core.embeddings import Embeddings

API_KEY_ENV = "ASSETFEED_API_KEY"
API_BASE_URL = "https://api.assetfeed.com"
AI_DETECTOR_URL = f"{API_BASE_URL}/api/v1/ai-detector/checks"
MODELS_BASE_URL = f"{API_BASE_URL}/api/v1/models"
OCR_URL = f"{MODELS_BASE_URL}/chat/completions"
EMBEDDINGS_URL = f"{MODELS_BASE_URL}/embeddings"

EMBEDDINGS_PROVIDER = "assetfeed"
DEFAULT_EMBEDDINGS_MODEL = "assetfeed/assetfeed-embed-v1.3"
DEFAULT_OCR_MODEL = "assetfeed/assetfeed-ocr-v1"

DEFAULT_TIMEOUT_SEC = 60.0
EMBED_BATCH_MAX = 64
EMBED_DIMENSIONS = (768, 512, 256)
OCR_MAX_IMAGES = 8
OCR_MAX_IMAGE_BYTES = 15 * 1024 * 1024
OCR_IMAGE_TYPES = {"image/png", "image/jpeg", "image/webp", "image/gif"}
DETECTOR_MIN_WORDS = 50

_ERROR_DETAIL_LIMIT = 300
_STATUS_LABELS = {
    401: "AssetFeed rejected the API key (401)",
    402: "Not enough AssetFeed credits (402)",
    429: "AssetFeed rate limit or credits exhausted (429)",
}
UNSCORABLE_STATUSES = frozenset({"too_short", "unsupported_language"})
_DETECTOR_STATUS_TEXT = {
    "too_short": f"the text is too short: the detector needs at least {DETECTOR_MIN_WORDS} words",
    "unsupported_language": "the text is not in a language the detector supports",
}

# Tests swap in an ``httpx.MockTransport``; production leaves it None (real network).
_transport: httpx.AsyncBaseTransport | None = None


class AssetFeedError(RuntimeError):
    """An AssetFeed request failed; the message is key-free and safe to print or store."""


def resolve_api_key(explicit: str | None = None) -> str:
    """Return the explicit key, else ``ASSETFEED_API_KEY``; raise when neither is set."""
    key = (explicit or os.environ.get(API_KEY_ENV) or "").strip()
    if not key:
        raise AssetFeedError(f"{API_KEY_ENV} is not set (get a key at https://assetfeed.com/api-keys)")
    return key


def _redact(text: str, api_key: str) -> str:
    return text.replace(api_key, "***") if api_key else text


def _error_detail(body: Any) -> str:
    if not isinstance(body, dict):
        return ""
    error = body.get("error")
    if isinstance(error, dict):
        return str(error.get("message") or error.get("code") or "")
    return str(body.get("message") or body.get("detail") or error or "")


def _error_message(response: httpx.Response, api_key: str) -> str:
    try:
        detail = _error_detail(response.json())
    except ValueError:
        detail = response.text.strip()
    # Redact before truncating, so a key cut at the limit cannot leak in part.
    detail = _redact(detail, api_key)[:_ERROR_DETAIL_LIMIT]
    label = _STATUS_LABELS.get(response.status_code, f"AssetFeed API error ({response.status_code})")
    return f"{label}: {detail}" if detail else label


async def _post_json(url: str, payload: dict[str, Any], *, api_key: str, timeout: float) -> dict[str, Any]:
    """POST ``payload`` and return the JSON object of a 2xx answer; anything else is ``AssetFeedError``."""
    headers = {"Authorization": f"Bearer {api_key}", "Accept": "application/json"}
    try:
        async with httpx.AsyncClient(timeout=timeout, transport=_transport) as client:
            response = await client.post(url, json=payload, headers=headers)
    except httpx.TimeoutException as exc:
        raise AssetFeedError(f"AssetFeed request timed out after {timeout:g} s") from exc
    except httpx.HTTPError as exc:
        reason = _redact(str(exc), api_key) or type(exc).__name__
        raise AssetFeedError(f"could not reach the AssetFeed API: {reason}") from exc
    if not response.is_success:
        raise AssetFeedError(_error_message(response, api_key))
    try:
        body = response.json()
    except ValueError as exc:
        raise AssetFeedError("AssetFeed API answered with a body that is not JSON") from exc
    if not isinstance(body, dict):
        raise AssetFeedError("AssetFeed API answered with an unexpected response shape")
    return body


# --------------------------------------------------------------------------- #
# AI-text detection
# --------------------------------------------------------------------------- #


@dataclass(frozen=True, slots=True)
class AiDetection:
    """One detector answer. ``status`` is ``ok`` for a scored text; any other status
    (``too_short``, ``unsupported_language``, …) carries no score and costs no credits."""

    status: str
    ai_fraction: float | None = None
    unsure_fraction: float | None = None
    verdict: str | None = None
    words: int | None = None
    detector_version: str | None = None
    segments: list[dict[str, Any]] = field(default_factory=list)

    @property
    def scored(self) -> bool:
        """A score to act on: status ``ok`` with an AI-written share from 0 to 1."""
        fraction = self.ai_fraction
        return self.status == "ok" and fraction is not None and math.isfinite(fraction) and 0.0 <= fraction <= 1.0

    @property
    def unscorable(self) -> bool:
        """The detector said why it gave no score (too short, unsupported language) — a
        known answer, unlike an unknown status or a malformed ``ok``."""
        return self.status in UNSCORABLE_STATUSES

    @property
    def reason(self) -> str:
        """Why an unscored text has no score (empty for a scored one)."""
        if self.scored:
            return ""
        return _DETECTOR_STATUS_TEXT.get(self.status, f"the detector could not score the text ({self.status})")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _float_or_none(value: Any) -> float | None:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else None


def _parse_detection(body: dict[str, Any]) -> AiDetection:
    result = body.get("data")
    if not isinstance(result, dict) or "status" not in result:
        raise AssetFeedError("AssetFeed API answered without a detector result")
    windows = result.get("windows")
    segments = [
        {key: window.get(key) for key in ("paragraphs", "words", "score", "verdict")}
        for window in (windows if isinstance(windows, list) else [])
        if isinstance(window, dict)
    ]
    words = result.get("words")
    return AiDetection(
        status=str(result.get("status")),
        ai_fraction=_float_or_none(result.get("ai_fraction")),
        unsure_fraction=_float_or_none(result.get("unsure_fraction")),
        verdict=str(result["verdict"]) if result.get("verdict") is not None else None,
        words=int(words) if isinstance(words, int) and not isinstance(words, bool) else None,
        detector_version=str(result["detector_version"]) if result.get("detector_version") else None,
        segments=segments,
    )


async def detect_ai_text(
    text: str, *, api_key: str | None = None, timeout: float = DEFAULT_TIMEOUT_SEC
) -> AiDetection:
    """Score ``text`` (one paragraph per line) with the AssetFeed AI detector."""
    if not text.strip():
        raise AssetFeedError("the text to check is empty")
    key = resolve_api_key(api_key)
    body = await _post_json(AI_DETECTOR_URL, {"text": text}, api_key=key, timeout=timeout)
    return _parse_detection(body)


# --------------------------------------------------------------------------- #
# OCR
# --------------------------------------------------------------------------- #


def is_http_url(value: str) -> bool:
    try:
        parsed = urlsplit(value)
    except ValueError:
        return False
    return parsed.scheme in {"http", "https"} and bool(parsed.hostname)


def _image_data_url(path: Path) -> str:
    """Read a local image into a base64 data URL, refusing a type or size the API takes not."""
    mime_type = mimetypes.guess_type(path.name)[0] or ""
    if mime_type not in OCR_IMAGE_TYPES:
        raise AssetFeedError(f"{path.name} is not a PNG, JPEG, WebP or GIF image")
    try:
        size = path.stat().st_size
        if size > OCR_MAX_IMAGE_BYTES:
            raise AssetFeedError(f"{path.name} is larger than 15 MB")
        content = path.read_bytes()
    except OSError as exc:
        raise AssetFeedError(f"cannot read {path}: {exc.strerror or type(exc).__name__}") from exc
    return f"data:{mime_type};base64,{base64.b64encode(content).decode('ascii')}"


def _message_content(body: dict[str, Any]) -> str:
    choices = body.get("choices")
    first = choices[0] if isinstance(choices, list) and choices else None
    message = first.get("message") if isinstance(first, dict) else None
    content = message.get("content") if isinstance(message, dict) else None
    if isinstance(content, list):  # content parts
        content = "".join(str(part.get("text") or "") for part in content if isinstance(part, dict))
    if not isinstance(content, str):
        raise AssetFeedError("AssetFeed API answered with an OCR response without text")
    return content


async def ocr_images(
    images: list[str | Path],
    *,
    api_key: str | None = None,
    model: str = DEFAULT_OCR_MODEL,
    timeout: float = DEFAULT_TIMEOUT_SEC,
) -> str:
    """Return the text AssetFeed OCR reads in ``images`` — http(s) URLs or local image files."""
    if not images:
        raise AssetFeedError("no image to read")
    if len(images) > OCR_MAX_IMAGES:
        raise AssetFeedError(f"AssetFeed OCR reads up to {OCR_MAX_IMAGES} images per request; got {len(images)}")
    key = resolve_api_key(api_key)
    urls: list[str] = []
    for image in images:
        text = str(image)
        if isinstance(image, str) and is_http_url(text):
            urls.append(text)
        else:
            urls.append(await asyncio.to_thread(_image_data_url, Path(image)))
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": [{"type": "image_url", "image_url": {"url": u}} for u in urls]}],
    }
    body = await _post_json(OCR_URL, payload, api_key=key, timeout=timeout)
    return _message_content(body)


# --------------------------------------------------------------------------- #
# Embeddings
# --------------------------------------------------------------------------- #


def _parse_vectors(body: dict[str, Any], expected: int) -> list[list[float]]:
    data = body.get("data")
    if not isinstance(data, list) or len(data) != expected:
        raise AssetFeedError("AssetFeed API answered with a wrong number of embeddings")
    ordered = sorted(data, key=lambda item: item.get("index", 0) if isinstance(item, dict) else 0)
    vectors: list[list[float]] = []
    for item in ordered:
        vector = item.get("embedding") if isinstance(item, dict) else None
        if not isinstance(vector, list) or not vector:
            raise AssetFeedError("AssetFeed API answered with an embedding that is not a vector")
        vectors.append([float(value) for value in vector])
    return vectors


async def embed_texts(
    texts: list[str],
    *,
    input_type: str,
    api_key: str | None = None,
    model: str = DEFAULT_EMBEDDINGS_MODEL,
    dimensions: int | None = None,
    timeout: float = DEFAULT_TIMEOUT_SEC,
) -> list[list[float]]:
    """Embed ``texts`` as ``query`` or ``document`` vectors, 64 texts per request."""
    if input_type not in {"query", "document"}:
        raise ValueError(f"input_type must be 'query' or 'document', got {input_type!r}")
    if dimensions is not None and dimensions not in EMBED_DIMENSIONS:
        raise ValueError(f"dimensions must be one of {EMBED_DIMENSIONS}, got {dimensions}")
    key = resolve_api_key(api_key)
    vectors: list[list[float]] = []
    for start in range(0, len(texts), EMBED_BATCH_MAX):
        batch = texts[start : start + EMBED_BATCH_MAX]
        payload: dict[str, Any] = {"model": model, "input": batch, "input_type": input_type}
        if dimensions is not None:
            payload["dimensions"] = dimensions
        body = await _post_json(EMBEDDINGS_URL, payload, api_key=key, timeout=timeout)
        vectors.extend(_parse_vectors(body, len(batch)))
    return vectors


def _run_sync(coro: Any) -> Any:
    # A worker thread owns its own loop, so the sync API works inside a running loop too.
    with ThreadPoolExecutor(max_workers=1) as executor:
        return executor.submit(asyncio.run, coro).result()


class AssetFeedEmbeddings(Embeddings):
    """LangChain ``Embeddings`` over the AssetFeed embeddings model.

    Stored messages are embedded as ``document`` and search queries as ``query``:
    the model encodes the two sides differently, which a plain OpenAI-compatible
    client cannot ask for.
    """

    def __init__(self, *, api_key: str | None = None, model: str = DEFAULT_EMBEDDINGS_MODEL) -> None:
        self.api_key = resolve_api_key(api_key)
        self.model = model or DEFAULT_EMBEDDINGS_MODEL

    async def aembed_documents(self, texts: list[str]) -> list[list[float]]:
        return await embed_texts(texts, input_type="document", api_key=self.api_key, model=self.model)

    async def aembed_query(self, text: str) -> list[float]:
        return (await embed_texts([text], input_type="query", api_key=self.api_key, model=self.model))[0]

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        return _run_sync(self.aembed_documents(texts))

    def embed_query(self, text: str) -> list[float]:
        return _run_sync(self.aembed_query(text))
