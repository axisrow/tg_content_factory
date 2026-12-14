"""Offline tests for ``assetfeed_service`` — no network: ``httpx.MockTransport`` answers."""

from __future__ import annotations

import asyncio
import base64
import json

import httpx
import pytest

from tg_agent.services import assetfeed_service as af

KEY = "af-test-key-123"


@pytest.fixture
def api(monkeypatch):
    """Route every AssetFeed request to a handler the test sets; record the requests."""
    monkeypatch.setenv(af.API_KEY_ENV, KEY)
    state: dict = {"requests": [], "answer": lambda request: httpx.Response(500)}

    def handler(request: httpx.Request) -> httpx.Response:
        state["requests"].append(request)
        return state["answer"](request)

    monkeypatch.setattr(af, "_transport", httpx.MockTransport(handler))
    return state


def _body(request: httpx.Request) -> dict:
    return json.loads(request.content)


# --------------------------------------------------------------------------- #
# key resolution
# --------------------------------------------------------------------------- #


def test_resolve_api_key_prefers_explicit_then_env(monkeypatch):
    monkeypatch.setenv(af.API_KEY_ENV, "env-key")
    assert af.resolve_api_key("explicit") == "explicit"
    assert af.resolve_api_key() == "env-key"
    monkeypatch.delenv(af.API_KEY_ENV)
    with pytest.raises(af.AssetFeedError, match=af.API_KEY_ENV):
        af.resolve_api_key()


# --------------------------------------------------------------------------- #
# AI detector
# --------------------------------------------------------------------------- #


@pytest.mark.anyio
async def test_detect_parses_a_scored_answer_and_sends_the_text_with_the_key(api):
    api["answer"] = lambda request: httpx.Response(
        200,
        json={
            "data": {
                "status": "ok",
                "ai_fraction": 0.82,
                "unsure_fraction": 0.05,
                "verdict": "ai",
                "words": 312,
                "detector_version": "v-test",
                "windows": [{"paragraphs": [0, 1], "words": 120, "score": 0.9, "verdict": "ai", "extra": 1}],
            }
        },
    )
    detection = await af.detect_ai_text("first paragraph\nsecond paragraph")

    request = api["requests"][0]
    assert str(request.url) == af.AI_DETECTOR_URL
    assert request.headers["Authorization"] == f"Bearer {KEY}"
    assert _body(request) == {"text": "first paragraph\nsecond paragraph"}
    assert detection.scored
    assert (detection.ai_fraction, detection.verdict, detection.words) == (0.82, "ai", 312)
    assert detection.segments == [{"paragraphs": [0, 1], "words": 120, "score": 0.9, "verdict": "ai"}]


@pytest.mark.anyio
async def test_detect_unscored_status_has_no_score_and_a_reason(api):
    api["answer"] = lambda request: httpx.Response(200, json={"data": {"status": "too_short", "words": 12}})
    detection = await af.detect_ai_text("short text")
    assert not detection.scored
    assert detection.ai_fraction is None
    assert "50 words" in detection.reason


@pytest.mark.anyio
async def test_error_status_is_labelled_and_never_echoes_the_key(api):
    api["answer"] = lambda request: httpx.Response(401, json={"message": f"token {KEY} is invalid"})
    with pytest.raises(af.AssetFeedError) as excinfo:
        await af.detect_ai_text("some text")
    message = str(excinfo.value)
    assert "rejected the API key (401)" in message
    assert KEY not in message
    assert "***" in message


@pytest.mark.anyio
async def test_transport_failure_is_an_assetfeed_error(api):
    def fail(request):
        raise httpx.ConnectError("connection refused", request=request)

    api["answer"] = fail
    with pytest.raises(af.AssetFeedError, match="could not reach"):
        await af.detect_ai_text("some text")


@pytest.mark.anyio
async def test_empty_text_and_missing_key_are_refused_before_any_request(api, monkeypatch):
    with pytest.raises(af.AssetFeedError, match="empty"):
        await af.detect_ai_text("   ")
    monkeypatch.delenv(af.API_KEY_ENV)
    with pytest.raises(af.AssetFeedError, match=af.API_KEY_ENV):
        await af.detect_ai_text("text")
    assert api["requests"] == []


# --------------------------------------------------------------------------- #
# OCR
# --------------------------------------------------------------------------- #


def _ocr_answer(text: str):
    return lambda request: httpx.Response(
        200, json={"choices": [{"index": 0, "message": {"role": "assistant", "content": text}}]}
    )


@pytest.mark.anyio
async def test_ocr_sends_urls_as_is_and_files_as_data_urls(api, tmp_path):
    image = tmp_path / "chart.png"
    image.write_bytes(b"\x89PNG-bytes")
    api["answer"] = _ocr_answer("BTC 97,000")

    text = await af.ocr_images(["https://example.com/a.jpg", str(image)])

    assert text == "BTC 97,000"
    body = _body(api["requests"][0])
    assert body["model"] == af.DEFAULT_OCR_MODEL
    urls = [part["image_url"]["url"] for part in body["messages"][0]["content"]]
    assert urls[0] == "https://example.com/a.jpg"
    assert urls[1] == "data:image/png;base64," + base64.b64encode(b"\x89PNG-bytes").decode()


@pytest.mark.anyio
async def test_ocr_refuses_a_non_image_too_many_images_and_a_missing_file(api, tmp_path):
    note = tmp_path / "note.txt"
    note.write_text("x")
    with pytest.raises(af.AssetFeedError, match="not a PNG"):
        await af.ocr_images([str(note)])
    with pytest.raises(af.AssetFeedError, match="up to 8"):
        await af.ocr_images(["https://example.com/a.jpg"] * 9)
    with pytest.raises(af.AssetFeedError, match="cannot read"):
        await af.ocr_images([str(tmp_path / "gone.png")])
    assert api["requests"] == []


@pytest.mark.anyio
async def test_ocr_answer_without_text_is_an_error(api):
    api["answer"] = lambda request: httpx.Response(200, json={"choices": []})
    with pytest.raises(af.AssetFeedError, match="without text"):
        await af.ocr_images(["https://example.com/a.jpg"])


# --------------------------------------------------------------------------- #
# Embeddings
# --------------------------------------------------------------------------- #


def _embed_answer(request: httpx.Request) -> httpx.Response:
    texts = _body(request)["input"]
    # Answer out of order: the client must sort by index.
    data = [{"object": "embedding", "index": i, "embedding": [float(len(t)), 1.0]} for i, t in enumerate(texts)]
    return httpx.Response(200, json={"object": "list", "data": list(reversed(data))})


@pytest.mark.anyio
async def test_embed_batches_by_64_and_keeps_order(api):
    api["answer"] = _embed_answer
    texts = ["x" * (i + 1) for i in range(70)]

    vectors = await af.embed_texts(texts, input_type="document", dimensions=512)

    assert len(api["requests"]) == 2
    first, second = (_body(r) for r in api["requests"])
    assert (len(first["input"]), len(second["input"])) == (64, 6)
    assert first["input_type"] == "document" and first["dimensions"] == 512
    assert first["model"] == af.DEFAULT_EMBEDDINGS_MODEL
    assert [vector[0] for vector in vectors] == [float(i + 1) for i in range(70)]


@pytest.mark.anyio
async def test_embed_rejects_bad_arguments_and_a_short_answer(api):
    with pytest.raises(ValueError, match="input_type"):
        await af.embed_texts(["a"], input_type="passage")
    with pytest.raises(ValueError, match="dimensions"):
        await af.embed_texts(["a"], input_type="query", dimensions=1024)
    api["answer"] = lambda request: httpx.Response(200, json={"data": []})
    with pytest.raises(af.AssetFeedError, match="number of embeddings"):
        await af.embed_texts(["a"], input_type="query")


@pytest.mark.anyio
async def test_langchain_embeddings_send_query_and_document_types(api):
    api["answer"] = _embed_answer
    embeddings = af.AssetFeedEmbeddings()

    assert await embeddings.aembed_query("abc") == [3.0, 1.0]
    assert await embeddings.aembed_documents(["a", "bb"]) == [[1.0, 1.0], [2.0, 1.0]]
    # The sync API works from inside a running loop too (it runs in its own thread).
    assert await asyncio.to_thread(embeddings.embed_query, "abcd") == [4.0, 1.0]
    assert embeddings.embed_documents(["abcde"]) == [[5.0, 1.0]]

    assert [_body(r)["input_type"] for r in api["requests"]] == ["query", "document", "query", "document"]
