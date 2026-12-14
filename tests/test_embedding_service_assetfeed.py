"""Semantic search on the ``assetfeed`` embeddings provider — offline (``httpx.MockTransport``)."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import httpx
import pytest

from tg_agent.config import AppConfig
from tg_agent.models import Message
from tg_agent.services import assetfeed_service
from tg_agent.services.embedding_service import (
    EMBEDDINGS_MODEL_SETTING,
    EMBEDDINGS_PROVIDER_SETTING,
    EmbeddingService,
)


@pytest.fixture
def requests_seen(monkeypatch):
    seen: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        seen.append({"auth": request.headers["Authorization"], **body})
        vectors = [[1.0, 0.0] if "bitcoin" in text.lower() else [0.0, 1.0] for text in body["input"]]
        data = [{"object": "embedding", "index": i, "embedding": v} for i, v in enumerate(vectors)]
        return httpx.Response(200, json={"object": "list", "data": data})

    monkeypatch.setattr(assetfeed_service, "_transport", httpx.MockTransport(handler))
    return seen


def _config_with_llm_key() -> AppConfig:
    config = AppConfig()
    config.llm.api_key = "llm-provider-key"
    return config


@pytest.mark.anyio
async def test_assetfeed_provider_uses_its_own_key_and_default_model(db, monkeypatch):
    monkeypatch.setenv(assetfeed_service.API_KEY_ENV, "af-env-key")
    await db.set_setting(EMBEDDINGS_PROVIDER_SETTING, "assetfeed")
    service = EmbeddingService(db, config=_config_with_llm_key())

    embeddings = await service._get_embeddings()

    assert isinstance(embeddings, assetfeed_service.AssetFeedEmbeddings)
    assert embeddings.model == assetfeed_service.DEFAULT_EMBEDDINGS_MODEL
    # The `llm` key belongs to the LLM provider and is never sent to AssetFeed.
    assert embeddings.api_key == "af-env-key"


@pytest.mark.anyio
async def test_assetfeed_provider_without_a_key_names_the_env_var(db, monkeypatch):
    monkeypatch.delenv(assetfeed_service.API_KEY_ENV, raising=False)
    await db.set_setting(EMBEDDINGS_PROVIDER_SETTING, "assetfeed")
    service = EmbeddingService(db, config=_config_with_llm_key())

    with pytest.raises(RuntimeError, match=assetfeed_service.API_KEY_ENV):
        await service._get_embeddings()


@pytest.mark.anyio
async def test_messages_are_indexed_as_documents_and_queries_embedded_as_queries(db, monkeypatch, requests_seen):
    monkeypatch.setenv(assetfeed_service.API_KEY_ENV, "af-env-key")
    await db.set_setting(EMBEDDINGS_PROVIDER_SETTING, "assetfeed")
    await db.set_setting(EMBEDDINGS_MODEL_SETTING, "assetfeed/assetfeed-embed-v1.3")
    now = datetime.now(timezone.utc)
    await db.insert_messages_batch(
        [
            Message(channel_id=-100123, message_id=1, text="Bitcoin breaks out", date=now),
            Message(channel_id=-100123, message_id=2, text="Rain all week", date=now),
        ]
    )
    service = EmbeddingService(db)

    indexed = await service.index_pending_messages()
    query_vector = await service.embed_query("bitcoin price")

    assert indexed == 2
    assert query_vector == [1.0, 0.0]
    document_call, query_call = requests_seen
    assert document_call["input_type"] == "document"
    assert document_call["input"] == ["Bitcoin breaks out", "Rain all week"]
    assert query_call["input_type"] == "query"
    assert {call["auth"] for call in requests_seen} == {"Bearer af-env-key"}
    assert {call["model"] for call in requests_seen} == {"assetfeed/assetfeed-embed-v1.3"}
