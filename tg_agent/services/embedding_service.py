from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import dataclass

from tg_agent.config import AppConfig
from tg_agent.database import Database
from tg_agent.database.bundles import SearchBundle
from tg_agent.services import assetfeed_service
from tg_agent.services.error_recovery_service import ErrorRecoveryService, for_embeddings
from tg_agent.settings_utils import parse_int_setting

logger = logging.getLogger(__name__)

LAST_EMBEDDED_ID_SETTING = "semantic_last_embedded_id"
EMBEDDINGS_PROVIDER_SETTING = "semantic_embeddings_provider"
EMBEDDINGS_MODEL_SETTING = "semantic_embeddings_model"
EMBEDDINGS_API_KEY_SETTING = "semantic_embeddings_api_key"
EMBEDDINGS_BASE_URL_SETTING = "semantic_embeddings_base_url"
EMBEDDINGS_BATCH_SIZE_SETTING = "semantic_embeddings_batch_size"
DEFAULT_EMBEDDINGS_PROVIDER = "openai"
DEFAULT_EMBEDDINGS_MODEL = "text-embedding-3-small"
DEFAULT_EMBEDDINGS_BATCH_SIZE = 64


@dataclass(slots=True, frozen=True)
class EmbeddingRuntimeConfig:
    provider: str
    model: str
    api_key: str
    base_url: str
    batch_size: int

    @property
    def model_ref(self) -> str:
        if ":" in self.model:
            return self.model
        return f"{self.provider}:{self.model}"


class EmbeddingService:
    def __init__(
        self,
        search: SearchBundle | Database,
        config: AppConfig | None = None,
        error_recovery: ErrorRecoveryService | None = None,
    ):
        if isinstance(search, Database):
            search = SearchBundle.from_database(search)
        self._search = search
        self._config = config
        self._embeddings = None
        self._embeddings_key: tuple[str, str, str, str] | None = None
        # Embedding calls are idempotent reads — safe to retry on transient
        # failures. A smaller retry budget than LLM text (#1069).
        self._error_recovery = error_recovery or for_embeddings()

    async def _runtime_config(self) -> EmbeddingRuntimeConfig:
        provider = (
            await self._search.get_setting(EMBEDDINGS_PROVIDER_SETTING)
            or (self._config.llm.provider if self._config else "")
            or DEFAULT_EMBEDDINGS_PROVIDER
        ).strip()
        is_assetfeed = provider == assetfeed_service.EMBEDDINGS_PROVIDER
        default_model = assetfeed_service.DEFAULT_EMBEDDINGS_MODEL if is_assetfeed else DEFAULT_EMBEDDINGS_MODEL
        model = (await self._search.get_setting(EMBEDDINGS_MODEL_SETTING) or default_model).strip()
        # The `llm` key belongs to the LLM provider, never to AssetFeed: its fallback
        # is ASSETFEED_API_KEY.
        fallback_key = (
            os.environ.get(assetfeed_service.API_KEY_ENV, "")
            if is_assetfeed
            else (self._config.llm.api_key if self._config else "")
        )
        api_key = (
            # The stored key is enc:v2-encrypted (#1597); legacy plaintext passes through.
            await self._search.settings.get_secret(EMBEDDINGS_API_KEY_SETTING)
            or fallback_key
            or ""
        ).strip()
        base_url = (await self._search.get_setting(EMBEDDINGS_BASE_URL_SETTING) or "").strip()
        batch_size = parse_int_setting(
            await self._search.get_setting(EMBEDDINGS_BATCH_SIZE_SETTING),
            setting_name=EMBEDDINGS_BATCH_SIZE_SETTING,
            default=DEFAULT_EMBEDDINGS_BATCH_SIZE,
            logger=logger,
        )
        return EmbeddingRuntimeConfig(
            provider=provider,
            model=model,
            api_key=api_key,
            base_url=base_url,
            batch_size=max(1, batch_size),
        )

    async def _get_embeddings(self):
        if not self._search.vec_available and not self._search.numpy_available:
            raise RuntimeError(
                "Semantic search is unavailable: sqlite-vec extension is not loaded "
                "and numpy fallback index is not initialised."
            )
        cfg = await self._runtime_config()
        cache_key = (cfg.provider, cfg.model, cfg.api_key, cfg.base_url)
        if self._embeddings is not None and self._embeddings_key == cache_key:
            return self._embeddings
        if cfg.provider == assetfeed_service.EMBEDDINGS_PROVIDER:
            # Not a LangChain partner package: the model needs input_type (query vs document).
            try:
                embeddings = assetfeed_service.AssetFeedEmbeddings(api_key=cfg.api_key, model=cfg.model)
            except assetfeed_service.AssetFeedError as exc:
                raise RuntimeError(f"Failed to initialize embeddings: {exc}") from exc
            self._embeddings = embeddings
            self._embeddings_key = cache_key
            return embeddings
        try:
            from langchain.embeddings import init_embeddings
        except ImportError as exc:
            raise RuntimeError("LangChain embeddings support is not installed.") from exc

        kwargs: dict[str, str] = {}
        if cfg.api_key:
            kwargs["api_key"] = cfg.api_key
        if cfg.base_url:
            kwargs["base_url"] = cfg.base_url
        try:
            embeddings = init_embeddings(cfg.model_ref, **kwargs)
        except ImportError as exc:
            package = f"langchain-{cfg.provider.replace('_', '-')}"
            raise RuntimeError(
                f"Embedding provider '{cfg.provider}' is unavailable. "
                f"Install '{package}'. Детали: {exc}"
            ) from exc
        except Exception as exc:
            raise RuntimeError(f"Failed to initialize embeddings: {exc}") from exc
        self._embeddings = embeddings
        self._embeddings_key = cache_key
        return embeddings

    async def _embed_documents(self, texts: list[str]) -> list[list[float]]:
        embeddings = await self._get_embeddings()

        async def _call() -> list[list[float]]:
            if hasattr(embeddings, "aembed_documents"):
                return await embeddings.aembed_documents(texts)
            return await asyncio.to_thread(embeddings.embed_documents, texts)

        return await self._error_recovery.execute_provider_call(_call)

    async def embed_query(self, query: str) -> list[float]:
        embeddings = await self._get_embeddings()

        async def _call() -> list[float]:
            if hasattr(embeddings, "aembed_query"):
                return await embeddings.aembed_query(query)
            return await asyncio.to_thread(embeddings.embed_query, query)

        return await self._error_recovery.execute_provider_call(_call)

    async def index_pending_messages(
        self,
        *,
        batch_size: int | None = None,
        max_batches: int | None = None,
    ) -> int:
        cfg = await self._runtime_config()
        current_batch_size = max(1, batch_size or cfg.batch_size)
        last_embedded_id = parse_int_setting(
            await self._search.get_setting(LAST_EMBEDDED_ID_SETTING),
            setting_name=LAST_EMBEDDED_ID_SETTING,
            default=0,
            logger=logger,
        )
        indexed = 0
        batches = 0
        while max_batches is None or batches < max_batches:
            pending = await self._search.messages.get_messages_for_embedding(
                after_id=last_embedded_id,
                limit=current_batch_size,
            )
            if not pending:
                break
            message_ids = [message_id for message_id, _text in pending]
            texts = [text for _message_id, text in pending]
            vectors = await self._embed_documents(texts)
            await self._search.messages.upsert_message_embeddings(
                list(zip(message_ids, vectors, strict=True))
            )
            await self._search.messages.upsert_message_embedding_json(
                list(zip(message_ids, vectors, strict=True))
            )
            last_embedded_id = message_ids[-1]
            await self._search.set_setting(LAST_EMBEDDED_ID_SETTING, str(last_embedded_id))
            indexed += len(message_ids)
            batches += 1
        return indexed
