from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TypeVar

from tg_agent.config import AppConfig
from tg_agent.database import Database
from tg_agent.database.bundles import SearchBundle
from tg_agent.services.error_recovery_service import ErrorRecoveryService, for_embeddings
from tg_agent.settings_utils import parse_int_setting
from tg_agent.utils.errors import error_text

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
#: How an embeddings provider is configured — the one sentence every refusal of
#: this kind ends with (#2322).
CONFIGURE_EMBEDDINGS_HINT = (
    "Configure one with `settings semantic --provider PROVIDER --model MODEL --api-key KEY`."
)

_T = TypeVar("_T")


def _detail(exc: BaseException, limit: int = 200) -> str:
    """The provider's words, one line, bounded — the hint after them survives
    the CLI's one-line refusal (#2322 review): ``error_text`` keeps internal
    newlines and truncates the whole message at 500, which broke the shape of
    the diagnostic and could cut the configuration hint off."""
    return " ".join(error_text(exc).split())[:limit] or type(exc).__name__


class EmbeddingsNotConfiguredError(RuntimeError):
    """No embedding client can be built for the stored provider/model (#2322).

    ``init_embeddings`` builds the client locally — it sends nothing — so every
    failure there is a configuration problem: no credentials, a provider it does
    not know, a model string it cannot read, an integration package that is not
    installed, constructor arguments the provider refuses. A project that never
    ran ``settings semantic`` is in this state, and semantic search, hybrid
    search and ``search --index-now`` cannot run on it: the CLI refuses with the
    reason instead of printing the provider's traceback.

    A ``RuntimeError`` on purpose — the callers that already catch one keep
    catching this.
    """


class EmbeddingProviderError(RuntimeError):
    """The configured embeddings provider refused or failed the embed request (#2322).

    The client was built — the project is configured — and the request left;
    after the retries of the embeddings policy the provider's own error is
    wrapped here, so a command boundary catches this one type instead of the
    SDK's. Says nothing about what was sent: the request was.
    """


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
        self._embeddings_ref: str = ""
        # Embedding calls are idempotent reads — safe to retry on transient
        # failures. A smaller retry budget than LLM text (#1069).
        self._error_recovery = error_recovery or for_embeddings()

    async def _runtime_config(self) -> EmbeddingRuntimeConfig:
        provider = (
            await self._search.get_setting(EMBEDDINGS_PROVIDER_SETTING)
            or (self._config.llm.provider if self._config else "")
            or DEFAULT_EMBEDDINGS_PROVIDER
        ).strip()
        model = (
            await self._search.get_setting(EMBEDDINGS_MODEL_SETTING) or DEFAULT_EMBEDDINGS_MODEL
        ).strip()
        # The stored key is enc:v2-encrypted (#1597); legacy plaintext passes through.
        try:
            stored_key = await self._search.settings.get_secret(EMBEDDINGS_API_KEY_SETTING)
        except (RuntimeError, ValueError) as exc:
            # A secret the runtime cannot read is a configuration gap (#2322
            # review): an enc:v2 key without SESSION_ENCRYPTION_KEY left the
            # CLI's refusal arm unreachable — a plain RuntimeError is none of
            # _EMBEDDING_REFUSALS, and semantic answered with a traceback. The
            # same gap under a DIFFERENT configured key raises
            # EncryptedPayloadError — a ValueError (key_mismatch) — and that
            # is no more readable. Typed with the original words;
            # EmbeddingsNotConfiguredError IS a RuntimeError, so the reader of
            # one keeps catching it.
            raise EmbeddingsNotConfiguredError(
                f"Semantic search is not configured: {error_text(exc)}. {CONFIGURE_EMBEDDINGS_HINT}"
            ) from exc
        api_key = (stored_key or (self._config.llm.api_key if self._config else "")).strip()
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
            # Typed (#2322 review): a bare RuntimeError escaped the CLI's refusal
            # arm — the semantic preflight answered with a traceback when both
            # backends were unavailable. This class IS a RuntimeError, so the
            # callers that catch one keep catching it.
            raise EmbeddingsNotConfiguredError(
                "Semantic search is unavailable: sqlite-vec extension is not loaded "
                "and numpy fallback index is not initialised."
            )
        cfg = await self._runtime_config()
        cache_key = (cfg.provider, cfg.model, cfg.api_key, cfg.base_url)
        if self._embeddings is not None and self._embeddings_key == cache_key:
            return self._embeddings
        embeddings = self._build_embeddings(cfg)
        self._embeddings = embeddings
        self._embeddings_key = cache_key
        self._embeddings_ref = cfg.model_ref
        return embeddings

    async def require_provider(self):
        """The embedding client, built now — or :class:`EmbeddingsNotConfiguredError`.

        Building sends nothing, so a caller that cannot run without an embedding
        asks this first and is refused before anything is reset, embedded or
        indexed (#2322). The client is cached: a later call reuses it.
        """
        return await self._get_embeddings()

    @staticmethod
    def _build_embeddings(cfg: EmbeddingRuntimeConfig):
        """The embedding client for *cfg* — built locally, nothing is sent.

        Every failure here is the configuration's: ``EmbeddingsNotConfiguredError``
        names what is wrong and how to configure a provider (#2322).
        """
        try:
            from langchain.embeddings import init_embeddings
        except ImportError as exc:
            raise EmbeddingsNotConfiguredError(
                "Semantic search is not configured: LangChain embeddings support is not installed. "
                f"{CONFIGURE_EMBEDDINGS_HINT} Детали: {error_text(exc)}"
            ) from exc

        kwargs: dict[str, str] = {}
        if cfg.api_key:
            kwargs["api_key"] = cfg.api_key
        if cfg.base_url:
            kwargs["base_url"] = cfg.base_url
        try:
            return init_embeddings(cfg.model_ref, **kwargs)
        except ImportError as exc:
            package = f"langchain-{cfg.provider.replace('_', '-')}"
            raise EmbeddingsNotConfiguredError(
                f"Semantic search is not configured: embedding provider '{cfg.provider}' is unavailable. "
                f"Install '{package}'. {CONFIGURE_EMBEDDINGS_HINT} Детали: {_detail(exc)}"
            ) from exc
        except Exception as exc:
            raise EmbeddingsNotConfiguredError(
                f"Semantic search is not configured: failed to initialize the embeddings provider "
                f"'{cfg.model_ref}' ({_detail(exc)}). {CONFIGURE_EMBEDDINGS_HINT}"
            ) from exc

    async def _call_provider(self, call: Callable[[], Awaitable[_T]]) -> _T:
        """One embed request under the embeddings retry policy.

        A failure the retries did not cure leaves as :class:`EmbeddingProviderError`
        — the provider's own words inside — so no caller meets the SDK's types.
        """
        try:
            return await self._error_recovery.execute_provider_call(call)
        except Exception as exc:
            raise EmbeddingProviderError(
                f"Embeddings provider '{self._embeddings_ref}' failed: {_detail(exc)}"
            ) from exc

    async def _embed_documents(self, texts: list[str]) -> list[list[float]]:
        embeddings = await self._get_embeddings()

        async def _call() -> list[list[float]]:
            if hasattr(embeddings, "aembed_documents"):
                return await embeddings.aembed_documents(texts)
            return await asyncio.to_thread(embeddings.embed_documents, texts)

        return await self._call_provider(_call)

    async def embed_query(self, query: str) -> list[float]:
        embeddings = await self._get_embeddings()

        async def _call() -> list[float]:
            if hasattr(embeddings, "aembed_query"):
                return await embeddings.aembed_query(query)
            return await asyncio.to_thread(embeddings.embed_query, query)

        return await self._call_provider(_call)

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
