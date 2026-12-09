from __future__ import annotations

import logging
import re
from typing import TYPE_CHECKING

from tg_agent.utils.sanitize import sanitize_user_content

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from tg_agent.database import Database
    from tg_agent.models import Message
    from tg_agent.services.provider_service import RuntimeProviderRegistry

# DB settings keys
TRANSLATION_PROVIDER = "translation_provider"
TRANSLATION_MODEL = "translation_model"
TRANSLATION_TARGET_LANG = "translation_target_lang"
TRANSLATION_SOURCE_FILTER = "translation_source_filter"
TRANSLATION_AUTO_ON_COLLECT = "translation_auto_on_collect"

# Per-message input cap for batch translation (raised from the old silent 2000;
# truncation beyond this is logged). Full chunking is deferred to the dedicated
# translate-subsystem refactor the audit recommends.
MAX_TRANSLATE_INPUT_CHARS = 8000

# Why a translation call answered nothing (#1964) — the callers report these
# instead of a bare "failed"; None means there was nothing to translate.
NO_PROVIDER_SERVICE = "No provider service configured for translation"
ONLY_STUB_PROVIDER = "No LLM provider configured (only the stub default is available)"
EMPTY_TRANSLATION_ANSWER = "The provider returned an empty translation"
UNPARSED_TRANSLATION_ANSWER = "The provider returned an answer without the expected numbered translations"


class TranslationService:
    """Language detection and LLM-powered translation for messages."""

    def __init__(
        self,
        db: Database,
        provider_service: RuntimeProviderRegistry | None = None,
    ) -> None:
        self._db = db
        self._provider_service = provider_service
        self.last_error: str | None = None

    # ── language detection ───────────────────────────────────────────

    @staticmethod
    def detect_language(text: str | None) -> str | None:
        """Detect language using langdetect. Returns ISO 639-1 code or None."""
        if not text or len(text.strip()) < 8:
            return None
        try:
            from langdetect import DetectorFactory, detect

            DetectorFactory.seed = 0
            return detect(text)
        except Exception:
            return None

    # ── single message translation ──────────────────────────────────

    async def translate_message(
        self,
        text: str,
        source_lang: str,
        target_lang: str,
        provider_name: str | None = None,
        model: str | None = None,
    ) -> str | None:
        """Translate text using LLM provider. Returns translated text or None.

        Skips translation when source_lang == target_lang.
        """
        self.last_error = None
        if source_lang == target_lang:
            return None
        if not self._provider_service:
            logger.warning(NO_PROVIDER_SERVICE)
            self.last_error = NO_PROVIDER_SERVICE
            return None

        provider = self._provider_service.get_provider_callable(provider_name)
        # Reject stub default provider to prevent storing garbage translations
        if provider is self._provider_service._registry.get("default"):
            logger.warning("Translation skipped: only stub default provider available")
            self.last_error = ONLY_STUB_PROVIDER
            return None

        # Untrusted Telegram content entering the LLM prompt (#1546)
        text = sanitize_user_content(text, preserve_emoji=True)
        prompt = (
            f"Translate the following text from {source_lang} to {target_lang}. "
            "Return ONLY the translation, no explanations.\n\n"
            f"{text}"
        )
        try:
            result = await provider(prompt=prompt, model=model, max_tokens=2048, temperature=0.1)
        except Exception as exc:
            logger.exception("Translation failed for text (%.40s...)", text[:40] if text else "")
            self.last_error = str(exc) or type(exc).__name__
            return None
        translated = result.strip() if result else ""
        if not translated:
            self.last_error = EMPTY_TRANSLATION_ANSWER
            return None
        return translated

    # ── batch translation ───────────────────────────────────────────

    async def translate_batch(
        self,
        messages: list[Message],
        target_lang: str,
        provider_name: str | None = None,
        model: str | None = None,
    ) -> list[tuple[int, str]]:
        """Translate multiple messages in a single LLM call.

        Returns list of (message_db_id, translated_text).
        """
        self.last_error = None
        if not messages:
            return []
        if not self._provider_service:
            self.last_error = NO_PROVIDER_SERVICE
            return []

        # Filter out messages where source == target
        to_translate = [
            m for m in messages
            if m.detected_lang and m.detected_lang != target_lang and m.text
        ]
        if not to_translate:
            return []

        # Build numbered prompt
        lines = []
        for i, m in enumerate(to_translate, 1):
            # Cap very long messages to avoid token limits. Surface truncation in
            # the log instead of silently dropping the tail — full chunking is left
            # to the dedicated translate-subsystem refactor (audit #836/5).
            text = m.text or ""
            if len(text) > MAX_TRANSLATE_INPUT_CHARS:
                logger.warning(
                    "translate_batch: message id=%s truncated from %d to %d chars",
                    m.id,
                    len(text),
                    MAX_TRANSLATE_INPUT_CHARS,
                )
                text = text[:MAX_TRANSLATE_INPUT_CHARS]
            # Untrusted Telegram content entering the LLM prompt (#1546)
            text = sanitize_user_content(
                text, max_length=MAX_TRANSLATE_INPUT_CHARS, preserve_emoji=True
            )
            lines.append(f"{i}: {text}")

        numbered_block = "\n".join(lines)
        prompt = (
            f"Translate the following numbered messages to {target_lang}. "
            "Return ONLY the translations, one per line, keeping the number prefix.\n\n"
            f"{numbered_block}"
        )

        provider = self._provider_service.get_provider_callable(provider_name)
        if provider is self._provider_service._registry.get("default"):
            logger.warning("Batch translation skipped: only stub default provider available")
            self.last_error = ONLY_STUB_PROVIDER
            return []

        try:
            result = await provider(prompt=prompt, model=model, max_tokens=4096, temperature=0.1)
        except Exception as exc:
            logger.exception("Batch translation failed")
            self.last_error = str(exc) or type(exc).__name__
            return []

        if not result:
            self.last_error = EMPTY_TRANSLATION_ANSWER
            return []

        # Parse numbered response
        translations = self._parse_numbered_response(result, len(to_translate))
        output: list[tuple[int, str]] = []
        for i, m in enumerate(to_translate):
            if i in translations and m.id is not None:
                output.append((m.id, translations[i]))
        if not output:
            # An answer that matched none of the messages sent. A partial one is
            # a success: the rows it left are selected again next run.
            self.last_error = UNPARSED_TRANSLATION_ANSWER
        return output

    @staticmethod
    def _parse_numbered_response(response: str, expected_count: int) -> dict[int, str]:
        """Parse '1: translated text' format into {0-based-index: text} dict.

        Accumulates multi-line translations: continuation lines (not starting
        with a record marker) are appended to the current translation block.
        A record marker is ``N:`` with a colon only (#2234): the prompt numbers
        the input with ``N:``, and a dot-prefixed numbered list inside a
        translation is content, not a record start. A record number that
        repeats an already-opened record is indistinguishable from list
        content, so the whole answer is rejected (nothing parses).
        """
        result: dict[int, str] = {}
        opened: set[int] = set()
        current_idx: int | None = None
        current_lines: list[str] = []

        for line in response.strip().splitlines():
            stripped = line.strip()
            if not stripped:
                if current_idx is not None:
                    current_lines.append("")
                continue
            match = re.match(r"^(\d+)\s*:\s*(.+)$", stripped)
            if match:
                num = int(match.group(1))
                if 1 <= num <= expected_count:
                    idx = num - 1
                    if idx in opened:
                        return {}
                    # Save previous block
                    if current_idx is not None:
                        result[current_idx] = "\n".join(current_lines).strip()
                    opened.add(idx)
                    current_idx = idx
                    current_lines = [match.group(2).strip()]
                else:
                    # Save previous block
                    if current_idx is not None:
                        result[current_idx] = "\n".join(current_lines).strip()
                    current_idx = None
                    current_lines = []
            elif current_idx is not None:
                current_lines.append(stripped)

        # Save last block
        if current_idx is not None:
            text = "\n".join(current_lines).strip()
            if text:
                result[current_idx] = text

        return result

    # ── settings ────────────────────────────────────────────────────

    async def get_settings(self) -> dict[str, str | None]:
        """Load translation settings from DB."""
        keys = [
            TRANSLATION_PROVIDER,
            TRANSLATION_MODEL,
            TRANSLATION_TARGET_LANG,
            TRANSLATION_SOURCE_FILTER,
            TRANSLATION_AUTO_ON_COLLECT,
        ]
        settings: dict[str, str | None] = {}
        for key in keys:
            settings[key] = await self._db.get_setting(key)
        return settings

    def get_source_filter(self, raw: str | None) -> list[str]:
        """Parse comma-separated source filter string into list of lang codes."""
        if not raw:
            return []
        return [lang.strip().lower() for lang in raw.split(",") if lang.strip()]
