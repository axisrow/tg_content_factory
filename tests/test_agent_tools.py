"""Tests for src/agent/tools.py - MCP tools for Agent.

These tests call the actual tool handler functions via the @tool decorator's
.handler attribute, ensuring argument parsing, formatting, and error handling
are all exercised.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tg_agent.database import Database
from tg_agent.database.repositories.messages import MessageSearchPage


@pytest.fixture
def mock_db():
    """Create a mock Database for testing tools."""
    return MagicMock(spec=Database)


def _get_tool_handlers(mock_db, client_pool=None, config=None, scheduler_manager=None):
    """Build MCP tools and return their handlers keyed by name."""
    captured_tools = []

    with patch(
        "tg_agent.agent.tools.create_sdk_mcp_server",
        side_effect=lambda **kwargs: captured_tools.extend(kwargs.get("tools", [])),
    ):
        from tg_agent.agent.tools import make_mcp_server

        make_mcp_server(
            mock_db,
            client_pool=client_pool,
            config=config,
            scheduler_manager=scheduler_manager,
        )

    return {t.name: t.handler for t in captured_tools}


def _enable_command_queue(mock_db, command_id=77):
    """Configure ``db.repos`` for ``TelegramCommandService.enqueue`` (dedupe + create)."""
    mock_db.repos.telegram_commands.find_active_by_type = AsyncMock(return_value=None)
    mock_db.repos.telegram_commands.create_command = AsyncMock(return_value=command_id)


def _text(result: dict) -> str:
    """Extract text from tool result payload."""
    return result["content"][0]["text"]


# ---------------------------------------------------------------------------
# search_messages tool
# ---------------------------------------------------------------------------


class TestSearchMessagesTool:
    """Tests for the search_messages tool handler."""

    @pytest.mark.anyio
    async def test_empty_result(self, mock_db):
        mock_db.search_messages = AsyncMock(return_value=MessageSearchPage(messages=[], total=0))
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["search_messages"]({"query": "nonexistent", "limit": 20})

        assert result["content"][0]["type"] == "text"
        assert "Ничего не найдено" in _text(result)
        assert "nonexistent" in _text(result)
        mock_db.search_messages.assert_awaited_once()

    @pytest.mark.anyio
    async def test_with_results(self, mock_db):
        mock_messages = [
            SimpleNamespace(
                channel_id=100,
                message_id=1,
                text="Test message one",
                date="2025-01-01",
                sender_id=42,
                sender_first_name="John",
                sender_last_name="Doe",
                sender_username="jdoe",
                topic_id=None,
            ),
            SimpleNamespace(
                channel_id=200,
                message_id=2,
                text="Another test message",
                date="2025-01-02",
                topic_id=None,
            ),
        ]
        mock_db.search_messages = AsyncMock(return_value=MessageSearchPage(messages=mock_messages, total=2))
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["search_messages"]({"query": "test", "limit": 10})

        text = _text(result)
        assert "Найдено 2 сообщений" in text
        assert "channel_id=100" in text
        assert "channel_id=200" in text
        assert "sender=[sender id=42, first_name=John, last_name=Doe, username=@jdoe]" in text
        mock_db.search_messages.assert_awaited_once()

    @pytest.mark.anyio
    async def test_with_results_includes_channel_label(self, mock_db):
        mock_messages = [
            SimpleNamespace(
                channel_id=100,
                channel_title="Readable Title",
                channel_username="readable_user",
                message_id=1,
                text="Labeled message",
                date="2025-01-01",
                topic_id=None,
            ),
        ]
        mock_db.search_messages = AsyncMock(return_value=MessageSearchPage(messages=mock_messages, total=1))
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["search_messages"]({"query": "label", "limit": 10})

        text = _text(result)
        assert "Readable Title" in text
        assert "@readable_user" in text
        assert "channel_id=100" in text

    @pytest.mark.anyio
    async def test_with_results_without_channel_label_falls_back_to_channel_id(self, mock_db):
        mock_messages = [
            SimpleNamespace(
                channel_id=100,
                channel_title=None,
                channel_username=None,
                message_id=1,
                text="Fallback message",
                date="2025-01-01",
                topic_id=None,
            ),
        ]
        mock_db.search_messages = AsyncMock(return_value=MessageSearchPage(messages=mock_messages, total=1))
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["search_messages"]({"query": "fallback", "limit": 10})

        text = _text(result)
        assert "channel_id=100" in text
        assert "@None" not in text

    @pytest.mark.anyio
    async def test_text_truncation(self, mock_db):
        """Tool truncates message text to 300 chars."""
        long_text = "x" * 500
        mock_messages = [
            SimpleNamespace(channel_id=100, message_id=1, text=long_text, date="2025-01-01", topic_id=None),
        ]
        mock_db.search_messages = AsyncMock(return_value=MessageSearchPage(messages=mock_messages, total=1))
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["search_messages"]({"query": "x", "limit": 20})

        text = _text(result)
        # Preview is capped at 300 chars
        assert "x" * 300 in text
        assert "x" * 301 not in text

    @pytest.mark.anyio
    async def test_none_text_handled(self, mock_db):
        """Tool handles messages with None text without crashing."""
        mock_messages = [
            SimpleNamespace(channel_id=100, message_id=1, text=None, date="2025-01-01", topic_id=None),
        ]
        mock_db.search_messages = AsyncMock(return_value=MessageSearchPage(messages=mock_messages, total=1))
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["search_messages"]({"query": "test", "limit": 20})

        text = _text(result)
        assert "channel_id=100" in text

    @pytest.mark.anyio
    async def test_default_limit(self, mock_db):
        """Tool applies default limit=20 when not provided."""
        mock_db.search_messages = AsyncMock(return_value=MessageSearchPage(messages=[], total=0))
        handlers = _get_tool_handlers(mock_db)

        await handlers["search_messages"]({"query": "test"})

        mock_db.search_messages.assert_awaited_once()

    @pytest.mark.anyio
    async def test_custom_limit(self, mock_db):
        mock_db.search_messages = AsyncMock(return_value=MessageSearchPage(messages=[], total=0))
        handlers = _get_tool_handlers(mock_db)

        await handlers["search_messages"]({"query": "test", "limit": 50})

        mock_db.search_messages.assert_awaited_once()
        call_kwargs = mock_db.search_messages.await_args.kwargs
        assert call_kwargs["query"] == "test"
        assert call_kwargs["limit"] == 50

    @pytest.mark.anyio
    async def test_error_returns_text_not_exception(self, mock_db):
        """Tool catches DB errors and returns error text (no exception raised)."""
        mock_db.search_messages = AsyncMock(side_effect=Exception("DB connection error"))
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["search_messages"]({"query": "test", "limit": 20})

        text = _text(result)
        assert "Ошибка поиска сообщений" in text
        assert "DB connection error" in text


class TestSemanticSearchTool:
    @pytest.mark.anyio
    async def test_with_results(self, mock_db):
        mock_messages = [
            SimpleNamespace(
                channel_id=100,
                message_id=1,
                text="Semantic result",
                date="2025-01-01",
                topic_id=None,
            ),
        ]
        mock_db.search_semantic_messages = AsyncMock(return_value=(mock_messages, 1))

        class FakeEmbeddingService:
            def __init__(self, _db, **_kwargs):
                pass

            async def index_pending_messages(self):
                return 0

            async def embed_query(self, query):
                assert query == "semantic"
                return [1.0, 0.0]

        with patch("tg_agent.services.embedding_service.EmbeddingService", FakeEmbeddingService):
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["semantic_search"]({"query": "semantic", "limit": 5})

        text = _text(result)
        assert "Семантически найдено 1 сообщений" in text
        assert "Semantic result" in text
        mock_db.search_semantic_messages.assert_awaited_once_with([1.0, 0.0], limit=5)

    @pytest.mark.anyio
    async def test_error_returns_text_not_exception(self, mock_db):
        class BrokenEmbeddingService:
            def __init__(self, _db, **_kwargs):
                pass

            async def embed_query(self, query):
                raise RuntimeError("vec unavailable")

        with patch("tg_agent.services.embedding_service.EmbeddingService", BrokenEmbeddingService):
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["semantic_search"]({"query": "semantic", "limit": 5})

        text = _text(result)
        assert "Ошибка семантического поиска" in text
        assert "vec unavailable" in text


# ---------------------------------------------------------------------------
# get_channels tool
# ---------------------------------------------------------------------------


class TestGetChannelsTool:
    """Tests for the get_channels tool handler."""

    @pytest.mark.anyio
    async def test_empty(self, mock_db):
        mock_db.get_channels = AsyncMock(return_value=[])
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["list_channels"]({})

        assert "Каналы не найдены" in _text(result)

    @pytest.mark.anyio
    async def test_with_channels(self, mock_db):
        mock_channels = [
            SimpleNamespace(
                channel_id=100,
                title="Active Channel",
                username="active_ch",
                is_active=True,
                is_filtered=False,
                channel_type="channel",
            ),
            SimpleNamespace(
                channel_id=200,
                title="Inactive Channel",
                username="inactive_ch",
                is_active=False,
                is_filtered=True,
                channel_type="channel",
            ),
        ]
        mock_db.get_channels = AsyncMock(return_value=mock_channels)
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["list_channels"]({})

        text = _text(result)
        assert "Каналы (2)" in text
        assert "@active_ch" in text
        assert "активен" in text
        assert "неактивен" in text
        assert "[отфильтрован]" in text

    @pytest.mark.anyio
    async def test_none_username(self, mock_db):
        """Channel with username=None omits username and still renders title plus channel_id."""
        mock_channels = [
            SimpleNamespace(
                channel_id=100,
                title="Private Channel",
                username=None,
                is_active=True,
                is_filtered=False,
                channel_type="channel",
            ),
        ]
        mock_db.get_channels = AsyncMock(return_value=mock_channels)
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["list_channels"]({})

        text = _text(result)
        assert "Private Channel" in text
        assert "channel_id=100" in text
        assert "@None" not in text

    @pytest.mark.anyio
    async def test_error_returns_text_not_exception(self, mock_db):
        """Tool catches DB errors and returns error text."""
        mock_db.get_channels = AsyncMock(side_effect=Exception("DB query failed"))
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["list_channels"]({})

        text = _text(result)
        assert "Ошибка получения каналов" in text
        assert "DB query failed" in text


# ---------------------------------------------------------------------------
# list_pipelines tool
# ---------------------------------------------------------------------------


class TestListPipelinesTool:
    @pytest.mark.anyio
    async def test_empty(self, mock_db):
        with patch("tg_agent.services.pipeline_service.PipelineService") as mock_svc:
            mock_svc.return_value.list_pipelines = AsyncMock(return_value=[])
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["list_pipelines"]({"active_only": False})

        assert "Пайплайны не найдены" in _text(result)

    @pytest.mark.anyio
    async def test_with_pipelines(self, mock_db):
        pipeline = SimpleNamespace(
            id=1,
            name="News Pipeline",
            is_active=True,
            llm_model="gpt-4o",
            publish_mode="auto",
            schedule_cron="0 */6 * * *",
            generation_backend="chain",
        )
        with patch("tg_agent.services.pipeline_service.PipelineService") as mock_svc:
            mock_svc.return_value.list_pipelines = AsyncMock(return_value=[pipeline])
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["list_pipelines"]({})

        text = _text(result)
        assert "News Pipeline" in text
        assert "id=1" in text
        assert "gpt-4o" in text


# ---------------------------------------------------------------------------
# list_pending_moderation tool
# ---------------------------------------------------------------------------


class TestListPendingModerationTool:
    @pytest.mark.anyio
    async def test_empty(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.generation_runs.list_pending_moderation = AsyncMock(return_value=[])
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["list_pending_moderation"]({})
        assert "Нет черновиков на модерации" in _text(result)

    @pytest.mark.anyio
    async def test_with_runs(self, mock_db):
        run = SimpleNamespace(
            id=42, pipeline_id=1, generated_text="Draft content here", created_at="2026-01-01"
        )
        mock_db.repos = MagicMock()
        mock_db.repos.generation_runs.list_pending_moderation = AsyncMock(return_value=[run])
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["list_pending_moderation"]({"limit": 10})
        text = _text(result)
        assert "run_id=42" in text
        assert "Draft content" in text


# ---------------------------------------------------------------------------
# approve_run / reject_run tools
# ---------------------------------------------------------------------------


class TestApproveRejectRunTools:
    @pytest.mark.anyio
    async def test_approve_success(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.generation_runs.get = AsyncMock(
            return_value=SimpleNamespace(id=1, moderation_status="pending")
        )
        mock_db.repos.generation_runs.set_moderation_status = AsyncMock()
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["approve_run"]({"run_id": 1})
        assert "одобрен" in _text(result)
        mock_db.repos.generation_runs.set_moderation_status.assert_awaited_once_with(
            1, "approved", origin="auto", actor="agent"
        )

    @pytest.mark.anyio
    async def test_reject_success(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.generation_runs.get = AsyncMock(
            return_value=SimpleNamespace(id=1, moderation_status="pending")
        )
        mock_db.repos.generation_runs.set_moderation_status = AsyncMock()
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["reject_run"]({"run_id": 1})
        assert "отклонён" in _text(result)
        mock_db.repos.generation_runs.set_moderation_status.assert_awaited_once_with(
            1, "rejected", origin="auto", actor="agent"
        )

    @pytest.mark.anyio
    async def test_approve_missing_run_id(self, mock_db):
        mock_db.repos = MagicMock()
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["approve_run"]({})
        assert "run_id обязателен" in _text(result)

    @pytest.mark.anyio
    async def test_approve_not_found(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.generation_runs.get = AsyncMock(return_value=None)
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["approve_run"]({"run_id": 999})
        assert "не найден" in _text(result)


# ---------------------------------------------------------------------------
# get_analytics_summary tool
# ---------------------------------------------------------------------------


class TestAnalyticsSummaryTool:
    @pytest.mark.anyio
    async def test_summary(self, mock_db):
        summary = {
            "total_generations": 50,
            "total_published": 30,
            "total_pending": 10,
            "total_rejected": 5,
            "pipelines_count": 3,
        }
        with patch("tg_agent.services.content_analytics_service.ContentAnalyticsService") as mock_svc:
            mock_svc.return_value.get_summary = AsyncMock(return_value=summary)
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["get_analytics_summary"]({})

        text = _text(result)
        assert "50" in text
        assert "30" in text
        assert "Опубликовано" in text


# ---------------------------------------------------------------------------
# get_trending_topics tool
# ---------------------------------------------------------------------------


class TestTrendingTopicsTool:
    @pytest.mark.anyio
    async def test_with_topics(self, mock_db):
        topics = [
            SimpleNamespace(keyword="AI", count=100),
            SimpleNamespace(keyword="blockchain", count=50),
        ]
        with patch("tg_agent.services.trend_service.TrendService") as mock_svc:
            mock_svc.return_value.get_trending_topics = AsyncMock(return_value=topics)
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["get_trending_topics"]({"days": 7, "limit": 10})

        text = _text(result)
        assert "AI" in text
        assert "100 упоминаний" in text

    @pytest.mark.anyio
    async def test_empty(self, mock_db):
        with patch("tg_agent.services.trend_service.TrendService") as mock_svc:
            mock_svc.return_value.get_trending_topics = AsyncMock(return_value=[])
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["get_trending_topics"]({})

        assert "не найдены" in _text(result)


# ---------------------------------------------------------------------------
# get_calendar tool
# ---------------------------------------------------------------------------


class TestCalendarTool:
    @pytest.mark.anyio
    async def test_with_events(self, mock_db):
        event = SimpleNamespace(
            run_id=1,
            pipeline_id=1,
            pipeline_name="News",
            moderation_status="approved",
            scheduled_time="2026-03-25T10:00:00",
            created_at="2026-03-24",
            preview="Upcoming post content preview",
        )
        with patch("tg_agent.services.content_calendar_service.ContentCalendarService") as mock_svc:
            mock_svc.return_value.get_upcoming = AsyncMock(return_value=[event])
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["get_calendar"]({"limit": 5})

        text = _text(result)
        assert "News" in text
        assert "run_id=1" in text

    @pytest.mark.anyio
    async def test_empty(self, mock_db):
        with patch("tg_agent.services.content_calendar_service.ContentCalendarService") as mock_svc:
            mock_svc.return_value.get_upcoming = AsyncMock(return_value=[])
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["get_calendar"]({})

        assert "Нет запланированных" in _text(result)


# ---------------------------------------------------------------------------
# get_pipeline_stats tool
# ---------------------------------------------------------------------------


class TestPipelineStatsTool:
    @pytest.mark.anyio
    async def test_with_stats(self, mock_db):
        stat = SimpleNamespace(
            pipeline_id=1,
            pipeline_name="News",
            total_generations=20,
            total_published=15,
            total_rejected=2,
            pending_moderation=3,
            success_rate=75.0,  # percent units, as the service returns it (#1616)
        )
        with patch("tg_agent.services.content_analytics_service.ContentAnalyticsService") as mock_svc:
            mock_svc.return_value.get_pipeline_stats = AsyncMock(return_value=[stat])
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["get_pipeline_stats"]({"pipeline_id": 1})

        text = _text(result)
        assert "News" in text
        assert "генераций=20" in text
        assert "75%" in text


# ---------------------------------------------------------------------------
# get_channel_stats tool
# ---------------------------------------------------------------------------


class TestChannelStatsTool:
    @pytest.mark.anyio
    async def test_with_stats(self, mock_db):
        mock_db.get_latest_stats_for_all = AsyncMock(
            return_value={100: SimpleNamespace(channel_id=100, subscriber_count=5000, avg_views=1200)}
        )
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["get_channel_stats"]({})
        text = _text(result)
        assert "channel_id=100" in text
        assert "5000" in text

    @pytest.mark.anyio
    async def test_empty(self, mock_db):
        mock_db.get_latest_stats_for_all = AsyncMock(return_value={})
        handlers = _get_tool_handlers(mock_db)

        result = await handlers["get_channel_stats"]({})
        assert "не собрана" in _text(result)


# ---------------------------------------------------------------------------
# run_pipeline tool
# ---------------------------------------------------------------------------


class TestRunPipelineTool:
    @pytest.mark.anyio
    async def test_missing_pipeline_id(self, mock_db):
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["run_pipeline"]({})
        assert "pipeline_id обязателен" in _text(result)

    @pytest.mark.anyio
    async def test_pipeline_not_found(self, mock_db):
        with patch("tg_agent.services.pipeline_service.PipelineService") as mock_svc:
            mock_svc.return_value.get = AsyncMock(return_value=None)
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["run_pipeline"]({"pipeline_id": 999})

        assert "не найден" in _text(result)

    @pytest.mark.anyio
    async def test_pipeline_inactive(self, mock_db):
        pipeline = SimpleNamespace(id=1, name="Inactive", is_active=False)
        with patch("tg_agent.services.pipeline_service.PipelineService") as mock_svc:
            mock_svc.return_value.get = AsyncMock(return_value=pipeline)
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["run_pipeline"]({"pipeline_id": 1})

        assert "неактивен" in _text(result)


# ---------------------------------------------------------------------------
# make_mcp_server factory
# ---------------------------------------------------------------------------


class TestMakeMcpServer:
    """Tests for make_mcp_server factory function."""

    def test_creates_server_returns_dict(self, mock_db):
        from tg_agent.agent.tools import make_mcp_server

        server = make_mcp_server(mock_db)
        assert server is not None
        assert isinstance(server, dict)
        assert server["name"] == "telegram_db"

    def test_server_has_instance(self, mock_db):
        from tg_agent.agent.tools import make_mcp_server

        server = make_mcp_server(mock_db)
        assert "instance" in server


# ---------------------------------------------------------------------------
# Image tools — DB provider loading
# ---------------------------------------------------------------------------


class TestImageToolsDBProviders:
    """Tests for image tools loading providers from DB."""

    async def test_generate_image_uses_db_providers(self, mock_db):
        """generate_image should load adapters from DB when config is provided."""
        fake_config = SimpleNamespace()

        mock_adapter = AsyncMock(return_value="/tmp/image.png")
        fake_configs = [SimpleNamespace(provider="together", enabled=True, api_key="test-key")]

        with (
            patch(
                "tg_agent.services.image_provider_service.ImageProviderService",
            ) as mock_prov_svc,
            patch(
                "tg_agent.services.image_generation_service.ImageGenerationService",
            ) as mock_img_svc,
        ):
            # Setup provider service mock
            prov_instance = mock_prov_svc.return_value
            prov_instance.load_provider_configs = AsyncMock(return_value=fake_configs)
            prov_instance.build_adapters.return_value = {"together": mock_adapter}

            # Setup image service mock
            img_instance = mock_img_svc.return_value
            img_instance.is_available = AsyncMock(return_value=True)
            img_instance.adapter_names = ["together"]
            img_instance.generate = AsyncMock(return_value="/tmp/image.png")

            handlers = _get_tool_handlers(mock_db, config=fake_config)
            result = await handlers["generate_image"]({"prompt": "a cat"})
            text = _text(result)

            assert "сгенерировано" in text.lower() or "/tmp/image.png" in text
            # Should have been created with adapters from DB
            mock_img_svc.assert_called_once_with(adapters={"together": mock_adapter})

    async def test_generate_image_falls_back_to_env(self, mock_db):
        """generate_image should fall back to env vars when no config provided."""
        with patch(
            "tg_agent.services.image_generation_service.ImageGenerationService",
        ) as mock_img_svc:
            img_instance = mock_img_svc.return_value
            img_instance.is_available = AsyncMock(return_value=False)

            handlers = _get_tool_handlers(mock_db)
            result = await handlers["generate_image"]({"prompt": "a cat"})
            text = _text(result)

            assert "не настроена" in text.lower() or "настройках" in text.lower()
            # Should have been created without adapters (env fallback)
            mock_img_svc.assert_called_once_with()

    async def test_list_image_providers_uses_db(self, mock_db):
        """list_image_providers should load from DB when config provided."""
        fake_config = SimpleNamespace()
        mock_adapter = AsyncMock()

        with (
            patch(
                "tg_agent.services.image_provider_service.ImageProviderService",
            ) as mock_prov_svc,
            patch(
                "tg_agent.services.image_generation_service.ImageGenerationService",
            ) as mock_img_svc,
        ):
            prov_instance = mock_prov_svc.return_value
            prov_instance.load_provider_configs = AsyncMock(
                return_value=[SimpleNamespace(provider="together", enabled=True, api_key="test-key")]
            )
            prov_instance.build_adapters.return_value = {"together": mock_adapter}

            img_instance = mock_img_svc.return_value
            img_instance.adapter_names = ["together"]

            handlers = _get_tool_handlers(mock_db, config=fake_config)
            result = await handlers["list_image_providers"]({})
            text = _text(result)

            assert "together" in text


# ---------------------------------------------------------------------------
# Config propagation — EmbeddingService & SearchEngine
# ---------------------------------------------------------------------------


class TestConfigPropagation:
    """Tests for config being properly passed to services."""

    async def test_embedding_service_receives_config(self, mock_db):
        """EmbeddingService should receive config from make_mcp_server."""
        fake_config = SimpleNamespace()

        with patch("tg_agent.services.embedding_service.EmbeddingService") as mock_cls:
            mock_cls.return_value = MagicMock()
            _get_tool_handlers(mock_db, config=fake_config)
            mock_cls.assert_called_once_with(mock_db, config=fake_config)

    async def test_embedding_service_none_config(self, mock_db):
        """EmbeddingService should receive config=None when no config provided."""
        with patch("tg_agent.services.embedding_service.EmbeddingService") as mock_cls:
            mock_cls.return_value = MagicMock()
            _get_tool_handlers(mock_db)
            mock_cls.assert_called_once_with(mock_db, config=None)

    async def test_run_pipeline_passes_config_to_search_engine(self, mock_db):
        """run_pipeline should pass config to SearchEngine."""
        fake_config = SimpleNamespace()

        with (
            patch("tg_agent.services.embedding_service.EmbeddingService") as mock_embed_cls,
            patch("tg_agent.search.engine.SearchEngine") as mock_search_cls,
            patch("tg_agent.services.content_generation_service.ContentGenerationService") as mock_gen_cls,
            patch("tg_agent.services.pipeline_service.PipelineService") as mock_pipe_cls,
            patch("tg_agent.services.image_generation_service.ImageGenerationService") as mock_img_cls,
        ):
            mock_embed_cls.return_value = MagicMock()
            mock_search_cls.return_value = MagicMock()
            mock_img_cls.return_value = MagicMock()

            mock_pipeline = SimpleNamespace(
                id=1, name="test", is_active=True, llm_model=None,
                prompt_template="test", publish_mode="moderated",
            )
            mock_pipe_cls.return_value.get = AsyncMock(return_value=mock_pipeline)

            mock_run = SimpleNamespace(
                id=1, generated_text="test output", moderation_status="pending",
            )
            mock_gen_cls.return_value.generate = AsyncMock(return_value=mock_run)

            handlers = _get_tool_handlers(mock_db, config=fake_config)
            await handlers["run_pipeline"]({"pipeline_id": 1})

            mock_search_cls.assert_called_with(mock_db, config=fake_config)


# ---------------------------------------------------------------------------
# refresh_channel_meta tool
# ---------------------------------------------------------------------------


class TestRefreshChannelMetaTool:
    @pytest.mark.anyio
    async def test_no_pool_returns_error(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers["refresh_channel_meta"]({"confirm": True})
        assert "требует Telegram-клиент" in _text(result)

    @pytest.mark.anyio
    async def test_requires_confirmation(self, mock_db):
        mock_pool = MagicMock()
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["refresh_channel_meta"]({})
        assert "confirm=true" in _text(result)

    @pytest.mark.anyio
    async def test_single_channel(self, mock_db):
        mock_pool = MagicMock()
        mock_pool.fetch_channel_meta = AsyncMock(return_value={
            "about": "Channel description", "linked_chat_id": 123, "has_comments": True,
        })
        mock_db.get_channels = AsyncMock(return_value=[
            SimpleNamespace(id=1, channel_id=100, title="News", username="news", channel_type="channel",
                            is_active=True, is_filtered=False),
        ])
        mock_db.update_channel_full_meta = AsyncMock()
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["refresh_channel_meta"]({"identifier": "news", "confirm": True})
        text = _text(result)
        assert "Метаданные обновлены" in text
        assert "News" in text
        mock_db.update_channel_full_meta.assert_awaited_once()

    @pytest.mark.anyio
    async def test_channel_not_found(self, mock_db):
        mock_pool = MagicMock()
        mock_db.get_channels = AsyncMock(return_value=[])
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["refresh_channel_meta"]({"identifier": "unknown", "confirm": True})
        assert "не найден" in _text(result)


# ---------------------------------------------------------------------------
# get_account_info tool
# ---------------------------------------------------------------------------


class TestGetAccountInfoTool:
    @pytest.mark.anyio
    async def test_no_pool_returns_error(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers["get_account_info"]({})
        text = _text(result)
        assert "live Telegram runtime unavailable" in text
        assert "disabled" not in text.lower()
        assert "sms" not in text.lower()
        assert "2fa" not in text.lower()

    @pytest.mark.anyio
    async def test_returns_info(self, mock_db):
        mock_pool = MagicMock()
        mock_pool.get_users_info = AsyncMock(return_value=[
            SimpleNamespace(phone="+1234567890", first_name="John", last_name="Doe",
                            username="johndoe", is_premium=True),
        ])
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(id=1, phone="+1234567890", is_active=True, is_primary=True, session_string="s"),
        ])
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_account_info"]({})
        text = _text(result)
        assert "John Doe" in text
        assert "@johndoe" in text
        assert "premium=да" in text
        assert "db_active=да" in text
        assert "db_primary=да" in text
        assert "session-present=да" in text

    @pytest.mark.anyio
    async def test_phone_prefix_filter_uses_live_pool(self, mock_db):
        mock_pool = MagicMock()
        mock_pool.get_users_info = AsyncMock(return_value=[
            SimpleNamespace(phone="+8613000000000", first_name="Alice", last_name="",
                            username=None, is_premium=False),
            SimpleNamespace(phone="+79990000000", first_name="Bob", last_name="",
                            username=None, is_premium=False),
        ])
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(id=1, phone="+8613000000000", is_active=True, is_primary=False, session_string="s"),
            SimpleNamespace(id=2, phone="+79990000000", is_active=True, is_primary=False, session_string="s"),
        ])
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_account_info"]({"phone": "+8613*"})
        text = _text(result)
        assert "+8613000000000" in text
        assert "+79990000000" not in text
        mock_pool.get_users_info.assert_awaited_once_with(include_avatar=False)

    @pytest.mark.anyio
    async def test_phone_filter_requires_wildcard_for_prefix_match(self, mock_db):
        mock_pool = MagicMock()
        mock_pool.get_users_info = AsyncMock(return_value=[
            SimpleNamespace(phone="+8613000000000", first_name="Alice", last_name="",
                            username=None, is_premium=False),
            SimpleNamespace(phone="+8613999999999", first_name="Ana", last_name="",
                            username=None, is_premium=False),
        ])
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(id=1, phone="+8613000000000", is_active=True, is_primary=False, session_string="s"),
            SimpleNamespace(id=2, phone="+8613999999999", is_active=True, is_primary=False, session_string="s"),
        ])
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_account_info"]({"phone": "+8613"})
        text = _text(result)
        assert "не найдены" in text
        assert "+8613000000000" not in text
        assert "+8613999999999" not in text

    @pytest.mark.anyio
    async def test_no_accounts(self, mock_db):
        mock_pool = MagicMock()
        mock_pool.get_users_info = AsyncMock(return_value=[])
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_account_info"]({})
        assert "не найдены" in _text(result)

    @pytest.mark.anyio
    async def test_connected_runtime_with_empty_profiles_is_not_reported_as_disconnected(self, mock_db):
        mock_pool = MagicMock()
        mock_pool.clients = {
            "+79000000001": object(),
            "+79000000002": object(),
            "+79000000003": object(),
            "+79000000004": object(),
        }
        mock_pool.get_users_info = AsyncMock(return_value=[])
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(id=1, phone="+79000000001", is_active=True, is_primary=True, session_string="s"),
            SimpleNamespace(id=2, phone="+79000000002", is_active=True, is_primary=False, session_string="s"),
            SimpleNamespace(id=3, phone="+79000000003", is_active=True, is_primary=False, session_string="s"),
            SimpleNamespace(id=4, phone="+79000000004", is_active=True, is_primary=False, session_string="s"),
        ])

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_account_info"]({})
        text = _text(result)

        assert "Runtime connected phones" in text
        assert "+79000000001" in text
        assert "+79000000004" in text
        assert "DB active accounts: 4" in text
        assert "do not treat this as disconnected" in text
        assert "not found" not in text.lower()

    @pytest.mark.anyio
    async def test_phone_filter_reports_connected_phone_when_profile_unavailable(self, mock_db):
        mock_pool = MagicMock()
        mock_pool.clients = {"+79000000003": object(), "+79000000004": object()}
        mock_pool.get_users_info = AsyncMock(return_value=[])
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(id=1, phone="+79000000003", is_active=True, is_primary=False, session_string="s"),
            SimpleNamespace(id=2, phone="+79000000004", is_active=True, is_primary=False, session_string="s"),
        ])

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_account_info"]({"phone": "+79000000003*"})
        text = _text(result)

        assert "+79000000003" in text
        assert "+79000000004" not in text
        assert "profiles unavailable" in text

    @pytest.mark.anyio
    async def test_profile_fetch_failure_keeps_diagnostic_and_names_the_reason(self, mock_db):
        """#2239: a raised profile fetch is a failed probe, not an empty answer —
        the tool keeps the connected-account state text and names the reason."""
        mock_pool = MagicMock()
        mock_pool.clients = {"+79000000003": object()}
        mock_pool.get_users_info = AsyncMock(side_effect=asyncio.TimeoutError())
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(id=1, phone="+79000000003", is_active=True, is_primary=False, session_string="s"),
        ])

        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["get_account_info"]({"phone": "+79000000003"})
        text = _text(result)

        assert "Runtime connected phones" in text
        assert "profiles unavailable" in text
        assert "TimeoutError" in text
        assert "Ошибка" not in text


# ---------------------------------------------------------------------------
# Scheduler tools  (set_scheduler_interval, cancel_scheduler_task, clear_pending_tasks)
# ---------------------------------------------------------------------------


class TestSetSchedulerIntervalTool:
    @pytest.mark.anyio
    async def test_requires_confirmation(self, mock_db):
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["set_scheduler_interval"]({"job_id": "collect_all", "minutes": 30})
        assert "confirm=true" in _text(result)

    @pytest.mark.anyio
    async def test_missing_job_id(self, mock_db):
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["set_scheduler_interval"]({"minutes": 30, "confirm": True})
        assert "job_id обязателен" in _text(result)

    @pytest.mark.anyio
    async def test_sets_interval(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.settings.set_setting = AsyncMock()
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["set_scheduler_interval"](
            {"job_id": "collect_all", "minutes": 60, "confirm": True}
        )
        assert "60 мин" in _text(result)
        mock_db.repos.settings.set_setting.assert_awaited_once_with("collect_interval_minutes", "60")

    @pytest.mark.anyio
    async def test_clamps_minutes(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.settings.set_setting = AsyncMock()
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["set_scheduler_interval"](
            {"job_id": "collect_all", "minutes": 9999, "confirm": True}
        )
        assert "1440 мин" in _text(result)

    @pytest.mark.anyio
    async def test_rejects_non_collect_all(self, mock_db):
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["set_scheduler_interval"](
            {"job_id": "custom_job", "minutes": 30, "confirm": True}
        )
        assert "только для 'collect_all'" in _text(result)


class TestCancelSchedulerTaskTool:
    @pytest.mark.anyio
    async def test_requires_confirmation(self, mock_db):
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["cancel_scheduler_task"]({"task_id": 1})
        assert "confirm=true" in _text(result)

    @pytest.mark.anyio
    async def test_cancels_task_and_enqueues_live_interrupt(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.tasks.cancel_collection_task = AsyncMock(return_value=True)
        _enable_command_queue(mock_db, command_id=77)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["cancel_scheduler_task"]({"task_id": 42, "confirm": True})
        assert "отменена" in _text(result)
        assert "77" in _text(result)
        cmd = mock_db.repos.telegram_commands.create_command.await_args.args[0]
        assert cmd.command_type == "collection.cancel_task"
        assert cmd.payload == {"task_id": 42}

    @pytest.mark.anyio
    async def test_task_not_found_skips_command(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.tasks.cancel_collection_task = AsyncMock(return_value=False)
        _enable_command_queue(mock_db)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["cancel_scheduler_task"]({"task_id": 999, "confirm": True})
        assert "не найдена" in _text(result)
        mock_db.repos.telegram_commands.create_command.assert_not_awaited()


class TestClearPendingTasksTool:
    @pytest.mark.anyio
    async def test_requires_confirmation(self, mock_db):
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["clear_pending_tasks"]({})
        assert "confirm=true" in _text(result)

    @pytest.mark.anyio
    async def test_clears_tasks_and_enqueues_worker_drain(self, mock_db):
        mock_db.repos = MagicMock()
        # #2349: the command names the rows the tool deleted — the worker's scope.
        mock_db.repos.tasks.list_pending_ids = AsyncMock(return_value=[41, 42])
        mock_db.repos.tasks.delete_pending_channel_tasks = AsyncMock(return_value=5)
        _enable_command_queue(mock_db, command_id=78)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["clear_pending_tasks"]({"confirm": True})
        assert "5" in _text(result)
        assert "78" in _text(result)
        cmd = mock_db.repos.telegram_commands.create_command.await_args.args[0]
        assert cmd.command_type == "collection.clear_pending"
        assert cmd.payload == {"task_ids": [41, 42]}


# ---------------------------------------------------------------------------
# Scheduler tools without a live manager — worker command fallback (#1568)
# ---------------------------------------------------------------------------


class TestSchedulerToolsWorkerFallback:
    @pytest.mark.anyio
    async def test_trigger_collection_enqueues_worker_command(self, mock_db):
        mock_db.repos = MagicMock()
        _enable_command_queue(mock_db, command_id=91)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["trigger_collection"]({"confirm": True})
        assert "Сбор запущен" in _text(result)
        assert "91" in _text(result)
        cmd = mock_db.repos.telegram_commands.create_command.await_args.args[0]
        assert cmd.command_type == "scheduler.trigger_collection"

    @pytest.mark.anyio
    async def test_trigger_collection_with_live_manager_skips_command(self, mock_db):
        mgr = MagicMock()
        mgr.trigger_now = AsyncMock(return_value={"enqueued": 3})
        handlers = _get_tool_handlers(
            mock_db, client_pool=MagicMock(), scheduler_manager=mgr
        )
        result = await handlers["trigger_collection"]({"confirm": True})
        assert "Сбор запущен" in _text(result)
        mgr.trigger_now.assert_awaited_once()

    @pytest.mark.anyio
    async def test_start_scheduler_sets_autostart_and_enqueues_reconcile(self, mock_db):
        mock_db.set_setting = AsyncMock()
        _enable_command_queue(mock_db, command_id=92)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["start_scheduler"]({"confirm": True})
        assert "запущен" in _text(result)
        mock_db.set_setting.assert_awaited_once_with("scheduler_autostart", "1")
        cmd = mock_db.repos.telegram_commands.create_command.await_args.args[0]
        assert cmd.command_type == "scheduler.reconcile"

    @pytest.mark.anyio
    async def test_stop_scheduler_clears_autostart_and_enqueues_reconcile(self, mock_db):
        mock_db.set_setting = AsyncMock()
        _enable_command_queue(mock_db)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["stop_scheduler"]({"confirm": True})
        assert "остановлен" in _text(result)
        mock_db.set_setting.assert_awaited_once_with("scheduler_autostart", "0")

    @pytest.mark.anyio
    async def test_toggle_scheduler_job_writes_disabled_key(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.settings.get_setting = AsyncMock(return_value=None)
        mock_db.repos.settings.record_setting_decision = AsyncMock()
        _enable_command_queue(mock_db)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["toggle_scheduler_job"]({"job_id": "sq_3"})
        assert "выключена" in _text(result)
        mock_db.repos.settings.record_setting_decision.assert_awaited_once_with(
            "scheduler_job_disabled:sq_3", "1", origin="auto", actor="agent"
        )

    @pytest.mark.anyio
    async def test_toggle_canonicalizes_legacy_pipeline_run_id(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.settings.get_setting = AsyncMock(return_value="1")
        mock_db.repos.settings.record_setting_decision = AsyncMock()
        _enable_command_queue(mock_db)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["toggle_scheduler_job"]({"job_id": "pipeline_run_5"})
        assert "включена" in _text(result)
        mock_db.repos.settings.record_setting_decision.assert_awaited_once_with(
            "scheduler_job_disabled:content_generate_5", "0", origin="auto", actor="agent"
        )


# ---------------------------------------------------------------------------
# get_search_query_stats tool
# ---------------------------------------------------------------------------


class TestGetSearchQueryStatsTool:
    @pytest.mark.anyio
    async def test_returns_stats(self, mock_db):
        fake_stats = [
            SimpleNamespace(day="2025-01-01", count=10),
            SimpleNamespace(day="2025-01-02", count=25),
        ]

        with patch("tg_agent.services.search_query_service.SearchQueryService") as mock_svc_cls:
            mock_svc_cls.return_value.get_daily_stats = AsyncMock(return_value=fake_stats)
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["get_search_query_stats"]({"sq_id": 1, "days": 7})

        text = _text(result)
        assert "2025-01-01" in text
        assert "2025-01-02" in text
        assert "25" in text

    @pytest.mark.anyio
    async def test_missing_sq_id(self, mock_db):
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["get_search_query_stats"]({})
        assert "sq_id обязателен" in _text(result)

    @pytest.mark.anyio
    async def test_empty_stats(self, mock_db):
        with patch("tg_agent.services.search_query_service.SearchQueryService") as mock_svc_cls:
            mock_svc_cls.return_value.get_daily_stats = AsyncMock(return_value=[])
            handlers = _get_tool_handlers(mock_db)
            result = await handlers["get_search_query_stats"]({"sq_id": 99, "days": 30})

        assert "Нет статистики" in _text(result)


# ---------------------------------------------------------------------------
# notification_dry_run tool
# ---------------------------------------------------------------------------


class TestNotificationDryRunTool:
    @pytest.mark.anyio
    async def test_no_active_queries(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.tasks.get_last_completed_collect_task = AsyncMock(return_value=None)
        mock_db.get_notification_queries = AsyncMock(return_value=[])
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["notification_dry_run"]({})
        assert "Нет активных" in _text(result)

    @pytest.mark.anyio
    async def test_returns_zero_when_no_since(self, mock_db):
        mock_db.repos = MagicMock()
        mock_db.repos.tasks.get_last_completed_collect_task = AsyncMock(return_value=None)
        sq = SimpleNamespace(id=1, query="test", name="Test Query")
        mock_db.get_notification_queries = AsyncMock(return_value=[sq])
        mock_db.repos.settings.get_setting = AsyncMock(return_value=None)
        handlers = _get_tool_handlers(mock_db)
        result = await handlers["notification_dry_run"]({})
        text = _text(result)
        assert "Test Query" in text
        assert "0 совпадений" in text

    @pytest.mark.anyio
    async def test_returns_actual_match_counts_via_production_predicate(self, mock_db):
        # Agent dry-run must use the SAME predicate as CLI/web (regex/substring), NOT FTS,
        # and count uncapped over the whole window (#838/3 + 5000-cap review). It now pages
        # via iter_messages_collected_since and matches with message_matches_query.
        from datetime import datetime, timezone

        from tg_agent.models import Message, SearchQuery

        mock_db.repos = MagicMock()
        completed_task = SimpleNamespace(
            completed_at=datetime(2025, 1, 15, 12, 0, tzinfo=timezone.utc)
        )
        mock_db.repos.tasks.get_last_completed_collect_task = AsyncMock(return_value=completed_task)
        sq = SearchQuery(id=1, query="hit", name="Test Query", is_regex=False, is_fts=False)
        mock_db.get_notification_queries = AsyncMock(return_value=[sq])
        mock_db.repos.settings.get_setting = AsyncMock(return_value=None)
        mock_db.get_channels = AsyncMock(return_value=[])
        # FTS path must NOT be used anymore.
        mock_db.search_messages_for_query_since = AsyncMock(return_value=([], 999))

        now = datetime(2025, 1, 15, 13, 0, tzinfo=timezone.utc)
        page = [
            Message(channel_id=1, message_id=i, text=("a hit here" if i < 5 else "no match"), date=now)
            for i in range(7)
        ]  # 5 of 7 contain "hit"

        async def _iter(since, page_size=5000):
            yield page

        mock_db.repos.messages.iter_messages_collected_since = _iter

        handlers = _get_tool_handlers(mock_db)
        result = await handlers["notification_dry_run"]({})
        text = _text(result)
        assert "5 совпадений" in text
        mock_db.search_messages_for_query_since.assert_not_awaited()


# ---------------------------------------------------------------------------
# list_photo_dialogs tool
# ---------------------------------------------------------------------------


class TestListPhotoDialogsTool:
    @pytest.mark.anyio
    async def test_no_pool(self, mock_db):
        handlers = _get_tool_handlers(mock_db, client_pool=None)
        result = await handlers["list_photo_dialogs"]({})
        assert "требует Telegram-клиент" in _text(result)

    @pytest.mark.anyio
    async def test_returns_dialogs(self, mock_db):
        mock_pool = MagicMock()
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(id=1, phone="+1234", is_primary=True),
        ])
        mock_db.get_setting = AsyncMock(return_value=None)

        with patch("tg_agent.services.channel_service.ChannelService") as mock_svc_cls:
            mock_svc_cls.return_value.get_my_dialogs = AsyncMock(return_value=[
                {"channel_id": 100, "channel_type": "channel", "title": "My Channel"},
            ])
            handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
            result = await handlers["list_photo_dialogs"]({})

        text = _text(result)
        assert "My Channel" in text
        assert "id=100" in text


# ---------------------------------------------------------------------------
# refresh_photo_dialogs tool
# ---------------------------------------------------------------------------


class TestRefreshPhotoDialogsTool:
    @pytest.mark.anyio
    async def test_requires_confirmation(self, mock_db):
        mock_pool = MagicMock()
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(id=1, phone="+1234", is_primary=True),
        ])
        mock_db.get_setting = AsyncMock(return_value=None)
        handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
        result = await handlers["refresh_photo_dialogs"]({})
        assert "confirm=true" in _text(result)

    @pytest.mark.anyio
    async def test_refreshes(self, mock_db):
        mock_pool = MagicMock()
        mock_db.get_accounts = AsyncMock(return_value=[
            SimpleNamespace(id=1, phone="+1234", is_primary=True),
        ])
        mock_db.get_setting = AsyncMock(return_value=None)

        with patch("tg_agent.services.channel_service.ChannelService") as mock_svc_cls:
            mock_svc_cls.return_value.get_my_dialogs = AsyncMock(return_value=[
                {"channel_id": 1, "title": "A"},
                {"channel_id": 2, "title": "B"},
            ])
            handlers = _get_tool_handlers(mock_db, client_pool=mock_pool)
            result = await handlers["refresh_photo_dialogs"]({"confirm": True})

        assert "2 диалогов" in _text(result)
