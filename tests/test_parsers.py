from __future__ import annotations

import pytest

from tg_agent.parsers import (
    bare_channel_id,
    deduplicate_identifiers,
    extract_identifiers,
    marked_channel_id,
    normalize_identifier,
    parse_file,
    parse_identifiers,
)


class TestBareChannelId:
    @pytest.mark.parametrize(
        "channel_id,expected",
        [
            # Bare-positive storage convention — used verbatim.
            (1234567890, 1234567890),
            # Regression #633-9: a bare id starting with 100 must NOT be truncated.
            (1001900182, 1001900182),
            (1001900183, 1001900183),
            # Telethon marked form -100<bare> is normalised to the bare id.
            (-1001234567890, 1234567890),
            (-1001001900182, 1001900182),
            # A plain negative id without the -100 marker just loses the sign.
            (-1234567890, 1234567890),
        ],
    )
    def test_bare_channel_id(self, channel_id, expected):
        assert bare_channel_id(channel_id) == expected


class TestMarkedChannelId:
    @pytest.mark.parametrize(
        "channel_id,expected",
        [
            # A bare-positive id is the bare channel id (#1926) — marked form.
            (1234567890, -1001234567890),
            (1900000107, -1001900000107),
            # Already-marked and plain-negative ids pass through untouched.
            (-1001234567890, -1001234567890),
            (-123, -123),
        ],
    )
    def test_marked_channel_id(self, channel_id, expected):
        assert marked_channel_id(channel_id) == expected

    @pytest.mark.parametrize("channel_id", [1234567890, 1001900182, 1900000107])
    def test_round_trip_with_bare_channel_id(self, channel_id):
        assert bare_channel_id(marked_channel_id(channel_id)) == channel_id


class TestParseIdentifiers:
    def test_newlines(self):
        text = "@channel1\n@channel2\n@channel3"
        assert parse_identifiers(text) == ["@channel1", "@channel2", "@channel3"]

    def test_commas(self):
        text = "@ch1, @ch2, @ch3"
        assert parse_identifiers(text) == ["@ch1", "@ch2", "@ch3"]

    def test_semicolons(self):
        text = "@ch1; @ch2; @ch3"
        assert parse_identifiers(text) == ["@ch1", "@ch2", "@ch3"]

    def test_tabs(self):
        text = "@ch1\t@ch2\t@ch3"
        assert parse_identifiers(text) == ["@ch1", "@ch2", "@ch3"]

    def test_mixed_separators(self):
        text = "@ch1, @ch2\n@ch3; @ch4"
        assert parse_identifiers(text) == ["@ch1", "@ch2", "@ch3", "@ch4"]

    def test_tme_links(self):
        text = "t.me/channel1\nhttps://t.me/channel2"
        result = parse_identifiers(text)
        assert result == ["t.me/channel1", "https://t.me/channel2"]

    def test_numeric_ids(self):
        text = "-1001234567890\n-1009876543210"
        result = parse_identifiers(text)
        assert result == ["-1001234567890", "-1009876543210"]

    def test_empty_lines_skipped(self):
        text = "@ch1\n\n\n@ch2\n  \n@ch3"
        assert parse_identifiers(text) == ["@ch1", "@ch2", "@ch3"]

    def test_comments_skipped(self):
        text = "# This is a comment\n@ch1\n# Another comment\n@ch2"
        assert parse_identifiers(text) == ["@ch1", "@ch2"]

    def test_quotes_stripped(self):
        text = "\"@ch1\", '@ch2'"
        assert parse_identifiers(text) == ["@ch1", "@ch2"]

    def test_empty_input(self):
        assert parse_identifiers("") == []
        assert parse_identifiers("  \n  \n  ") == []


class TestExtractIdentifiers:
    def test_full_tme_links(self):
        text = "Check https://t.me/channel1 and https://t.me/channel2 for info"
        result = extract_identifiers(text)
        assert "https://t.me/channel1" in result
        assert "https://t.me/channel2" in result

    def test_bare_tme_links(self):
        text = "Go to t.me/mychannel for updates"
        result = extract_identifiers(text)
        assert "t.me/mychannel" in result

    def test_usernames(self):
        text = "Follow @testchannel and @another_one for news"
        result = extract_identifiers(text)
        assert "@testchannel" in result
        assert "@another_one" in result

    def test_negative_ids(self):
        text = "Channel ID: -1001234567890, also -1009876543210"
        result = extract_identifiers(text)
        assert "-1001234567890" in result
        assert "-1009876543210" in result

    def test_mixed_in_garbage(self):
        text = """
        Some random text here. Visit https://t.me/news_channel for breaking news.
        Also check @crypto_signals — it's great! The ID is -1001122334455.
        More junk: t.me/another_one is also good.
        Not a channel: example.com, hello@world.com
        """
        result = extract_identifiers(text)
        assert "https://t.me/news_channel" in result
        assert "@crypto_signals" in result
        assert "-1001122334455" in result
        assert "t.me/another_one" in result

    def test_no_false_positives_on_email(self):
        text = "email user@example.com shouldn't match short @usr"
        result = extract_identifiers(text)
        # @example might match (4+ chars after @), but @usr (3 chars) should not
        assert not any("@usr" == r for r in result)

    def test_username_min_length(self):
        # @ab is too short (3 chars total, need 5+), @abcde is valid
        text = "@ab @abcde"
        result = extract_identifiers(text)
        assert "@ab" not in result
        assert "@abcde" in result

    def test_invite_links(self):
        text = "Join https://t.me/+AbCdEf123 for the group"
        result = extract_identifiers(text)
        assert "https://t.me/+AbCdEf123" in result

    def test_extract_identifier_strips_trailing_sentence_period(self):
        # Regression #971: the sentence period must not be captured into the link,
        # otherwise normalize_identifier yields 'unknown' and the channel is lost.
        text = "Subscribe to https://t.me/durov. It is great."
        result = extract_identifiers(text)
        assert "https://t.me/durov" in result
        assert "https://t.me/durov." not in result

    def test_normalize_identifier_handles_trailing_slash(self):
        # Regression #971: a trailing slash is a valid t.me link, not 'unknown'.
        assert normalize_identifier("t.me/durov/") == ("durov", "username")
        assert normalize_identifier("https://t.me/durov/") == ("durov", "username")

    def test_empty_text(self):
        assert extract_identifiers("") == []

    def test_no_identifiers(self):
        assert extract_identifiers("just some random text without any links") == []

    def test_does_not_match_not_tme(self):
        text = "Visit not.me/channel for something else"
        result = extract_identifiers(text)
        # Should not match because of negative lookbehind
        assert not any("not.me" in r for r in result)

    def test_csv_like_text(self):
        text = '"@chan1","name","https://t.me/chan2"\n"@chan3","other","-1001234567890"'
        result = extract_identifiers(text)
        assert "@chan1" in result
        assert "https://t.me/chan2" in result
        assert "@chan3" in result
        assert "-1001234567890" in result


class TestParseFile:
    def _make_xlsx(self, data: list[list]) -> bytes:
        import io

        import openpyxl

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        for row in data:
            ws.append(row)
        buf = io.BytesIO()
        wb.save(buf)
        return buf.getvalue()

    def test_txt_bytes(self):
        content = b"@channel1\nhttps://t.me/channel2\n-1001234567890"
        result = parse_file(content, "channels.txt")
        assert "@channel1" in result
        assert "https://t.me/channel2" in result
        assert "-1001234567890" in result

    def test_csv_bytes(self):
        content = b'"name","link"\n"Test","https://t.me/ch1"\n"Other","@chan2"'
        result = parse_file(content, "data.csv")
        assert "https://t.me/ch1" in result
        assert "@chan2" in result

    def test_csv_bom(self):
        content = b"\xef\xbb\xbf@channel1\n@channel2"
        result = parse_file(content, "bom.csv")
        assert "@channel1" in result
        assert "@channel2" in result

    def test_xlsx_bytes(self):
        data = [
            ["Name", "Link"],
            ["Chan1", "https://t.me/channel1"],
            ["Chan2", "@mychannel"],
        ]
        content = self._make_xlsx(data)
        result = parse_file(content, "channels.xlsx")
        assert "https://t.me/channel1" in result
        assert "@mychannel" in result

    def test_xlsx_negative_ids(self):
        data = [["ID"], ["-1001234567890"], ["-1009876543210"]]
        content = self._make_xlsx(data)
        result = parse_file(content, "ids.xlsx")
        assert "-1001234567890" in result
        assert "-1009876543210" in result

    def test_xlsx_multiple_sheets(self):
        import io

        import openpyxl

        wb = openpyxl.Workbook()
        ws1 = wb.active
        assert ws1 is not None
        ws1.append(["@chan1"])
        ws2 = wb.create_sheet("Sheet2")
        ws2.append(["https://t.me/chan2"])
        buf = io.BytesIO()
        wb.save(buf)
        content = buf.getvalue()

        result = parse_file(content)
        assert "@chan1" in result
        assert "https://t.me/chan2" in result

    def test_xlsx_empty(self):
        content = self._make_xlsx([])
        result = parse_file(content, "empty.xlsx")
        assert result == []

    def test_binary_garbage(self):
        content = bytes(range(256))
        result = parse_file(content, "garbage.bin")
        # Should not crash, may return empty or some matches from latin-1 decode
        assert isinstance(result, list)

    def test_no_filename(self):
        content = b"@testchan\nhttps://t.me/other"
        result = parse_file(content)
        assert "@testchan" in result
        assert "https://t.me/other" in result

    def test_latin1_fallback(self):
        # Invalid utf-8 but valid latin-1 with an identifier
        content = b"@validchan\xff\xfe some text"
        result = parse_file(content, "weird.txt")
        assert "@validchan" in result

    # #2039: a line holding exactly one value is a list row and is read like the
    # text argument of the same command — a bare username used to vanish here.
    def test_txt_list_keeps_a_bare_username(self):
        content = b"@ml_notes_example\ndev_spot_example"
        assert parse_file(content, "channels.txt") == ["@ml_notes_example", "dev_spot_example"]

    def test_txt_list_keeps_the_forms_the_text_argument_accepts(self):
        content = "dev_spot_example\n123456789\nt.me/durov/456\n\"@quoted_chan\"\n".encode()
        assert parse_file(content, "list.txt") == [
            "dev_spot_example",
            "123456789",
            "t.me/durov/456",
            "@quoted_chan",
        ]

    def test_comment_line_is_skipped_like_for_the_text_argument(self):
        """A commented-out channel stays commented out, as when the text is the argument."""
        content = b"@foo\n# @barred\n# https://t.me/baz\n#TODO\ndev_spot_example"
        assert parse_file(content, "channels.txt") == ["@foo", "dev_spot_example"]
        assert parse_file(content, "channels.txt") == parse_identifiers(content.decode())

    def test_list_rows_and_scanned_rows_share_a_file(self):
        content = b"@ml_notes_example\ndev_spot_example\n\"Test\",\"https://t.me/ch1\"\n# a comment"
        assert parse_file(content) == ["@ml_notes_example", "dev_spot_example", "https://t.me/ch1"]

    # Everything that is not a list row keeps the scan: a title or a header
    # looks exactly like a bare username.
    def test_row_with_several_values_never_yields_a_bare_word(self):
        content = b'"name","link"\n"Test","https://t.me/ch1"\n"Other","@chan2"'
        assert parse_file(content, "data.csv") == ["https://t.me/ch1", "@chan2"]

    def test_xlsx_titles_and_headers_are_not_identifiers(self):
        data = [["Name", "Link"], ["Chan1", "https://t.me/channel1"], ["Chan2", "@mychannel"]]
        assert parse_file(self._make_xlsx(data), "channels.xlsx") == [
            "https://t.me/channel1",
            "@mychannel",
        ]

    def test_prose_line_is_not_taken_as_one_identifier(self):
        content = b"Visit https://t.me/channel1 for more\nAlso see t.me/another_one here"
        assert parse_file(content, "notes.txt") == ["https://t.me/channel1", "t.me/another_one"]

    # #2106: a csv opens with the row naming its column. In a single-column csv
    # that row stands alone on its line, exactly like a bare username in a list.
    @pytest.mark.parametrize("filename", ["channels.csv", "channels.CSV"])
    def test_single_column_csv_header_is_not_an_identifier(self, filename):
        content = b"username\n@chan_one\n@chan_two"
        assert parse_file(content, filename) == ["@chan_one", "@chan_two"]

    def test_csv_header_is_skipped_over_bare_usernames(self):
        content = b"delay_RAG\nchan_one\nchan_two"
        assert parse_file(content, "channels.csv") == ["chan_one", "chan_two"]

    def test_csv_header_that_is_no_channel_is_skipped(self):
        content = "Канал\n@chan_one\n@chan_two".encode()
        assert parse_file(content, "channels.csv") == ["@chan_one", "@chan_two"]

    def test_the_name_tells_a_csv_from_a_list(self):
        content = b"username\n@chan_one\n@chan_two"
        assert parse_file(content, "channels.txt") == ["username", "@chan_one", "@chan_two"]

    def test_txt_list_keeps_a_bare_first_line(self):
        content = b"chan_one\n@chan_two"
        assert parse_file(content, "channels.txt") == ["chan_one", "@chan_two"]

    @pytest.mark.parametrize(
        "first",
        ["@chan_one", "https://t.me/chan_one", "t.me/+AbCdEf123", "-1001234567890", "123456789"],
    )
    def test_headerless_csv_keeps_its_first_channel(self, first):
        content = f"{first}\n@chan_two".encode()
        assert parse_file(content, "channels.csv") == [first, "@chan_two"]

    # Review of #2106: a `#` line or a blank one above the header is not a row.
    def test_csv_header_after_a_comment_line_is_skipped(self):
        content = b"# my list\nusername\n@chan_one"
        assert parse_file(content, "channels.csv") == ["@chan_one"]

    def test_csv_header_after_a_blank_line_is_skipped(self):
        content = b"\nusername\n@chan_one"
        assert parse_file(content, "channels.csv") == ["@chan_one"]

    def test_headerless_csv_keeps_the_identifiers_of_a_first_row_with_a_title(self):
        content = b"Test,https://t.me/ch1\nOther,@chan2"
        assert parse_file(content, "data.csv") == ["https://t.me/ch1", "@chan2"]


class TestDeduplicateIdentifiers:
    def test_case_insensitive(self):
        identifiers = ["@Channel1", "@channel1", "@CHANNEL1"]
        result = deduplicate_identifiers(identifiers)
        assert result == ["@Channel1"]

    def test_preserves_order(self):
        identifiers = ["@ch3", "@ch1", "@ch2", "@ch1"]
        result = deduplicate_identifiers(identifiers)
        assert result == ["@ch3", "@ch1", "@ch2"]

    def test_strips_whitespace(self):
        identifiers = ["@ch1 ", " @ch1", "@ch1"]
        result = deduplicate_identifiers(identifiers)
        assert result == ["@ch1 "]

    def test_empty_list(self):
        assert deduplicate_identifiers([]) == []

    def test_no_duplicates(self):
        identifiers = ["@ch1", "@ch2", "@ch3"]
        result = deduplicate_identifiers(identifiers)
        assert result == identifiers


class TestNormalizeIdentifier:
    """Tests for normalize_identifier function."""

    @pytest.mark.parametrize(
        ("identifier", "expected_value", "expected_kind"),
        [
            ("@TestChannel", "testchannel", "username"),
            ("@TESTCHANNEL", "testchannel", "username"),
            ("https://t.me/channel1", "channel1", "username"),
            ("t.me/channel1", "channel1", "username"),
            ("t.me/channel/123", "channel", "username"),
            ("https://t.me/channel/456", "channel", "username"),
            # Invite links are NOT public usernames (audit #835/17).
            ("https://t.me/+AbCdEfGh123", "AbCdEfGh123", "invite"),
            ("t.me/+AbCdEfGh123", "AbCdEfGh123", "invite"),
            ("t.me/joinchat/AbCdEfGh", "AbCdEfGh", "invite"),
            ("-1001234567890", "-1001234567890", "numeric_id"),
            ("123456789", "123456789", "numeric_id"),
            ("testchan", "testchan", "username"),
            ("abc", "abc", "unknown"),
            ("", "", "unknown"),
            ("   ", "", "unknown"),
            ("garbage!%^&*", "garbage!%^&*", "unknown"),
            ("  @TestChannel  ", "testchannel", "username"),
        ],
    )
    def test_normalizes_identifier(self, identifier, expected_value, expected_kind):
        value, kind = normalize_identifier(identifier)
        assert value == expected_value
        assert kind == expected_kind
