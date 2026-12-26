import unittest
from unittest.mock import AsyncMock, patch

import public_share_bot as bot


class ConfigurationTests(unittest.TestCase):
    def test_parse_multiple_admin_ids_and_remove_duplicates(self):
        self.assertEqual(bot.parse_admin_ids("123, 456,123"), {123, 456})

    def test_reject_invalid_admin_id(self):
        with self.assertRaises(ValueError):
            bot.parse_admin_ids("123,username")


class ShareIdGenerationTests(unittest.IsolatedAsyncioTestCase):
    async def test_generate_unique_share_id_returns_4_digits_and_retries_collision(self):
        with (
            patch.object(bot.secrets, "randbelow", side_effect=[42, 7]),
            patch.object(bot, "execute_db", AsyncMock(side_effect=[(1,), None])) as db,
        ):
            share_id = await bot.generate_unique_share_id()
        self.assertEqual(share_id, "0007")
        self.assertRegex(share_id, r"^\d{4}$")
        self.assertEqual(db.await_count, 2)


class AdvertisementTests(unittest.TestCase):
    def test_ad_url_allowlist(self):
        self.assertTrue(bot.is_valid_ad_url("https://t.me/example"))
        self.assertTrue(bot.is_valid_ad_url("tg://resolve?domain=example"))
        self.assertFalse(bot.is_valid_ad_url("javascript:alert(1)"))
        self.assertFalse(bot.is_valid_ad_url("example.com"))

    def test_ad_html_escapes_admin_content(self):
        rendered = bot.format_ad_html(("<b>not markup</b>", "点&开", "https://example.com?a=1&b=2", False))
        self.assertIn("&lt;b&gt;not markup&lt;/b&gt;", rendered)
        self.assertIn("点&amp;开", rendered)
        self.assertIn("a=1&amp;b=2", rendered)

    def test_ad_html_preserves_telegram_rich_text(self):
        rendered = bot.format_ad_html(('<b>粗体</b> <a href="https://t.me/example">超链接</a>', "查看", "", True))
        self.assertIn('<b>粗体</b>', rendered)
        self.assertIn('<a href="https://t.me/example">超链接</a>', rendered)

    def test_link_only_ad_is_rendered(self):
        rendered = bot.format_ad_html(("", "立即查看", "https://example.com", True))
        self.assertNotIn("广告", rendered)
        self.assertIn("立即查看", rendered)
        self.assertIn("https://example.com", rendered)

    def test_empty_ad_renders_nothing(self):
        self.assertEqual(bot.format_ad_html(None), "")

    def test_broadcast_callbacks_fit_telegram_limit(self):
        callback_values = (
            "ad:broadcast",
            "ad:broadcast_confirm",
            "ad:broadcast_cancel",
            "ad:membership_toggle",
        )
        self.assertTrue(all(len(value.encode("utf-8")) <= 64 for value in callback_values))

    def test_parse_ad_buttons_supports_three_in_one_row_and_flexible_separators(self):
        rows = bot.parse_ad_buttons(
            "按钮1 - t.me/a && 按钮2 - t.me/b && 按钮3 - https://example.com/x-y?a=1&b=2\n"
            "按钮4-t.me/d | 按钮5 - t.me/e | 按钮6 - popup:测试弹窗"
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual(len(rows[0]), 3)
        self.assertEqual([b["text"] for b in rows[0]], ["按钮1", "按钮2", "按钮3"])
        self.assertEqual(rows[0][2]["url"], "https://example.com/x-y?a=1&b=2")
        self.assertEqual(len(rows[1]), 3)
        self.assertEqual([b["text"] for b in rows[1]], ["按钮4", "按钮5", "按钮6"])
        self.assertEqual(rows[1][0]["url"], "https://t.me/d")
        self.assertEqual(rows[1][2]["popup"], "测试弹窗")


class PaginationTests(unittest.TestCase):
    def test_share_pagination_keeps_share_id(self):
        keyboard = bot.create_pagination_keyboard(2, 3, "spage", "share_123")
        callback_values = [button.callback_data for row in keyboard for button in row if button.callback_data]
        self.assertIn("spage:1:share_123", callback_values)
        self.assertIn("spage:3:share_123", callback_values)


class MembershipSettingTests(unittest.IsolatedAsyncioTestCase):
    async def test_membership_is_disabled_for_false_setting(self):
        with patch.object(bot, "execute_db", AsyncMock(return_value=("false",))):
            self.assertFalse(await bot.is_membership_required())

    async def test_membership_is_enabled_for_true_setting(self):
        with patch.object(bot, "execute_db", AsyncMock(return_value=("true",))):
            self.assertTrue(await bot.is_membership_required())

    def test_membership_requires_both_environment_values(self):
        with (
            patch.object(bot, "REQUIRED_GROUP_ID", "-100123"),
            patch.object(bot, "GROUP_INVITE_LINK", None),
        ):
            self.assertFalse(bot.membership_configured())


if __name__ == "__main__":
    unittest.main()
