import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import public_share_bot as bot


class AdminWhitelistTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        bot.DYNAMIC_ADMIN_IDS.clear()

    def tearDown(self):
        bot.DYNAMIC_ADMIN_IDS.clear()

    def test_is_admin_includes_dynamic_whitelist(self):
        with patch.object(bot, "ADMIN_IDS", {100}):
            self.assertTrue(bot.is_admin(100))
            self.assertFalse(bot.is_admin(200))
            bot.DYNAMIC_ADMIN_IDS.add(200)
            self.assertTrue(bot.is_admin(200))

    async def test_add_admin_whitelist_ids_persists_and_updates_memory(self):
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=100),
            effective_chat=SimpleNamespace(type=bot.ChatType.PRIVATE),
            message=SimpleNamespace(text="200, 300", reply_text=AsyncMock()),
            callback_query=None,
        )
        context = SimpleNamespace(user_data={"ad_edit": {"slot": "__admin__", "field": "admin_add"}})
        with (
            patch.object(bot, "ADMIN_IDS", {100}),
            patch.object(bot, "is_content_protected", AsyncMock(return_value=False)),
            patch.object(bot, "execute_db", AsyncMock()) as db,
            patch.object(bot, "show_admin_whitelist_panel", AsyncMock()) as panel,
        ):
            handled = await bot.process_ad_admin_input(update, context)

        self.assertTrue(handled)
        self.assertIn(200, bot.DYNAMIC_ADMIN_IDS)
        self.assertIn(300, bot.DYNAMIC_ADMIN_IDS)
        self.assertNotIn("ad_edit", context.user_data)
        self.assertEqual(db.await_count, 2)
        panel.assert_awaited_once()

    async def test_remove_dynamic_admin_via_callback(self):
        bot.DYNAMIC_ADMIN_IDS.add(200)
        query = SimpleNamespace(
            from_user=SimpleNamespace(id=100),
            answer=AsyncMock(),
            message=SimpleNamespace(chat_id=100, message_id=10, reply_text=AsyncMock()),
        )
        update = SimpleNamespace(
            callback_query=query,
            effective_chat=SimpleNamespace(type=bot.ChatType.PRIVATE),
        )
        context = SimpleNamespace(user_data={}, bot_data={})
        with (
            patch.object(bot, "ADMIN_IDS", {100}),
            patch.object(bot, "execute_db", AsyncMock()) as db,
            patch.object(bot, "show_admin_whitelist_panel", AsyncMock()) as panel,
        ):
            await bot.handle_ad_callback(update, context, ["ad", "admin_del", "200"])

        self.assertNotIn(200, bot.DYNAMIC_ADMIN_IDS)
        self.assertIn("DELETE FROM admin_whitelist", db.call_args.args[0])
        panel.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
