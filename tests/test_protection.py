import ast
import inspect
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
import public_share_bot as bot


class ProtectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_setting_values(self):
        for row, expected in [(None, False), (('false',), False), (('true',), True)]:
            with self.subTest(row=row), patch.object(bot, 'execute_db', AsyncMock(return_value=row)):
                self.assertEqual(await bot.is_content_protected(), expected)

    async def test_group_reply_respects_toggle_and_keeps_cleanup(self):
        for enabled in [False, True]:
            message = SimpleNamespace(text='教程', reply_text=AsyncMock(return_value=SimpleNamespace(chat_id=-123, message_id=88)))
            update = SimpleNamespace(message=message, effective_user=SimpleNamespace(id=7, is_bot=False))
            context = SimpleNamespace(bot_data={'bot_username': 'testbot'})
            with (patch.object(bot, 'is_content_protected', AsyncMock(return_value=enabled)),
                  patch.object(bot, 'execute_db', AsyncMock(side_effect=[('share1', '资源'), None])) as db):
                await bot.group_keyword_handler(update, context)
            self.assertIs(message.reply_text.call_args.kwargs['protect_content'], enabled)
            self.assertIn('pending_link_deletions', db.call_args.args[0])

    async def test_non_admin_cannot_toggle(self):
        query = SimpleNamespace(from_user=SimpleNamespace(id=7), answer=AsyncMock())
        with patch.object(bot, 'is_admin', return_value=False), patch.object(bot, 'execute_db', AsyncMock()) as db:
            self.assertTrue(await bot.handle_ad_callback(SimpleNamespace(callback_query=query), SimpleNamespace(), ['ad', 'protection_toggle']))
        db.assert_not_awaited()
        query.answer.assert_awaited_once()

    async def test_admin_toggle_persists_and_refreshes_panel(self):
        query = SimpleNamespace(from_user=SimpleNamespace(id=7), answer=AsyncMock())
        update = SimpleNamespace(callback_query=query, effective_chat=SimpleNamespace(type=bot.ChatType.PRIVATE))
        with (patch.object(bot, 'is_admin', return_value=True), patch.object(bot, 'execute_db', AsyncMock()) as db,
              patch.object(bot, 'show_ads_panel', AsyncMock()) as panel):
            await bot.handle_ad_callback(update, SimpleNamespace(), ['ad', 'protection_toggle'])
        self.assertEqual(db.call_args.args[1], (bot.CONTENT_PROTECTION_SETTING_KEY, 7))
        self.assertTrue(db.call_args.kwargs['commit'])
        panel.assert_awaited_once()

    def test_all_public_message_paths_include_protection(self):
        for node in ast.walk(ast.parse(inspect.getsource(bot))):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            if node.func.attr not in {'reply_text', 'send_message', 'copy_message', 'copy_messages'}:
                continue
            if any(k.arg == 'chat_id' and isinstance(k.value, ast.Name) and k.value.id == 'PRIVATE_CHANNEL_ID' for k in node.keywords):
                continue
            self.assertIn('protect_content', [k.arg for k in node.keywords], f'line {node.lineno}')
