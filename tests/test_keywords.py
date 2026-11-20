import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from telegram.error import NetworkError, BadRequest, Forbidden
import public_share_bot as bot


class KeywordTests(unittest.TestCase):
    def test_normalization(self):
        self.assertEqual(bot.parse_keywords(' 电影，ＡＢＣ\n教程 '), ['电影', 'abc', '教程'])

    def test_duplicate_keywords_rejected(self):
        for value in ['教程,教程', 'ABC,abc', 'ＡＢＣ,abc', ' 教程 ,教程 ']:
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, '关键词不能重复'):
                bot.parse_keywords(value)

    def test_invalid_keywords(self):
        for value in ['', ',，', '字' * 51, '/start', ','.join(str(i) for i in range(11))]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                bot.parse_keywords(value)


class KeywordFlowTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        protection = patch.object(bot, 'is_content_protected', AsyncMock(return_value=False))
        protection.start()
        self.addCleanup(protection.stop)

    def context(self):
        return SimpleNamespace(bot=SimpleNamespace(delete_message=AsyncMock()), bot_data={'bot_username': 'testbot'}, user_data={})

    def update(self, text='教程'):
        return SimpleNamespace(
            effective_user=SimpleNamespace(id=7, is_bot=False),
            message=SimpleNamespace(text=text, reply_text=AsyncMock(return_value=SimpleNamespace(chat_id=-123, message_id=88, delete=AsyncMock())))
        )

    async def test_group_match_persists_reply_for_cleanup(self):
        update = self.update()
        with patch.object(bot, 'execute_db', AsyncMock(side_effect=[('share1', '教程资源'), None])) as db:
            await bot.group_keyword_handler(update, self.context())
        self.assertIn('https://t.me/testbot?start=share1', update.message.reply_text.call_args.args[0])
        self.assertEqual(db.call_args.args[1], (-123, 88))
        self.assertIn('pending_link_deletions', db.call_args.args[0])

    async def test_unmatched_group_message_silent(self):
        update = self.update()
        with patch.object(bot, 'execute_db', AsyncMock(return_value=None)):
            await bot.group_keyword_handler(update, self.context())
        update.message.reply_text.assert_not_awaited()

    async def test_persistence_failure_removes_reply_immediately(self):
        update = self.update()
        with patch.object(bot, 'execute_db', AsyncMock(side_effect=[('s', '资源'), RuntimeError('database unavailable')])):
            with self.assertRaises(RuntimeError):
                await bot.group_keyword_handler(update, self.context())
        update.message.reply_text.return_value.delete.assert_awaited_once()

    async def test_deleted_resource_cannot_set_keywords(self):
        context, update = self.context(), self.update()
        context.user_data['keyword_share_id'] = 'deleted'
        with patch.object(bot, 'replace_resource_keywords', AsyncMock(return_value=False)):
            await bot.save_keyword_input(update, context)
        self.assertNotIn('keyword_share_id', context.user_data)
        self.assertIn('资源已删除', update.message.reply_text.call_args.args[0])

    async def test_conflict_keeps_editing_state(self):
        context, update = self.context(), self.update()
        context.user_data['keyword_share_id'] = 's'
        with patch.object(bot, 'replace_resource_keywords', AsyncMock(side_effect=bot.psycopg2.errors.UniqueViolation())):
            await bot.save_keyword_input(update, context)
        self.assertEqual(context.user_data['keyword_share_id'], 's')
        self.assertIn('原来的设置保持不变', update.message.reply_text.call_args.args[0])

    async def test_cleanup_success_and_already_deleted(self):
        for error in [None, BadRequest('Message to delete not found')]:
            context = self.context()
            context.bot.delete_message.side_effect = error
            with patch.object(bot, 'execute_db', AsyncMock(side_effect=[[(-123, 88)], None])) as db:
                await bot.delete_expired_links(context)
            context.bot.delete_message.assert_awaited_once_with(chat_id=-123, message_id=88)
            self.assertTrue(db.call_args.args[0].startswith('DELETE'))

    async def test_network_failure_keeps_persisted_task(self):
        context = self.context()
        context.bot.delete_message.side_effect = NetworkError('offline')
        with patch.object(bot, 'execute_db', AsyncMock(return_value=[(-123, 88)])) as db:
            await bot.delete_expired_links(context)
        self.assertEqual(db.await_count, 1)

    async def test_permission_failure_retries_later(self):
        context = self.context()
        context.bot.delete_message.side_effect = Forbidden('no access')
        with patch.object(bot, 'execute_db', AsyncMock(side_effect=[[(-123, 88)], None])) as db:
            await bot.delete_expired_links(context)
        self.assertTrue(db.call_args.args[0].startswith('UPDATE'))
