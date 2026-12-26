import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import public_share_bot as bot


class PerformanceOptimizationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        bot.clear_runtime_caches()

    def tearDown(self):
        bot.clear_runtime_caches()

    async def test_track_user_skips_redundant_db_writes_within_ttl(self):
        user = SimpleNamespace(id=12345, username="alice", full_name="Alice", is_bot=False)
        update = SimpleNamespace(effective_user=user)
        context = SimpleNamespace(job_queue=None)

        with patch.object(bot, "execute_db", AsyncMock(return_value=(False,))) as db:
            await bot.track_user(update, context)
            await bot.track_user(update, context)
        self.assertEqual(db.await_count, 1)

        # Username change bypasses cache immediately
        user2 = SimpleNamespace(id=12345, username="alice_new", full_name="Alice", is_bot=False)
        with patch.object(bot, "execute_db", AsyncMock(return_value=(False,))) as db:
            await bot.track_user(SimpleNamespace(effective_user=user2), context)
        self.assertEqual(db.await_count, 1)

    async def test_settings_cache_hits_and_invalidates_when_pool_active(self):
        with (
            patch.object(bot, "db_pool", object()),
            patch.object(bot, "execute_db", AsyncMock(return_value=("true",))) as db,
        ):
            self.assertTrue(await bot.is_content_protected())
            self.assertTrue(await bot.is_content_protected())
            self.assertEqual(db.await_count, 1)

            bot.invalidate_setting_cache(bot.CONTENT_PROTECTION_SETTING_KEY)
            self.assertTrue(await bot.is_content_protected())
            self.assertEqual(db.await_count, 2)

    async def test_get_share_panel_meta_uses_single_db_query(self):
        with patch.object(bot, "execute_db", AsyncMock(return_value=("张恩宇", True, 7))) as db:
            title, is_fav, likes = await bot.get_share_panel_meta("abc123", 42, "批量上传 (共 5 个文件)")
        self.assertEqual(db.await_count, 1)
        self.assertEqual((title, is_fav, likes), ("张恩宇", True, 7))

    def test_concurrency_constants_configured(self):
        self.assertGreaterEqual(bot.BOT_CONCURRENT_UPDATES, 32)
        self.assertGreaterEqual(bot.HTTP_CONNECTION_POOL_SIZE, 32)

    async def test_process_and_collect_files_job_sorts_and_dedups_message_ids(self):
        forward_mock = AsyncMock(return_value=[SimpleNamespace(message_id=901), SimpleNamespace(message_id=902), SimpleNamespace(message_id=903)])
        user_data = {10: {"pending_file_jobs": 1, "is_processing": True}}
        context = SimpleNamespace(
            job=SimpleNamespace(data=[10, 10, [105, 102, 104, 102]], name="mg1"),
            bot=SimpleNamespace(forward_messages=forward_mock),
            application=SimpleNamespace(user_data=user_data),
            bot_data={"mg1": {"message_ids": [105, 102, 104, 102]}},
        )
        await bot.process_and_collect_files_job(context)
        forward_mock.assert_awaited_once_with(bot.PRIVATE_CHANNEL_ID, 10, [102, 104, 105], read_timeout=60.0)
        self.assertEqual(user_data[10]["session_message_ids"], [901, 902, 903])
        self.assertEqual(user_data[10]["session_file_count"], 3)

    async def test_process_and_collect_files_job_chunks_by_10_for_large_uploads(self):
        ids = list(range(1, 26))  # 25 files -> chunks of 10, 10, 5
        forward_mock = AsyncMock(side_effect=[
            [SimpleNamespace(message_id=1000 + i) for i in range(1, 11)],
            [SimpleNamespace(message_id=1000 + i) for i in range(11, 21)],
            [SimpleNamespace(message_id=1000 + i) for i in range(21, 26)],
        ])
        user_data = {10: {"pending_file_jobs": 1, "is_processing": True}}
        context = SimpleNamespace(
            job=SimpleNamespace(data=[10, 10, ids], name="upload_batch:10"),
            bot=SimpleNamespace(forward_messages=forward_mock),
            application=SimpleNamespace(user_data=user_data),
            bot_data={"upload_batch:10": {"message_ids": ids}},
        )
        await bot.process_and_collect_files_job(context)
        self.assertEqual(forward_mock.await_count, 3)
        self.assertEqual(len(user_data[10]["session_message_ids"]), 25)
        self.assertEqual(user_data[10]["session_file_count"], 25)

    async def test_capture_broadcast_message_handles_none_user_data(self):
        update = SimpleNamespace(effective_user=None, effective_message=None)
        context = SimpleNamespace(user_data=None)
        await bot.capture_broadcast_message(update, context)

    async def test_admin_bypasses_group_membership_decorator(self):
        called = AsyncMock(return_value="ok")
        wrapped = bot.require_group_membership(called)
        update = SimpleNamespace(
            effective_chat=SimpleNamespace(type=bot.ChatType.PRIVATE),
            effective_user=SimpleNamespace(id=100),
        )
        context = SimpleNamespace()
        with (
            patch.object(bot, "is_admin", return_value=True),
            patch.object(bot, "membership_enforced", AsyncMock(return_value=True)),
            patch.object(bot, "is_user_in_group", AsyncMock(return_value=False)) as check_group,
        ):
            res = await wrapped(update, context)
        self.assertEqual(res, "ok")
        check_group.assert_not_awaited()
        called.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
