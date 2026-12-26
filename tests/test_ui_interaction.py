import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import public_share_bot as bot


class MainReplyKeyboardTests(unittest.TestCase):
    def test_regular_user_gets_2x2_red_keyboard(self):
        with patch.object(bot, "is_admin", return_value=False):
            markup = bot.build_main_reply_keyboard(user_id=999)
        self.assertEqual(len(markup.keyboard), 2)
        self.assertEqual([b.text for b in markup.keyboard[0]], [bot.MENU_RECOMMEND_TEXT, bot.MENU_SEARCH_TEXT])
        self.assertEqual([b.text for b in markup.keyboard[1]], [bot.MENU_FAVORITES_TEXT, bot.MENU_HISTORY_TEXT])
        for row in markup.keyboard:
            for btn in row:
                self.assertEqual(btn.style, "danger")
        self.assertEqual(markup.input_field_placeholder, "请发送口令...")

    def test_admin_also_gets_clean_2x2_keyboard_without_upload_button(self):
        with patch.object(bot, "is_admin", return_value=True):
            markup = bot.build_main_reply_keyboard(user_id=1)
        self.assertEqual(len(markup.keyboard), 2)
        all_labels = [btn.text for row in markup.keyboard for btn in row]
        self.assertNotIn(bot.UPLOAD_BUTTON_TEXT, all_labels)

    def test_sending_1_in_private_chat_triggers_upload_only_for_admin(self):
        import asyncio
        update = SimpleNamespace(
            effective_chat=SimpleNamespace(type=bot.ChatType.PRIVATE),
            effective_user=SimpleNamespace(id=1),
            message=SimpleNamespace(text="1"),
        )
        context = SimpleNamespace(user_data={}, bot_data={"bot_username": "testbot"})
        with (
            patch.object(bot, "is_admin", return_value=True),
            patch.object(bot, "process_ad_admin_input", AsyncMock(return_value=False)),
            patch.object(bot, "button_handler", AsyncMock()) as upload_fn,
        ):
            asyncio.run(bot.text_message_handler(update, context))
        upload_fn.assert_awaited_once_with(update, context)

        # Non-admin sending "1" must NOT trigger upload, falls through to search
        with (
            patch.object(bot, "is_admin", return_value=False),
            patch.object(bot, "process_ad_admin_input", AsyncMock(return_value=False)),
            patch.object(bot, "button_handler", AsyncMock()) as upload_fn,
            patch.object(bot, "show_search_results", AsyncMock()) as search_fn,
        ):
            asyncio.run(bot.text_message_handler(update, context))
        upload_fn.assert_not_awaited()
        search_fn.assert_awaited_once_with(update, context, "1")

    def test_sending_share_id_suffix_directly_opens_resource(self):
        import asyncio
        update = SimpleNamespace(
            effective_chat=SimpleNamespace(type=bot.ChatType.PRIVATE),
            effective_user=SimpleNamespace(id=99),
            message=SimpleNamespace(text="0482"),
        )
        context = SimpleNamespace(user_data={}, bot_data={"bot_username": "testbot"})
        with (
            patch.object(bot, "process_ad_admin_input", AsyncMock(return_value=False)),
            patch.object(bot, "execute_db", AsyncMock(return_value=(1,))),
            patch.object(bot, "start", AsyncMock()) as start_fn,
        ):
            asyncio.run(bot.text_message_handler(update, context))
        self.assertEqual(context.args, ["0482"])
        start_fn.assert_awaited_once_with(update, context)


class ResourceControlPanelTests(unittest.TestCase):
    def test_control_panel_layout_and_buttons(self):
        text, markup = bot.build_resource_control_panel(
            share_id="abc123",
            title="张恩宇",
            total_files=5,
            bot_username="testbot",
            resource_ttl=3600,
            is_favorited=False,
            like_count=3,
        )
        self.assertIn("☁️ 口令 <b>张恩宇</b> 共 5 个媒体", text)
        self.assertIn("<blockquote>", text)
        self.assertIn("阅后即焚", text)
        rows = markup.inline_keyboard
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0][0].text, "⭐ 加入收藏")
        self.assertEqual(rows[0][0].callback_data, "fav:abc123")
        self.assertEqual(rows[0][1].text, "👁 再次查看")
        self.assertEqual(rows[0][1].url, "https://t.me/testbot?start=abc123")
        self.assertEqual(rows[1][0].text, "❌ 关闭")
        self.assertEqual(rows[1][0].callback_data, "close_panel")
        self.assertEqual(rows[1][1].text, "❤️ 3")
        self.assertEqual(rows[1][1].callback_data, "like:abc123")
        self.assertEqual(rows[1][2].text, "📤 分享")
        self.assertIn("https://t.me/share/url?", rows[1][2].url)

    def test_control_panel_shows_favorited_state(self):
        _, markup = bot.build_resource_control_panel(
            share_id="abc123",
            title="测试",
            total_files=1,
            bot_username="testbot",
            resource_ttl=0,
            is_favorited=True,
            like_count=0,
        )
        self.assertEqual(markup.inline_keyboard[0][0].text, "✅ 已收藏")


class RecommendPanelTests(unittest.TestCase):
    def test_recommend_tabs_and_two_column_grid(self):
        items = [("s1", "反差尤物"), ("s2", "林洁"), ("s3", "柴郡猫")]
        extra = [[bot.InlineKeyboardButton("底部广告", url="https://t.me/example", style="danger")]]
        text, markup = bot.build_recommend_panel("hot", items, "testbot", extra_rows=extra)
        self.assertIn("热搜", text)
        rows = markup.inline_keyboard
        # Row 0: 3 colored tabs
        self.assertEqual([b.style for b in rows[0]], ["danger", "success", "primary"])
        self.assertIn("·", rows[0][0].text)
        self.assertNotIn("·", rows[0][1].text)
        # Rows 1-2: 2-column resource buttons
        self.assertEqual(len(rows[1]), 2)
        self.assertEqual(rows[1][0].url, "https://t.me/testbot?start=s1")
        self.assertEqual(rows[1][1].url, "https://t.me/testbot?start=s2")
        self.assertEqual(len(rows[2]), 1)
        self.assertEqual(rows[2][0].url, "https://t.me/testbot?start=s3")
        # Row 3: extra ad row
        self.assertEqual(rows[3][0].text, "底部广告")

    def test_resolve_resource_title_prefers_keyword_and_strips_batch_upload(self):
        self.assertEqual(bot.resolve_resource_title("张恩宇", "批量上传 (共 5 个文件)", "abc12345"), "张恩宇")
        self.assertEqual(bot.resolve_resource_title(None, "自定义标题", "abc12345"), "自定义标题")
        self.assertEqual(bot.resolve_resource_title(None, "批量上传 (共 11 个文件)", "abc12345"), "资源 abc123")
        self.assertNotIn("批量上传", bot.resolve_resource_title(None, "批量上传 (共 3 个文件)", "xyz98765"))


class RandomViewCallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_clicking_random_sends_single_random_resource_directly(self):
        query = SimpleNamespace(
            data="rec:random",
            from_user=SimpleNamespace(id=7),
            answer=AsyncMock(),
            message=SimpleNamespace(chat_id=7, message_id=55, reply_text=AsyncMock()),
        )
        update = SimpleNamespace(
            callback_query=query,
            effective_chat=SimpleNamespace(id=7, type=bot.ChatType.PRIVATE),
            effective_user=SimpleNamespace(id=7),
            effective_message=query.message,
        )
        context = SimpleNamespace(user_data={}, bot_data={"bot_username": "testbot"})
        with (
            patch.object(bot, "fetch_random_share_id", AsyncMock(return_value="rand_999")),
            patch.object(bot, "show_shared_files_page", AsyncMock()) as show_files,
        ):
            await bot.button_callback_handler(update, context)
        show_files.assert_awaited_once_with(update, context, share_id="rand_999", page=1, record_visit=True)


class SeparateAdDeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_show_shared_files_sends_ad_as_separate_message_after_control_panel(self):
        send_message = AsyncMock(side_effect=[
            SimpleNamespace(chat_id=10, message_id=201),
            SimpleNamespace(chat_id=10, message_id=202),
        ])
        copy_messages = AsyncMock(return_value=[SimpleNamespace(message_id=101)])
        context = SimpleNamespace(
            bot=SimpleNamespace(copy_messages=copy_messages, send_message=send_message),
            bot_data={"bot_username": "testbot"},
            user_data={},
            job_queue=None,
        )
        update = SimpleNamespace(
            effective_chat=SimpleNamespace(id=10),
            effective_user=SimpleNamespace(id=10, username="u", full_name="U", is_bot=False),
            effective_message=SimpleNamespace(reply_text=AsyncMock()),
        )
        ad_tuple = ("<blockquote>📢 广告招商，联系 @souads</blockquote>", "查看", "", True, [])

        with (
            patch.object(
                bot,
                "execute_db",
                AsyncMock(side_effect=[
                    ("501,502", "张恩宇"),   # files
                    ("张恩宇", False, 3),    # single-query panel meta
                ]),
            ),
            patch.object(bot, "is_send_all_at_once", AsyncMock(return_value=True)),
            patch.object(bot, "get_resource_ttl", AsyncMock(return_value=3600)),
            patch.object(bot, "is_content_protected", AsyncMock(return_value=False)),
            patch.object(bot, "schedule_resource_deletion", AsyncMock()),
            patch.object(bot, "get_ad", AsyncMock(return_value=ad_tuple)),
            patch.object(bot.asyncio, "sleep", AsyncMock()),
        ):
            await bot.show_shared_files_page(update, context, share_id="abc123", page=1, record_visit=False)

        self.assertEqual(send_message.await_count, 2)
        panel_text = send_message.call_args_list[0].kwargs["text"]
        ad_text = send_message.call_args_list[1].kwargs["text"]
        self.assertIn("张恩宇", panel_text)
        self.assertNotIn("广告招商", panel_text)
        self.assertIn("广告招商", ad_text)


if __name__ == "__main__":
    unittest.main()
