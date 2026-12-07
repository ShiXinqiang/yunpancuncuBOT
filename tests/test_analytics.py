import unittest
from datetime import datetime, timezone, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from telegram.error import BadRequest, Forbidden

import public_share_bot as bot


CST = timezone(timedelta(hours=8))


class AnalyticsFormattingTests(unittest.TestCase):
    def test_percent_change_edge_cases(self):
        self.assertEqual(bot.format_percent_change(0, 0), "0%")
        self.assertEqual(bot.format_percent_change(5, 0), "+100.0%")
        self.assertEqual(bot.format_percent_change(0, 5), "-100.0%")
        self.assertEqual(bot.format_percent_change(6, 5), "+20.0%")
        self.assertEqual(bot.format_percent_change(5, 5), "0%")

    def test_trend_bars_empty_when_all_zero(self):
        series = [("11-30", 0), ("12-01", 0), ("12-02", 0)]
        self.assertEqual(bot.format_trend_bars(series, "次"), "暂无数据")

    def test_trend_bars_renders_peak_and_summary(self):
        series = [
            ("11-28", 2),
            ("11-29", 2),
            ("11-30", 2),
            ("12-01", 2),
            ("12-02", 2),
            ("12-03", 2),
            ("12-04", 2),
        ]
        rendered = bot.format_trend_bars(series, "人")
        self.assertIn("11-28 ████████████ 2人 🔥", rendered)
        self.assertIn("12-04 ████████████ 2人", rendered)
        self.assertIn("均值 2人 ➡️ 0.0% 峰值 2人", rendered)

    def test_format_dashboard_empty_day_matches_screenshot_sections(self):
        snapshot = {
            "now": datetime(2026, 12, 5, 21, 50, tzinfo=CST),
            "today_visits": 0,
            "yesterday_visits": 0,
            "today_shares": 0,
            "last_week_shares": 2,
            "today_new_users": 0,
            "recent_visits": [],
            "top_shares_today": [],
            "daily_visits_7d": [("11-29", 0), ("11-30", 0)],
            "daily_total_users_7d": [("11-29", 2), ("11-30", 2)],
        }
        text = bot.format_analytics_dashboard(snapshot, live_enabled=True)
        self.assertIn("2026-12-05", text)
        self.assertIn("21:50", text)
        self.assertIn("实时刷新中", text)
        self.assertIn("今日核心数据", text)
        self.assertIn("日环比 0%", text)
        self.assertIn("周同比 -100.0%", text)
        self.assertIn("转化率 0.0%", text)
        self.assertIn("今日暂无访问记录", text)
        self.assertIn("分享你的内容，让更多人看到", text)
        self.assertIn("7日访问趋势", text)
        self.assertIn("暂无数据", text)
        self.assertIn("每日总用户趋势", text)
        self.assertIn("数据驱动的流量操盘系统 | 让每个访问都算数", text)

    def test_format_dashboard_escapes_html_in_visits_and_top_shares(self):
        snapshot = {
            "now": datetime(2026, 12, 6, 13, 30, tzinfo=CST),
            "today_visits": 10,
            "yesterday_visits": 5,
            "today_shares": 2,
            "last_week_shares": 1,
            "today_new_users": 3,
            "recent_visits": [
                (datetime(2026, 12, 6, 13, 29, tzinfo=CST), "alice", "<b>Alice</b>", 101, "<script>合集</script>"),
            ],
            "top_shares_today": [
                ("share1", "<script>合集</script>", 6),
            ],
            "daily_visits_7d": [("12-05", 5), ("12-06", 10)],
            "daily_total_users_7d": [("12-05", 2), ("12-06", 5)],
        }
        text = bot.format_analytics_dashboard(snapshot, live_enabled=False)
        self.assertIn("已暂停实时", text)
        self.assertIn("@alice", text)
        self.assertIn("&lt;script&gt;合集&lt;/script&gt;", text)
        self.assertNotIn("<script>", text)
        self.assertIn("转化率 30.0%", text)
        self.assertIn("日环比 +100.0%", text)

    def test_analytics_callbacks_fit_telegram_limit(self):
        markup = bot.build_analytics_keyboard(live_enabled=True)
        callbacks = [btn.callback_data for row in markup.inline_keyboard for btn in row if btn.callback_data]
        self.assertIn("ad:stats_refresh", callbacks)
        self.assertIn("ad:stats_live_toggle", callbacks)
        self.assertIn("ad:list", callbacks)
        self.assertTrue(all(len(c.encode("utf-8")) <= 64 for c in callbacks))


class AnalyticsFlowTests(unittest.IsolatedAsyncioTestCase):
    async def test_record_share_visit_inserts_and_schedules_refresh(self):
        user = SimpleNamespace(id=42, username="bob", full_name="Bob")
        context = SimpleNamespace(job_queue=MagicMock())
        with (
            patch.object(bot, "execute_db", AsyncMock()) as db,
            patch.object(bot, "schedule_live_dashboard_refresh") as sched,
        ):
            await bot.record_share_visit("share_abc", user, context)
        self.assertIn("INSERT INTO share_visits", db.call_args.args[0])
        self.assertEqual(db.call_args.args[1], ("share_abc", 42, "bob", "Bob"))
        self.assertTrue(db.call_args.kwargs["commit"])
        sched.assert_called_once_with(context)

    def test_schedule_live_dashboard_refresh_debounces_duplicate_jobs(self):
        job_queue = MagicMock()
        job_queue.get_jobs_by_name.return_value = [object()]
        context = SimpleNamespace(job_queue=job_queue)
        bot.schedule_live_dashboard_refresh(context)
        job_queue.run_once.assert_not_called()

        job_queue.get_jobs_by_name.return_value = []
        bot.schedule_live_dashboard_refresh(context)
        job_queue.run_once.assert_called_once()

    async def test_refresh_live_dashboards_skips_unchanged_and_deactivates_missing(self):
        snapshot = {
            "now": datetime(2026, 12, 6, 13, 30, tzinfo=CST),
            "today_visits": 1,
            "yesterday_visits": 0,
            "today_shares": 0,
            "last_week_shares": 0,
            "today_new_users": 1,
            "recent_visits": [],
            "top_shares_today": [],
            "daily_visits_7d": [("12-06", 1)],
            "daily_total_users_7d": [("12-06", 1)],
        }
        rendered = bot.format_analytics_dashboard(snapshot, live_enabled=True)
        edit_mock = AsyncMock(side_effect=[None, BadRequest("Message to edit not found"), Forbidden("bot was blocked")])
        context = SimpleNamespace(
            bot=SimpleNamespace(edit_message_text=edit_mock),
            bot_data={"live_dashboard_cache": {(100, 1): rendered}},
        )
        with (
            patch.object(
                bot,
                "execute_db",
                AsyncMock(side_effect=[[(100, 1), (200, 2), (300, 3), (400, 4)], None, None]),
            ) as db,
            patch.object(bot, "fetch_analytics_snapshot", AsyncMock(return_value=snapshot)),
        ):
            await bot.refresh_live_analytics_dashboards(context)

        # (100, 1) skipped because cached text matches; (200, 2) edited ok; (300, 3) & (400, 4) deactivated
        self.assertEqual(edit_mock.await_count, 3)
        self.assertEqual(db.await_count, 3)
        self.assertIn("active = FALSE", db.call_args_list[1].args[0])
        self.assertEqual(db.call_args_list[1].args[1], (300, 3))
        self.assertIn("active = FALSE", db.call_args_list[2].args[0])
        self.assertEqual(db.call_args_list[2].args[1], (400, 4))

    async def test_returning_to_ad_list_deactivates_live_dashboard_for_message(self):
        query = SimpleNamespace(
            from_user=SimpleNamespace(id=7),
            answer=AsyncMock(),
            message=SimpleNamespace(chat_id=7, message_id=99),
        )
        update = SimpleNamespace(callback_query=query, effective_chat=SimpleNamespace(type=bot.ChatType.PRIVATE))
        context = SimpleNamespace(user_data={}, bot_data={})
        with (
            patch.object(bot, "is_admin", return_value=True),
            patch.object(bot, "execute_db", AsyncMock()) as db,
            patch.object(bot, "show_ads_panel", AsyncMock()) as panel,
        ):
            await bot.handle_ad_callback(update, context, ["ad", "list"])
        self.assertIn("UPDATE live_analytics_dashboards SET active = FALSE", db.call_args.args[0])
        self.assertEqual(db.call_args.args[1], (7, 99))
        panel.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
