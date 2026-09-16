# yunpancuncuBOT

Telegram 网盘文件分享机器人。用户上传的文件会转存至私有频道，并生成可分享的机器人链接。

## 功能

- 多文件及相册上传、分页获取与个人文件管理
- 指定群组成员验证
- 首页、文件查看页、上传完成页三个独立广告位
- 仅指定 Telegram 用户 ID 可访问的广告管理面板
- 管理员全员广播，保留 Telegram 文字格式及媒体说明文字
- PostgreSQL 持久化存储

## 环境变量

复制 `.env.example` 中的变量到部署平台。必填变量如下：

| 变量 | 说明 |
| --- | --- |
| `BOT_TOKEN` | BotFather 提供的机器人 Token |
| `PRIVATE_CHANNEL_ID` | 用于保存文件的私有频道 ID，机器人需为管理员 |
| `DATABASE_URL` | PostgreSQL 连接地址 |
| `REQUIRED_GROUP_ID` | 入群验证使用的群组 ID；仅开启验证时需要，机器人需能读取成员状态 |
| `GROUP_INVITE_LINK` | 入群验证使用的群组邀请链接；仅开启验证时需要 |
| `ADMIN_IDS` | 广告管理员的 Telegram 数字用户 ID；多个 ID 用英文逗号分隔 |
| `PROXY_URL` | 可选的 HTTP/SOCKS 代理地址 |

不知道自己的 Telegram 用户 ID 时，部署后在机器人私聊发送 `/id`。

## 广告管理

1. 将管理员 Telegram 用户 ID 填入 `ADMIN_IDS` 并重启部署。
2. 管理员在机器人私聊发送 `/ads`。
3. 选择广告位，设置文案、链接及按钮文字，然后点击“启用 / 停用”。

广告设置保存在 PostgreSQL 的 `ad_slots` 表中，重启或重新部署不会丢失。

- 广告文案支持 Telegram 粗体、斜体、下划线、删除线、隐藏内容、代码、普通网址和文字超链接，发送后会按原格式展示。
- 广告文字与按钮链接不再要求同时填写：只设置文字可以开启，只设置按钮链接也可以开启。
- 两项都未设置时不能开启，避免展示空广告。
- 按钮跳转链接允许 `http://`、`https://` 和 `tg://`。

## 入群验证开关

管理员在机器人私聊发送 `/ads`，点击“👥 入群验证”即可开启或关闭。

- 默认关闭：机器人不会查询入群状态，也不会出现加入群组、启动指定机器人或验证成功等提示。
- 开启后：用户下一次启动机器人、获取文件、上传文件或进入文件管理时会验证群组成员身份。
- 开关状态保存在 PostgreSQL，重启不会改变。
- 开启前必须设置 `REQUIRED_GROUP_ID` 和 `GROUP_INVITE_LINK`；缺少配置时后台会拒绝开启，避免锁住用户。

## 全员广播

1. 管理员在机器人私聊发送 `/ads`，选择“📣 全员广播”。
2. 直接发送已排好格式的消息，也可发送图片、视频或文件并添加说明文字。
3. 检查机器人生成的预览，点击“确认发送”。
4. 机器人会显示发送进度以及成功、不可达和失败数量。

广播使用 Telegram 的消息复制能力，因此会保留粗体、斜体、链接等文字实体和媒体说明文字。用户名单保存在 `bot_users` 表中；升级时会自动补录历史上传用户，之后所有与机器人发生交互的用户都会自动记录。无法接收消息的用户会被标记，避免后续广播反复发送失败。

## 本地运行

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python public_share_bot.py
```

部署启动命令已写入 `Procfile`：

```text
worker: python public_share_bot.py
```
