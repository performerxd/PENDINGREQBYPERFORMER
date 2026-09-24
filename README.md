# TeliePilot Bot

A Telegram bot with integrated Userbot to automatically manage and approve join requests in your Telegram channels with GitHub backup integration.

## Features

- Automated approval of incoming join requests
- Bulk `/approveall` command to process hundreds of pending requests
- Dual-client architecture (Bot API + Userbot)
- Auto-join Userbot to channels when needed
- Smart admin management with temporary promotion
- GitHub backup integration for user IDs
- Duplicate prevention for user IDs

## Requirements

- Go 1.25.0 or higher
- Telegram Bot Token from [@BotFather](https://t.me/botfather)
- Telegram API Credentials (API ID & API Hash) from [my.telegram.org](https://my.telegram.org)
- GitHub Personal Access Token for backup
- Linux/macOS/Windows with network connectivity

## Setup

### 1. Clone the repository

```bash
git clone https://github.com/yuvrajmodz/TeliePilotBot.git
cd TeliePilotBot
```

### 2. Install dependencies

```bash
go mod tidy
```

### 3. Configure environment variables

Create a `.env` file in the project root:

```env
API_ID=your_api_id_here
API_HASH=your_api_hash_here
BOT_TOKEN=your_bot_token_here
GITHUB_TOKEN=your_github_personal_access_token
REPO_OWNER=your_github_username
REPO_NAME=your_repository_name
```

## Running

```bash
go run .
```

**First time setup:** If Userbot session isn't found, you'll be prompted in the terminal to enter your phone number, 2FA password, and Telegram login code.

## Usage

1. Add the bot to your channel as an Admin with "Add Admins" and "Invite Users" permissions
2. Send `/approveall` in the channel to approve all pending join requests

### Admin Commands

To use admin commands, you need to add your Telegram Chat ID to `data/admins.txt`.

#### Setup Admin Access

1. Create the `data` directory if it doesn't exist:
```bash
mkdir -p data
```

2. Add your Telegram Chat ID to `data/admins.txt` (one ID per line):
```
1234567890
9876543210
```

To get your Chat ID, you can use a bot like [@userinfobot](https://t.me/userinfobot) on Telegram.

#### Available Admin Commands

- **/stats** - View bot statistics including total number of users
  - Usage: Send `/stats` in private chat with the bot
  - Shows the total count of users who have interacted with the bot

- **/broadcast** - Send a broadcast message to all bot users
  - Usage: Send `/broadcast` in private chat with the bot
  - The bot will prompt you to send the message you want to broadcast
  - Send any message (text, photo, video, etc.) to broadcast it to all users
  - Click "Cancel" button to cancel the broadcast operation
  - The message will be forwarded to all users in the database

---

**Community:** [@NacDevs](https://t.me/NacDevs)
