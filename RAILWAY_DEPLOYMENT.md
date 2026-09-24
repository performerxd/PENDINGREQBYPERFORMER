# TelePilot Bot - Railway Deployment Guide

## 🚀 Quick Start (Railway Hosting)

### Step 1: Prerequisites
- Railway account (free tier: https://railway.app)
- Telegram Bot Token (from @BotFather)
- Telegram API credentials (from https://my.telegram.org)
- Private Telegram Channel (yours to control)

---

## 📋 Setup Instructions

### Step 1: Get Your Credentials

#### 1.1 Telegram API ID & Hash
1. Go to https://my.telegram.org/apps
2. Log in with your Telegram account
3. Create a new application
4. Copy **App ID** (API_ID) and **App Hash** (API_HASH)

#### 1.2 Bot Token
1. Message @BotFather on Telegram
2. Send `/newbot`
3. Follow prompts to create your bot
4. Copy the **HTTP API token**

#### 1.3 Private Channel
1. Create a private channel on Telegram
2. Copy your channel username (Settings → Invite Link)
3. It should look like: `your_channel_name`
4. Note: Must be PRIVATE channel for force-join to work

---

### Step 2: Deploy to Railway

#### 2.1 Create Railway Project
1. Go to https://railway.app
2. Click **"Create New Project"**
3. Select **"Deploy from GitHub"** (or upload manually)
4. Select this repository or upload files

#### 2.2 Configure Environment Variables
In Railway Dashboard → Variables:

```
API_ID = YOUR_API_ID_HERE
API_HASH = YOUR_API_HASH_HERE
BOT_TOKEN = YOUR_BOT_TOKEN_HERE
CHANNEL_USERNAME = your_channel_name
GITHUB_TOKEN = (optional, leave blank if not using backups)
REPO_OWNER = (optional)
REPO_NAME = (optional)
```

#### 2.3 Deploy
1. Click **"Deploy"**
2. Wait for build to complete
3. Check logs for: `Bot logged in successfully as @your_bot_name`

---

## 🔄 How It Works (Force-Join Flow)

```
User starts bot (/start)
        ↓
Is user in verified_users.txt?
        ↓
   NO → Show "Join Channel" button
        ↓
   User joins private channel
        ↓
   User clicks "Verify Membership"
        ↓
   Bot checks if user is channel member
        ↓
   YES → Add to verified_users.txt
   NO  → Show "Join first" message
        ↓
User can now:
   • Use /broadcast (admins only)
   • See usage guide
   • Access all features
```

---

## 📝 File Structure

```
TelePilot_Modified/
├── main_forcejoin.go          # Main bot with force-join logic
├── backupUsers.go             # GitHub backup manager
├── go.mod                      # Go dependencies
├── Dockerfile                  # Railway deployment container
├── railway.json                # Railway config
├── .env.example                # Environment template
├── CHANGES.md                  # What changed from original
├── RAILWAY_DEPLOYMENT.md       # This file
└── data/
    ├── verified_users.txt      # Verified members list
    ├── admins.txt              # Admin user IDs
    └── usersids.txt            # (legacy, not used in new version)
```

---

## 🔑 Key Features

### Force Join Protection
- Users MUST join your private channel first
- Click "Verify Membership" to confirm
- Bot auto-checks channel membership
- Only verified users can broadcast

### Broadcast to Verified Users Only
- `/broadcast` command sends to all verified members
- Shows success/blocked count
- Full session tracking per admin

### Admin Statistics
- `/stats` shows total verified users
- Only admins can access

### GitHub Backup (Optional)
- Auto-syncs verified_users.txt to GitHub
- Survives Railway container restarts
- Keeps member list safe

---

## 🛠️ Usage After Deployment

### For Users
1. Start the bot: `/start`
2. Click "Join Channel" button
3. Join your private Telegram channel
4. Return to bot and click "Verify Membership"
5. ✅ Verification complete! Access all features

### For Admins
1. Add yourself to `data/admins.txt` (your Telegram user ID)
2. `/broadcast` - Send message to all verified users
3. `/stats` - See verified user count
4. `/approveall` - Approve group join requests (groups only)

---

## 🔧 Configuration Options

### .env Variables

| Variable | Required | Description |
|----------|----------|-------------|
| `API_ID` | ✅ | From my.telegram.org |
| `API_HASH` | ✅ | From my.telegram.org |
| `BOT_TOKEN` | ✅ | From @BotFather |
| `CHANNEL_USERNAME` | ✅ | Your private channel username |
| `GITHUB_TOKEN` | ❌ | For auto-backups (optional) |
| `REPO_OWNER` | ❌ | GitHub username (if using backups) |
| `REPO_NAME` | ❌ | GitHub repo name (if using backups) |

---

## 📊 Data Storage

### Verified Users (data/verified_users.txt)
```
123456789
987654321
555555555
```
Each line = verified user ID

### Admin List (data/admins.txt)
```
YOUR_USER_ID
OTHER_ADMIN_ID
```
Add your Telegram user ID to enable admin commands

---

## ⚠️ Important Notes

### Finding Your User ID
1. Start the bot: `/start`
2. Bot logs your user ID in console
3. Or use @userinfobot to get your ID
4. Add it to `data/admins.txt`

### Private Channel Setup
- Channel MUST be private (not public)
- Bot needs: Change Info, Post Messages, Delete Messages
- Add bot as admin in channel settings

### Railway Persistence
- `session/` folder is ephemeral (resets on deploy)
- `data/` is restored from GitHub backups (if configured)
- First run will require bot to re-authenticate

### Bandwidth & Rate Limits
- Telegram allows ~30-40 messages/second per bot
- Railway free tier: 500 hours/month
- Use semaphore in broadcast (limited to 20 concurrent sends)

---

## 🐛 Troubleshooting

### Bot doesn't authenticate
```
Error: Invalid API_ID or API_HASH
→ Check credentials at my.telegram.org
```

### "Channel not found" error
```
→ Make sure CHANNEL_USERNAME is spelled correctly (no @)
→ Channel must exist and bot must be member
```

### Users can't join
```
→ Check that channel is PRIVATE
→ Make sure invite link is active
→ Verify channel username in .env
```

### Broadcast shows "Blocked: X"
```
→ User blocked the bot or left channel
→ User privacy settings don't allow messages
→ This is normal, count only successful sends
```

### Railway deployment fails
```
→ Check logs: Railway Dashboard → Deployments → Logs
→ Make sure all required .env variables are set
→ Dockerfile must be in root directory
```

---

## 🔐 Security Notes

- **Never share** your API_HASH or BOT_TOKEN
- **Store credentials** in Railway secrets, not git
- **Private channel** ensures only invited users access features
- **User verification** happens automatically via channel API
- **Admin list** controls broadcast access

---

## 📞 Support

- Telegram Bot API: https://core.telegram.org/bots/api
- Railway Docs: https://docs.railway.app
- For issues: Check Railway logs and bot console output

---

## 🎯 Next Steps

1. ✅ Deploy to Railway
2. ✅ Add yourself as admin in `data/admins.txt`
3. ✅ Test /start flow
4. ✅ Join your private channel
5. ✅ Verify membership
6. ✅ Test /broadcast command

---

Generated: September 25, 2026
Version: TelePilot v2 Force-Join Edition
Hosting: Railway.app
