# TelePilot Bot - Modified Version

## Changes Made ✅

### Font/Text Styling
- **Changed from**: Decorative Unicode font (Sᴍᴀʟʟ Cᴀᴘs, etc.)
- **Changed to**: Normal ASCII text for all messages
- Example: "Hᴇʏ Pᴇʀғᴏʀᴍᴇʀxᴅ" → "Hey User" (clean & simple)

### Removed Commands & Features
- ❌ `/id` command - removed completely
- ❌ `/info` command - removed completely  
- ❌ `/donate` command - removed completely
- ❌ "Cheapest Store" button - removed completely

### Updated Text & Buttons
- **Start Message**: Changed from "Welcome To Our TelePilot Bot" to clean format
- **First Line**: Changed from "First #1 Free Bot on Telegram" → "Free Telegram Bot"
- **Added Your Channel**: New button linking to https://t.me/+B1M3c4R6J6AzMmY9

### Admin Permissions (Telegram)
When adding bot to channel/group, it now requests:
- `change_info` - Modify channel/group info
- `post_messages` - Send messages
- `edit_messages` - Edit sent messages
- `delete_messages` - Delete messages
- `invite_users` - Add members
- `restrict_members` - Manage restrictions
- `pin_messages` - Pin important messages
- `manage_video_chats` - Manage video calls
- `manage_topics` - Manage discussion topics
- `add_admins` - Promote members to admin

### Permissions REMOVED
- ❌ `post_stories` - Not requested
- ❌ `edit_stories` - Not requested
- ❌ `delete_stories` - Not requested

### Usage Guide Button
- Text: "Usage Guide" (clean, normal font)
- Description remains the same functional guide

### Core Features (Unchanged)
✅ Auto-approve join requests
✅ Bulk approve pending requests with `/approveall`
✅ Broadcast messages to all users
✅ Admin statistics with `/stats`
✅ GitHub backup integration
✅ User tracking system

---

## How to Deploy

1. **Set up environment variables** in `.env`:
   ```
   API_ID=YOUR_API_ID
   API_HASH=YOUR_API_HASH
   BOT_TOKEN=YOUR_BOT_TOKEN
   GITHUB_TOKEN=YOUR_GITHUB_TOKEN (optional, for backups)
   REPO_OWNER=YOUR_GITHUB_USERNAME
   REPO_NAME=YOUR_REPO_NAME
   ```

2. **Install dependencies**:
   ```bash
   go mod download
   ```

3. **Run the bot**:
   ```bash
   go run main.go backupUsers.go
   ```

4. **Add to channel/group**:
   - Use the "Add To Channel" or "Add To Group" button in bot start message
   - Grant all required admin permissions

---

## Key Code Changes in main.go

- Line 191-192: Changed message font from Unicode decorative to plain ASCII
- Line 199-205: Removed `post_stories+edit_stories+delete_stories` from admin perms
- Line 227: Changed message text from decorative to normal font
- Line 242: Updated statistics message to normal text
- Line 267: Changed broadcast prompt text
- Line 275-276: Cancel button text updated
- Line 682-683: Usage guide text updated to normal font
- Line 706: Cancelled message updated
- Line 719-720: Main welcome message updated
- Line 727-732: Buttons updated with correct permissions (no stories)

---

Generated: September 25, 2026
Bot Version: TelePilot v2 (Modified)
