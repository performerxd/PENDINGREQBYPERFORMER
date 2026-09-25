package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gotd/contrib/middleware/floodwait"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/message"
	"github.com/gotd/td/telegram/message/styling"
	"github.com/gotd/td/tg"
	"github.com/joho/godotenv"
	"golang.org/x/sync/errgroup"
)

var (
	userFileMutex        sync.Mutex
	verifiedUsers        map[int64]struct{}
	userbotClient        *telegram.Client
	userbotUser          *tg.User
	botClient            *telegram.Client
	broadcastMutex       sync.Mutex
	broadcastState       = make(map[int64]int)
	channelID      int64
	channelUsername string
	channelIDEnv         int64
	cachedChannel        *tg.Channel
	cachedUserbotChannel *tg.Channel
	cachedInviteLink     string
	botUsername          string

	// Chat-based login state for the userbot (used when no interactive
	// terminal is available, e.g. on Railway).
	authInputMu     sync.Mutex
	authInputPrompt string
	authInputCh     chan string
)

// findChannel locates the target channel for whichever client is being used.
// Access hashes are session-specific, so the bot and the userbot must each
// resolve the channel with their own credentials.
func findChannel(ctx context.Context) *tg.Channel {
	api := botClient.API()
	if userbotClient != nil && userbotUser != nil {
		api = userbotClient.API()
	}
	return findChannelFor(ctx, api)
}

// findChannelFor resolves the channel using the given client. Public channels
// use the username; private channels come from CHANNEL_ID - via dialogs for
// the userbot, or channels.getChannels with access_hash = 0 for the bot
// (bots cannot call messages.getDialogs, and getChannels accepts hash 0 when
// the bot is a member/admin of the channel).
func findChannelFor(ctx context.Context, api *tg.Client) *tg.Channel {
	cached := &cachedChannel
	if api != botClient.API() {
		cached = &cachedUserbotChannel
	}
	if *cached != nil {
		return *cached
	}

	if channelUsername != "" {
		result, err := api.ContactsResolveUsername(ctx, channelUsername)
		if err == nil {
			for _, ch := range result.Chats {
				if c, ok := ch.(*tg.Channel); ok {
					*cached = c
					channelID = c.ID
					return c
				}
			}
		} else {
			log.Printf("Failed to resolve channel username: %v", err)
		}
	}

	if channelIDEnv != 0 {
		if api == botClient.API() {
			result, err := api.ChannelsGetChannels(ctx, []tg.InputChannelClass{
				&tg.InputChannel{ChannelID: channelIDEnv, AccessHash: 0},
			})
			if err != nil {
				log.Printf("Failed to fetch channel %d: %v", channelIDEnv, err)
				return nil
			}
			var chats []tg.ChatClass
			switch c := result.(type) {
			case *tg.MessagesChats:
				chats = c.Chats
			case *tg.MessagesChatsSlice:
				chats = c.Chats
			}
			for _, ch := range chats {
				if c, ok := ch.(*tg.Channel); ok && c.ID == channelIDEnv {
					*cached = c
					channelID = c.ID
					return c
				}
			}
		} else {
			result, err := api.MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
				OffsetPeer: &tg.InputPeerEmpty{},
				Limit:      100,
			})
			if err != nil {
				log.Printf("Failed to list dialogs to find channel: %v", err)
				return nil
			}
			if dialogs, ok := result.(*tg.MessagesDialogs); ok {
				for _, ch := range dialogs.Chats {
					if c, ok := ch.(*tg.Channel); ok && c.ID == channelIDEnv {
						*cached = c
						channelID = c.ID
						return c
					}
				}
			}
		}
		log.Printf("Channel %d not found - make sure the account is a member/admin of the channel", channelIDEnv)
	}

	return nil
}

// joinURL returns the link for the Join Channel button. A fixed link from
// CHANNEL_INVITE_LINK takes priority; public channels use t.me/<username>;
// otherwise an invite link is exported by the bot.
func joinURL(ctx context.Context) string {
	if link := strings.TrimSpace(os.Getenv("CHANNEL_INVITE_LINK")); link != "" {
		return link
	}
	if channelUsername != "" {
		return "https://t.me/" + channelUsername
	}
	if cachedInviteLink != "" {
		return cachedInviteLink
	}

	c := findChannelFor(ctx, botClient.API())
	if c == nil {
		return ""
	}

	invite, err := botClient.API().MessagesExportChatInvite(ctx, &tg.MessagesExportChatInviteRequest{
		Peer: &tg.InputPeerChannel{ChannelID: c.ID, AccessHash: c.AccessHash},
	})
	if err != nil {
		log.Printf("Failed to export invite link: %v", err)
		return ""
	}

	if link, ok := invite.(*tg.ChatInviteExported); ok && link.Link != "" {
		cachedInviteLink = link.Link
		return link.Link
	}
	return ""
}

func isAdmin(userID int64) bool {
	if supabaseEnabled {
		storeMutex.Lock()
		defer storeMutex.Unlock()
		if adminUsers == nil {
			return false
		}
		_, exists := adminUsers[userID]
		return exists
	}

	dataDir := "data"
	filePath := filepath.Join(dataDir, "admins.txt")
	content, err := os.ReadFile(filePath)
	if err != nil {
		return false
	}
	lines := strings.Split(string(content), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if id, err := strconv.ParseInt(line, 10, 64); err == nil && id == userID {
			return true
		}
	}
	return false
}

func isVerifiedMember(userID int64) bool {
	userFileMutex.Lock()
	defer userFileMutex.Unlock()
	
	if verifiedUsers == nil {
		initVerifiedUsers()
	}
	
	_, exists := verifiedUsers[userID]
	return exists
}

func markUserVerified(userID int64) {
	userFileMutex.Lock()
	defer userFileMutex.Unlock()

	if verifiedUsers == nil {
		initVerifiedUsers()
	}

	if _, exists := verifiedUsers[userID]; exists {
		return
	}

	if supabaseEnabled {
		// Persist first so a failure is visible, then cache in memory.
		supabaseMarkVerified(userID)
		verifiedUsers[userID] = struct{}{}
		return
	}

	dataDir := "data"
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		log.Printf("Error creating data dir: %v", err)
		return
	}

	filePath := filepath.Join(dataDir, "verified_users.txt")
	f, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Printf("Error opening verified_users.txt: %v", err)
		return
	}
	defer f.Close()

	if _, err := f.WriteString(fmt.Sprintf("%d\n", userID)); err != nil {
		log.Printf("Error writing to verified_users.txt: %v", err)
		return
	}
	
	verifiedUsers[userID] = struct{}{}
}

type termAuth struct{}

// chatLoginMode reports whether the userbot login should collect the phone
// (from USERBOT_PHONE) and the login code / 2FA password via bot chat
// messages instead of terminal prompts.
func chatLoginMode() bool {
	return strings.TrimSpace(os.Getenv("USERBOT_PHONE")) != ""
}

func (t termAuth) Phone(_ context.Context) (string, error) {
	if phone := strings.TrimSpace(os.Getenv("USERBOT_PHONE")); phone != "" {
		return phone, nil
	}
	fmt.Print("Enter phone number: ")
	reader := bufio.NewReader(os.Stdin)
	phone, _ := reader.ReadString('\n')
	return strings.TrimSpace(phone), nil
}

func (t termAuth) Password(_ context.Context) (string, error) {
	if chatLoginMode() {
		return waitForAuthInput("password")
	}
	fmt.Print("Enter 2FA password (leave empty if none): ")
	reader := bufio.NewReader(os.Stdin)
	pass, _ := reader.ReadString('\n')
	return strings.TrimSpace(pass), nil
}

func (t termAuth) AcceptTermsOfService(_ context.Context, tos tg.HelpTermsOfService) error {
	return nil
}

func (t termAuth) Code(_ context.Context, _ *tg.AuthSentCode) (string, error) {
	if chatLoginMode() {
		return waitForAuthInput("code")
	}
	fmt.Print("Enter code: ")
	reader := bufio.NewReader(os.Stdin)
	code, _ := reader.ReadString('\n')
	return strings.TrimSpace(code), nil
}

// waitForAuthInput blocks until an admin sends "/code <value>" or
// "/password <value>" to the bot, or until the 15 minute timeout expires.
func waitForAuthInput(kind string) (string, error) {
	authInputMu.Lock()
	authInputCh = make(chan string, 1)
	authInputPrompt = kind
	authInputMu.Unlock()

	notifyAdminsAuthPending(kind)

	select {
	case v := <-authInputCh:
		return v, nil
	case <-time.After(15 * time.Minute):
		authInputMu.Lock()
		authInputCh = nil
		authInputPrompt = ""
		authInputMu.Unlock()
		return "", fmt.Errorf("timed out waiting for %s from admin", kind)
	}
}

// deliverAuthInput feeds "/code <value>" or "/password <value>" sent by an
// admin into a pending login flow. Returns whether the message belongs to the
// login flow plus feedback text to show the sender.
func deliverAuthInput(text string, senderID int64) (bool, string) {
	fields := strings.Fields(strings.TrimSpace(text))
	if len(fields) != 2 || (fields[0] != "/code" && fields[0] != "/password") {
		return false, ""
	}

	authInputMu.Lock()
	defer authInputMu.Unlock()
	if authInputCh == nil {
		return true, "No userbot login is in progress right now. Deploy the bot or wait for the login prompt, then resend."
	}
	if senderID == 0 || !isAdmin(senderID) {
		return true, fmt.Sprintf("Only bot admins can submit the login %s. Your ID (%d) is not in the admin list.", authInputPrompt, senderID)
	}
	if fields[0] != "/"+authInputPrompt {
		return true, fmt.Sprintf("The bot is currently waiting for the login %s. Send it as: /%s <value>", authInputPrompt, authInputPrompt)
	}

	select {
	case authInputCh <- fields[1]:
	default:
		return true, "Login is already being processed. Try again in a moment."
	}
	close(authInputCh)
	authInputCh = nil
	authInputPrompt = ""
	return true, "✅ Received. Continuing userbot login..."
}

// notifyAdminsAuthPending tells every admin what the bot is waiting for.
func notifyAdminsAuthPending(kind string) {
	log.Printf("Userbot login: waiting for %s. Send /%s <value> to the bot in chat.", kind, kind)

	storeMutex.Lock()
	admins := make([]int64, 0, len(adminUsers))
	for id := range adminUsers {
		admins = append(admins, id)
	}
	storeMutex.Unlock()

	if len(admins) == 0 {
		log.Printf("Userbot login waiting for %s but no admins are configured", kind)
		return
	}

	for _, id := range admins {
		trackMu.Lock()
		peer := userPeers[id]
		trackMu.Unlock()
		var dst tg.InputPeerClass = &tg.InputPeerUser{UserID: id}
		if peer != nil {
			dst = peer
		}

		sender := message.NewSender(botClient.API())
		text := []styling.StyledTextOption{
			styling.Bold(fmt.Sprintf("🔐 Userbot login in progress.\n\nTelegram sent you a login %s (check chat 777000). Send it here as:\n/%s <value>", kind, kind)),
		}
		var err error
		for attempt := 0; attempt < 3; attempt++ {
			if _, err = sender.To(dst).StyledText(context.Background(), text...); err == nil {
				break
			}
			time.Sleep(2 * time.Second)
		}
		if err != nil {
			log.Printf("Failed to notify admin %d about %s request: %v", id, kind, err)
		}
	}
}

// notifyAdminsUserbotLogin confirms a successful userbot login in chat.
func notifyAdminsUserbotLogin(username string) {
	storeMutex.Lock()
	admins := make([]int64, 0, len(adminUsers))
	for id := range adminUsers {
		admins = append(admins, id)
	}
	storeMutex.Unlock()

	for _, id := range admins {
		trackMu.Lock()
		peer := userPeers[id]
		trackMu.Unlock()
		var dst tg.InputPeerClass = &tg.InputPeerUser{UserID: id}
		if peer != nil {
			dst = peer
		}

		sender := message.NewSender(botClient.API())
		text := []styling.StyledTextOption{
			styling.Bold(fmt.Sprintf("🤖 Userbot logged in successfully as @%s.", username)),
		}
		_, _ = sender.To(dst).StyledText(context.Background(), text...)
	}
}

func (t termAuth) SignUp(_ context.Context) (auth.UserInfo, error) {
	return auth.UserInfo{}, fmt.Errorf("sign up not supported")
}

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("Note: No .env file found or failed to load. Using environment variables.")
	}

	apiIDStr := os.Getenv("API_ID")
	apiHash := os.Getenv("API_HASH")
	botToken := os.Getenv("BOT_TOKEN")
	channelUsername = os.Getenv("CHANNEL_USERNAME")

	channelIDStr := os.Getenv("CHANNEL_ID")
	if channelUsername == "" && channelIDStr == "" {
		log.Fatalf("CHANNEL_USERNAME or CHANNEL_ID must be set")
	}
	if channelIDStr != "" {
		id, err := strconv.ParseInt(strings.TrimPrefix(strings.TrimSpace(channelIDStr), "-100"), 10, 64)
		if err != nil {
			log.Fatalf("Invalid CHANNEL_ID: %v", err)
		}
		channelIDEnv = id
	}

	apiID, err := strconv.Atoi(apiIDStr)
	if err != nil {
		log.Fatalf("Invalid API_ID: %v", err)
	}

	dispatcher := tg.NewUpdateDispatcher()

	// Storage: Supabase when configured, otherwise legacy data/ files
	// with the optional GitHub backup.
	if initSupabaseStore() {
		loadSupabaseStore(context.Background())
		log.Println("Storage backend: Supabase")
	} else {
		backupMgr := NewBackupManager(context.Background())
		if err := backupMgr.Start(); err != nil {
			log.Printf("BackupManager failed to start: %v", err)
		}
		defer backupMgr.Stop()
		log.Println("Storage backend: local data/ files with GitHub backup")
	}

	sessionDir := "session"
	if err := os.MkdirAll(sessionDir, 0755); err != nil {
		log.Fatalf("Failed to create session dir: %v", err)
	}
	sessionFile := filepath.Join(sessionDir, "bot.session")
	userbotSessionFile := filepath.Join(sessionDir, "userbot.session")

	botWaiter := floodwait.NewSimpleWaiter().WithMaxRetries(5)
	userbotWaiter := floodwait.NewSimpleWaiter().WithMaxRetries(5)

	botClient = telegram.NewClient(apiID, apiHash, telegram.Options{
		SessionStorage: &session.FileStorage{
			Path: sessionFile,
		},
		UpdateHandler: dispatcher,
		Middlewares: []telegram.Middleware{
			botWaiter,
		},
	})
	
	userbotClient = telegram.NewClient(apiID, apiHash, telegram.Options{
		SessionStorage: &session.FileStorage{
			Path: userbotSessionFile,
		},
		Middlewares: []telegram.Middleware{
			userbotWaiter,
		},
	})

	dispatcher.OnNewMessage(func(ctx context.Context, e tg.Entities, update *tg.UpdateNewMessage) error {
		msg, ok := update.Message.(*tg.Message)
		if !ok || msg.Out {
			return nil
		}

		var peerUserID int64
		if peer, ok := msg.PeerID.(*tg.PeerUser); ok {
			peerUserID = peer.UserID
		}

		trackChat(e, msg.PeerID)

		// Feed login credentials to the pending userbot auth flow, if any.
		trackUserPeer(e, peerUserID)
		if handled, feedback := deliverAuthInput(msg.Message, peerUserID); handled {
			sender := message.NewSender(botClient.API())
			text := []styling.StyledTextOption{
				styling.Bold(feedback),
			}
			_, _ = sender.To(&tg.InputPeerUser{UserID: peerUserID}).StyledText(ctx, text...)
			return nil
		}

		if strings.HasPrefix(msg.Message, "/start") {
			sender := message.NewSender(botClient.API())

			var firstName string
			if peer, ok := msg.PeerID.(*tg.PeerUser); ok {
				if user, found := e.Users[peer.UserID]; found {
					firstName = user.FirstName
				}
			}
			if firstName == "" {
				firstName = "User"
			}

			// Check if user is verified
			if !isVerifiedMember(peerUserID) {
				// User not verified - show join channel button
				text := []styling.StyledTextOption{
					styling.Bold(fmt.Sprintf("Hey %s 👋,\n\nWhat can this bot do?\n\n🤖 I automatically approve new member join requests for channels & groups.\n\n📢 You must join our support channel first to use this bot. Join now and verify your membership!", firstName)),
				}

				markup := &tg.ReplyInlineMarkup{}
				if link := joinURL(ctx); link != "" {
					markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonURL{
								Text: "📢 Support Channel",
								URL:  link,
							},
						},
					})
				}
				markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
					Buttons: []tg.KeyboardButtonClass{
						&tg.KeyboardButtonCallback{
							Text: "Verify Membership",
							Data: []byte("verify_membership"),
						},
					},
				})

				_, err := sender.Answer(e, update).Markup(markup).StyledText(ctx, text...)
				return err
			}

			// User is verified - show main menu
			text := []styling.StyledTextOption{
				styling.Bold(fmt.Sprintf("Hey %s 👋,\n\nWhat can this bot do?\n\n🤖 I automatically approve new member join requests for channels & groups. Add me as an admin with \"Invite Users via Link\" permission and I will handle the rest!\n\n⚡️ /approveall - approve all pending requests\n\n🎁 1 Free Bot For Free Users\n\n👨‍💻 Made by PERFORMERXD", firstName)),
			}

			markup := &tg.ReplyInlineMarkup{}
			supportLink := joinURL(ctx)
			if supportLink != "" {
				markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
					Buttons: []tg.KeyboardButtonClass{
						&tg.KeyboardButtonURL{
							Text: "📢 Support Channel",
							URL:  supportLink,
						},
						&tg.KeyboardButtonURL{
							Text: "👨‍💻 Developer",
							URL:  "https://t.me/PERFORMERXD",
						},
					},
				})
				markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
					Buttons: []tg.KeyboardButtonClass{
						&tg.KeyboardButtonURL{
							Text: "🆓 1 Free Bot For Free Users",
							URL:  supportLink,
						},
					},
				})
			}
			markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
				Buttons: []tg.KeyboardButtonClass{
					&tg.KeyboardButtonCallback{
						Text: "Usage Guide",
						Data: []byte("usage_guide"),
					},
				},
			})

			_, err := sender.Answer(e, update).Markup(markup).StyledText(ctx, text...)
			return err

		} else if isApproveAllCmd(msg.Message) {
			sender := message.NewSender(botClient.API())

			if _, isPrivate := msg.PeerID.(*tg.PeerUser); isPrivate {
				text := []styling.StyledTextOption{
					styling.Bold("This Command is Only Available For Channel/Group if The Bot is An Admin."),
				}
				_, err := sender.Answer(e, update).StyledText(ctx, text...)
				return err
			}

			var channelID int64
			var botChannel tg.InputChannelClass
			switch p := msg.PeerID.(type) {
			case *tg.PeerChannel:
				channelID = p.ChannelID
				if ch, found := e.Channels[p.ChannelID]; found {
					botChannel = &tg.InputChannel{ChannelID: p.ChannelID, AccessHash: ch.AccessHash}
				} else {
					botChannel = &tg.InputChannel{ChannelID: p.ChannelID}
				}
			}
			if botChannel == nil {
				text := []styling.StyledTextOption{
					styling.Bold("Join requests are only supported in channels/supergroups."),
				}
				_, err := sender.Answer(e, update).StyledText(ctx, text...)
				return err
			}

			approved, failed, aerr := runApproveAllForChannel(ctx, botChannel, channelID)
			if aerr != nil {
				text := []styling.StyledTextOption{
					styling.Bold("❌ " + aerr.Error()),
				}
				_, _ = sender.Answer(e, update).StyledText(ctx, text...)
				return nil
			}

			text := []styling.StyledTextOption{
				styling.Bold(fmt.Sprintf("✅ Approve All Complete 🟢\n\nApproved: %d\nFailed: %d", approved, failed)),
			}
			_, err := sender.Answer(e, update).StyledText(ctx, text...)
			return err

		} else if strings.HasPrefix(msg.Message, "/stats") {
			if peerUserID != 0 && isAdmin(peerUserID) {
				userFileMutex.Lock()
				if verifiedUsers == nil {
					initVerifiedUsers()
				}
				totalUsers := len(verifiedUsers)
				userFileMutex.Unlock()

				sender := message.NewSender(botClient.API())
				text := []styling.StyledTextOption{
					styling.Bold(fmt.Sprintf("Bot Statistics 🗽\n\nVerified Users: %d", totalUsers)),
				}
				
				var inputPeer tg.InputPeerClass
				if u, found := e.Users[peerUserID]; found {
					inputPeer = u.AsInputPeer()
				} else {
					inputPeer = &tg.InputPeerUser{UserID: peerUserID}
				}
				
				_, err := sender.To(inputPeer).StyledText(ctx, text...)
				return err
			}

		} else if strings.HasPrefix(msg.Message, "/broadcast") {
			if !isVerifiedMember(peerUserID) {
				sender := message.NewSender(botClient.API())
				text := []styling.StyledTextOption{
					styling.Bold("You must join our channel and verify membership first."),
				}
				_, err := sender.Answer(e, update).StyledText(ctx, text...)
				return err
			}

			if peerUserID != 0 && isAdmin(peerUserID) {
				sender := message.NewSender(botClient.API())
				
				var inputPeer tg.InputPeerClass
				if u, found := e.Users[peerUserID]; found {
					inputPeer = u.AsInputPeer()
				} else {
					inputPeer = &tg.InputPeerUser{UserID: peerUserID}
				}

				text := []styling.StyledTextOption{
					styling.Bold("Send Post:"),
				}
				
				markup := &tg.ReplyInlineMarkup{
					Rows: []tg.KeyboardButtonRow{
						{
							Buttons: []tg.KeyboardButtonClass{
								&tg.KeyboardButtonCallback{
									Text: "Cancel",
									Data: []byte("cancel_broadcast"),
								},
							},
						},
					},
				}

				msgObj, err := sender.To(inputPeer).Markup(markup).StyledText(ctx, text...)
				if err != nil {
					return err
				}
				if msgObj != nil {
					switch obj := msgObj.(type) {
					case *tg.Updates:
						for _, u := range obj.Updates {
							if msgUpdate, ok := u.(*tg.UpdateNewMessage); ok {
								if m, ok := msgUpdate.Message.(*tg.Message); ok {
									broadcastMutex.Lock()
									broadcastState[peerUserID] = m.ID
									broadcastMutex.Unlock()
									break
								}
							}
						}
					}
				}
				return nil
			}
		}

		if peerUserID != 0 {
			broadcastMutex.Lock()
			promptMsgID, inBroadcast := broadcastState[peerUserID]
			if inBroadcast {
				delete(broadcastState, peerUserID)
			}
			broadcastMutex.Unlock()

			if inBroadcast {
				if promptMsgID != 0 {
					_, _ = botClient.API().MessagesDeleteMessages(ctx, &tg.MessagesDeleteMessagesRequest{
						Revoke: true,
						ID:     []int{promptMsgID},
					})
				}
				
				go runBroadcast(peerUserID, msg.ID)
				return nil
			}
		}

		return nil
	})

	// Commands sent inside a channel arrive as UpdateNewChannelMessage, not
	// UpdateNewMessage - without this, /approveall in channels was ignored.
	dispatcher.OnNewChannelMessage(func(ctx context.Context, e tg.Entities, update *tg.UpdateNewChannelMessage) error {
		msg, ok := update.Message.(*tg.Message)
		if !ok || msg.Out {
			return nil
		}

		trackChat(e, msg.PeerID)

		if !isApproveAllCmd(msg.Message) {
			return nil
		}

		sender := message.NewSender(botClient.API())

		p, ok := msg.PeerID.(*tg.PeerChannel)
		if !ok {
			return nil
		}
		var botChannel tg.InputChannelClass
		if ch, found := e.Channels[p.ChannelID]; found {
			botChannel = &tg.InputChannel{ChannelID: p.ChannelID, AccessHash: ch.AccessHash}
		} else {
			botChannel = &tg.InputChannel{ChannelID: p.ChannelID}
		}

		approved, failed, aerr := runApproveAllForChannel(ctx, botChannel, p.ChannelID)
		if aerr != nil {
			text := []styling.StyledTextOption{
				styling.Bold("❌ " + aerr.Error()),
			}
			_, _ = sender.To(&tg.InputPeerChannel{ChannelID: p.ChannelID}).StyledText(ctx, text...)
			return nil
		}

		text := []styling.StyledTextOption{
			styling.Bold(fmt.Sprintf("✅ Approve All Complete 🟢\n\nApproved: %d\nFailed: %d", approved, failed)),
		}
		_, _ = sender.To(&tg.InputPeerChannel{ChannelID: p.ChannelID}).StyledText(ctx, text...)
		return nil
	})

	// New upcoming join requests: Telegram sends updateBotChatInviteRequester
	// to the bot, and messages.hideChatJoinRequest is bot-allowed, so the bot
	// approves brand-new requests instantly - no userbot needed. Only the
	// pending backlog purge (/approveall) goes through the userbot.
	dispatcher.OnBotChatInviteRequester(func(ctx context.Context, e tg.Entities, update *tg.UpdateBotChatInviteRequester) error {
		user, found := e.Users[update.UserID]
		if !found {
			return nil
		}

		var peer tg.InputPeerClass
		switch p := update.Peer.(type) {
		case *tg.PeerChannel:
			if ch, found := e.Channels[p.ChannelID]; found {
				peer = ch.AsInputPeer()
			} else {
				peer = &tg.InputPeerChannel{ChannelID: p.ChannelID}
			}
		case *tg.PeerChat:
			peer = &tg.InputPeerChat{ChatID: p.ChatID}
		default:
			return nil
		}

		if _, err := botClient.API().MessagesHideChatJoinRequest(ctx, &tg.MessagesHideChatJoinRequestRequest{
			Peer:     peer,
			UserID:   &tg.InputUser{UserID: user.ID, AccessHash: user.AccessHash},
			Approved: true,
		}); err != nil {
			log.Printf("Failed to approve new join request from user %d: %v", update.UserID, err)
			return nil
		}
		markUserVerified(update.UserID)
		log.Printf("Approved new join request from user %d", update.UserID)

		// Growth loop: DM the approved user with an "Im Not A Robot" button.
		// Clicking it runs /start (the force-join gate) - turning every
		// approved member into a new bot user.
		if botUsername != "" {
			var channelTitle string
			if p, ok := update.Peer.(*tg.PeerChannel); ok {
				if ch, found := e.Channels[p.ChannelID]; found {
					channelTitle = ch.Title
				}
			}
			firstName := "New member"
			var userPeer tg.InputPeerClass
			if user, found := e.Users[update.UserID]; found {
				if user.FirstName != "" {
					firstName = user.FirstName
				}
				userPeer = user.AsInputPeer()
			}

			if userPeer != nil {
				welcomeText := []styling.StyledTextOption{
					styling.Bold(fmt.Sprintf("❤️ %s has been accepted in %s!\n\nPlease Click \"Im Not A Robot 🤖\" Button To Verify That You Are A Human.", firstName, channelTitle)),
				}
				welcomeMarkup := &tg.ReplyInlineMarkup{
					Rows: []tg.KeyboardButtonRow{
						{
							Buttons: []tg.KeyboardButtonClass{
								&tg.KeyboardButtonCallback{
									Text: "Im Not A Robot 🤖",
									Data: []byte("not_a_robot"),
								},
							},
						},
					},
				}

				bgCtx := context.Background()
				welcomeSender := message.NewSender(botClient.API())
				if _, err := welcomeSender.To(userPeer).Markup(welcomeMarkup).StyledText(bgCtx, welcomeText...); err != nil {
					log.Printf("Failed to send acceptance DM to user %d: %v", update.UserID, err)
				}
			}
		}
		return nil
	})

	dispatcher.OnBotCallbackQuery(func(ctx context.Context, e tg.Entities, update *tg.UpdateBotCallbackQuery) error {
		data := string(update.Data)

		_, _ = botClient.API().MessagesSetBotCallbackAnswer(ctx, &tg.MessagesSetBotCallbackAnswerRequest{
			QueryID: update.QueryID,
		})

		var text []styling.StyledTextOption
		var markup *tg.ReplyInlineMarkup

		if data == "verify_membership" {
			// Check if user is member of channel
			go verifyUserMembership(ctx, e, update.UserID)
			return nil

		} else if data == "usage_guide" {
			text = []styling.StyledTextOption{
				styling.Bold("Usage Guide 📖\n\n① Join our private channel\n┆\n② Verify your membership\n┆\n③ Use /broadcast to send messages\n┆\n④ Use /approveall in groups"),
			}
			markup = &tg.ReplyInlineMarkup{
				Rows: []tg.KeyboardButtonRow{
					{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonCallback{
								Text: "Got it",
								Data: []byte("got_it"),
							},
						},
					},
				},
			}

		} else if data == "not_a_robot" {
			// Clicking "Im Not A Robot" runs the /start flow (force join).
			var firstName string
			if user, found := e.Users[update.UserID]; found {
				firstName = user.FirstName
			}
			if firstName == "" {
				firstName = "User"
			}

			if isVerifiedMember(update.UserID) {
				text = []styling.StyledTextOption{
					styling.Bold(fmt.Sprintf("Hey %s 👋,\n\nWhat can this bot do?\n\n🤖 I automatically approve new member join requests for channels & groups. Add me as an admin with \"Invite Users via Link\" permission and I will handle the rest!\n\n⚡️ /approveall - approve all pending requests\n\n🎁 1 Free Bot For Free Users\n\n👨‍💻 Made by PERFORMERXD", firstName)),
				}
				markup = &tg.ReplyInlineMarkup{}
				if supportLink := joinURL(ctx); supportLink != "" {
					markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonURL{
								Text: "📢 Support Channel",
								URL:  supportLink,
							},
							&tg.KeyboardButtonURL{
								Text: "👨‍💻 Developer",
								URL:  "https://t.me/PERFORMERXD",
							},
						},
					})
					markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonURL{
								Text: "🆓 1 Free Bot For Free Users",
								URL:  supportLink,
							},
						},
					})
				}
				markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
					Buttons: []tg.KeyboardButtonClass{
						&tg.KeyboardButtonCallback{
							Text: "Usage Guide",
							Data: []byte("usage_guide"),
						},
					},
				})
			} else {
				text = []styling.StyledTextOption{
					styling.Bold(fmt.Sprintf("Hey %s 👋,\n\nWhat can this bot do?\n\n🤖 I automatically approve new member join requests for channels & groups.\n\n📢 You must join our support channel first to use this bot. Join now and verify your membership!", firstName)),
				}
				markup = &tg.ReplyInlineMarkup{}
				if link := joinURL(ctx); link != "" {
					markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonURL{
								Text: "📢 Support Channel",
								URL:  link,
							},
						},
					})
				}
				markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
					Buttons: []tg.KeyboardButtonClass{
						&tg.KeyboardButtonCallback{
							Text: "✅ Verify Membership",
							Data: []byte("verify_membership"),
						},
					},
				})
			}

		} else if data == "cancel_broadcast" {
			adminOK := isAdmin(update.UserID)
			if !adminOK {
				return nil
			}
			broadcastMutex.Lock()
			delete(broadcastState, update.UserID)
			broadcastMutex.Unlock()

			text = []styling.StyledTextOption{
				styling.Bold("Cancelled 🔴"),
			}
			markup = nil

		} else if data == "got_it" {
			var firstName string
			if user, found := e.Users[update.UserID]; found {
				firstName = user.FirstName
			}
			if firstName == "" {
				firstName = "User"
			}

			text = []styling.StyledTextOption{
				styling.Bold(fmt.Sprintf("Hey %s 👋,\n\nWhat can this bot do?\n\n🤖 I automatically approve new member join requests for channels & groups. Add me as an admin with \"Invite Users via Link\" permission and I will handle the rest!\n\n⚡️ /approveall - approve all pending requests\n\n🎁 1 Free Bot For Free Users\n\n👨‍💻 Made by PERFORMERXD", firstName)),
			}
			markup = &tg.ReplyInlineMarkup{}
			if supportLink := joinURL(ctx); supportLink != "" {
				markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
					Buttons: []tg.KeyboardButtonClass{
						&tg.KeyboardButtonURL{
							Text: "📢 Support Channel",
							URL:  supportLink,
						},
						&tg.KeyboardButtonURL{
							Text: "👨‍💻 Developer",
							URL:  "https://t.me/PERFORMERXD",
						},
					},
				})
				markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
					Buttons: []tg.KeyboardButtonClass{
						&tg.KeyboardButtonURL{
							Text: "🆓 1 Free Bot For Free Users",
							URL:  supportLink,
						},
					},
				})
			}
			markup.Rows = append(markup.Rows, tg.KeyboardButtonRow{
				Buttons: []tg.KeyboardButtonClass{
					&tg.KeyboardButtonCallback{
						Text: "Usage Guide",
						Data: []byte("usage_guide"),
					},
				},
			})

		} else {
			return nil
		}

		var targetPeer tg.InputPeerClass
		switch p := update.Peer.(type) {
		case *tg.PeerUser:
			if u, found := e.Users[p.UserID]; found {
				targetPeer = u.AsInputPeer()
			} else {
				targetPeer = &tg.InputPeerUser{UserID: p.UserID}
			}
		case *tg.PeerChat:
			targetPeer = &tg.InputPeerChat{ChatID: p.ChatID}
		case *tg.PeerChannel:
			if c, found := e.Channels[p.ChannelID]; found {
				targetPeer = c.AsInputPeer()
			} else {
				targetPeer = &tg.InputPeerChannel{ChannelID: p.ChannelID}
			}
		}

		if targetPeer == nil {
			log.Println("Could not resolve target peer for callback query")
			return nil
		}

		sender := message.NewSender(botClient.API())
		reqBuilder := sender.To(targetPeer)
		var msgBuilder *message.Builder
		if markup != nil {
			msgBuilder = reqBuilder.Markup(markup)
		} else {
			msgBuilder = reqBuilder.Markup(nil)
		}
		_, err := msgBuilder.Edit(update.MsgID).StyledText(ctx, text...)
		return err
	})

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	log.Println("Starting bot and userbot...")
	
	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return botClient.Run(gCtx, func(ctx context.Context) error {
			status, err := botClient.Auth().Status(ctx)
			if err != nil {
				return err
			}

			if !status.Authorized {
				if _, err := botClient.Auth().Bot(ctx, botToken); err != nil {
					return err
				}
			}

			user, err := botClient.Self(ctx)
			if err != nil {
				return err
			}
			botUsername = user.Username
			log.Printf("Bot logged in successfully as @%s", botUsername)
			
			<-ctx.Done()
			return ctx.Err()
		})
	})

	g.Go(func() error {
		err := userbotClient.Run(gCtx, func(ctx context.Context) error {
			status, err := userbotClient.Auth().Status(ctx)
			if err != nil {
				return err
			}

			if !status.Authorized {
				flow := auth.NewFlow(termAuth{}, auth.SendCodeOptions{})
				if err := userbotClient.Auth().IfNecessary(ctx, flow); err != nil {
					return err
				}
			}

			user, err := userbotClient.Self(ctx)
			if err != nil {
				return err
			}
			userbotUser = user
			log.Printf("Userbot logged in successfully as @%s", user.Username)
			notifyAdminsUserbotLogin(user.Username)

			<-ctx.Done()
			return ctx.Err()
		})
		if err != nil {
			log.Printf("Userbot unavailable (%v) - membership verification will use the bot instead", err)
		}
		return nil
	})
	
	// New join requests are approved instantly via the
	// updateBotChatInviteRequester handler; pending backlogs are purged
	// on demand with /approveall (userbot-assisted).
	log.Println("Both clients are running. Press Ctrl+C to stop.")

	if err := g.Wait(); err != nil {
		log.Fatalf("Run failed: %v", err)
	}
}

func verifyUserMembership(ctx context.Context, e tg.Entities, userID int64) {
	if botClient == nil {
		return
	}

	// Prefer the userbot when it is logged in, otherwise fall back to the
	// bot itself (requires the bot to be an admin of the channel).
	api := botClient.API()
	if userbotClient != nil && userbotUser != nil {
		api = userbotClient.API()
	}

	bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c := findChannelFor(bgCtx, api)
	if c == nil {
		log.Printf("Could not locate the channel for verification (is the bot an admin of the channel?)")
		return
	}

	// Prefer the user's access hash from update entities
	var participantPeer tg.InputPeerClass = &tg.InputPeerUser{UserID: userID}
	if u, found := e.Users[userID]; found {
		participantPeer = u.AsInputPeer()
	}

	participant, err := api.ChannelsGetParticipant(bgCtx, &tg.ChannelsGetParticipantRequest{
		Channel: &tg.InputChannel{
			ChannelID:  c.ID,
			AccessHash: c.AccessHash,
		},
		Participant: participantPeer,
	})

	sender := message.NewSender(botClient.API())
	var inputPeer tg.InputPeerClass
	if u, found := e.Users[userID]; found {
		inputPeer = u.AsInputPeer()
	} else {
		inputPeer = &tg.InputPeerUser{UserID: userID}
	}

	if err == nil && participant != nil {
		markUserVerified(userID)

		text := []styling.StyledTextOption{
			styling.Bold("✅ Verification Complete!\n\nYou are now a verified member. Use /start to access all features."),
		}
		_, _ = sender.To(inputPeer).StyledText(bgCtx, text...)
		return
	}

	log.Printf("Membership check failed for user %d: %v", userID, err)

	text := []styling.StyledTextOption{
		styling.Bold("❌ You are not a member of our channel yet.\n\nPlease join first, then click verify again."),
	}
	_, _ = sender.To(inputPeer).StyledText(bgCtx, text...)
}

// trackChat remembers every chat the bot has seen, so the join-request
// sweeper can auto-approve in any channel/group where the bot is admin -
// not only the configured CHANNEL_ID one.
var (
	trackMu      sync.Mutex
	trackedChats = make(map[int64]tg.InputPeerClass)
	userPeers    = make(map[int64]*tg.InputPeerUser)
)

// trackUserPeer remembers each user's InputPeer (with access hash) so the
// bot can proactively message them - required by Telegram, a bare
// InputPeerUser without a hash fails with PEER_ID_INVALID.
func trackUserPeer(e tg.Entities, userID int64) {
	if userID == 0 {
		return
	}
	u, ok := e.Users[userID]
	if !ok {
		return
	}
	trackMu.Lock()
	userPeers[userID] = &tg.InputPeerUser{UserID: u.ID, AccessHash: u.AccessHash}
	trackMu.Unlock()
}

func trackChat(e tg.Entities, peerID tg.PeerClass) {
	var id int64
	var peer tg.InputPeerClass
	switch p := peerID.(type) {
	case *tg.PeerChannel:
		id = p.ChannelID
		if ch, found := e.Channels[p.ChannelID]; found {
			peer = ch.AsInputPeer()
		} else {
			peer = &tg.InputPeerChannel{ChannelID: p.ChannelID}
		}
	case *tg.PeerChat:
		id = p.ChatID
		peer = &tg.InputPeerChat{ChatID: p.ChatID}
	}
	if id == 0 || peer == nil {
		return
	}
	trackMu.Lock()
	trackedChats[id] = peer
	trackMu.Unlock()
}

var (
	ubPeersMu sync.Mutex
	ubPeers   map[int64]tg.InputPeerClass
	ubPeersAt time.Time
)

// isApproveAllCmd matches both /approveall and /approve all.
func isApproveAllCmd(text string) bool {
	t := strings.ToLower(strings.TrimSpace(text))
	return t == "/approveall" || strings.HasPrefix(t, "/approveall@") ||
		t == "/approve all" || strings.HasPrefix(t, "/approve all@")
}

// userbotLookupChannel returns the userbot-side InputPeer for a chat ID,
// refreshing the userbot's dialog cache when needed. Access hashes are
// session-specific, so the userbot must use peers resolved with its own
// credentials. Pass force=true to bypass the 1-minute cache (needed right
// after the userbot was added to a new channel).
func userbotLookupChannel(ctx context.Context, id int64, force bool) tg.InputPeerClass {
	ubPeersMu.Lock()
	defer ubPeersMu.Unlock()
	if force || ubPeers == nil || time.Since(ubPeersAt) > time.Minute {
		if !refreshUserbotPeers(ctx) {
			return nil
		}
		ubPeersAt = time.Now()
	}
	return ubPeers[id]
}

func refreshUserbotPeers(ctx context.Context) bool {
	if userbotClient == nil || userbotUser == nil {
		return false
	}
	result, err := userbotClient.API().MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
		OffsetPeer: &tg.InputPeerEmpty{},
		Limit:      100,
	})
	if err != nil {
		return false
	}
	dialogs, ok := result.(*tg.MessagesDialogs)
	if !ok {
		return false
	}
	peers := make(map[int64]tg.InputPeerClass)
	for _, ch := range dialogs.Chats {
		switch c := ch.(type) {
		case *tg.Channel:
			if c.Min {
				continue
			}
			peers[c.ID] = &tg.InputPeerChannel{ChannelID: c.ID, AccessHash: c.AccessHash}
		case *tg.Chat:
			if c.Left || c.Deactivated {
				continue
			}
			peers[c.ID] = &tg.InputPeerChat{ChatID: c.ID}
		}
	}
	ubPeers = peers
	return true
}

// runApproveAllForChannel purges every pending join request in a channel.
// Bots cannot list join requests (BOT_METHOD_INVALID), so the bot pulls its
// companion userbot in: it adds the userbot to the channel, grants it admin
// rights with "Invite Users", the userbot lists and approves everything, and
// finally leaves the channel again. Brand-new requests don't need this -
// the bot approves those directly from updateBotChatInviteRequester.
func runApproveAllForChannel(ctx context.Context, botChannel tg.InputChannelClass, channelID int64) (int, int, error) {
	if userbotClient == nil || userbotUser == nil {
		return 0, 0, fmt.Errorf("the userbot is not logged in yet - wait for the login to finish and run /approveall again")
	}
	botAPI := botClient.API()

	// Fast path: the userbot account can already see the channel (e.g. it
	// belongs to the channel owner) - no invite or promotion needed.
	var ubPeer tg.InputPeerClass
	if p := userbotLookupChannel(ctx, channelID, true); p != nil {
		ubPeer = p
	}

	// Otherwise the bot pulls its companion userbot in: add it to the
	// channel and grant it admin rights with "Invite Users" so it can list
	// the pending queue.
	if ubPeer == nil {
		// Resolve the userbot user with the bot's session (access hashes
		// are session-specific).
		res, err := botAPI.ContactsResolveUsername(ctx, userbotUser.Username)
		if err != nil {
			return 0, 0, fmt.Errorf("resolve @%s: %w", userbotUser.Username, err)
		}
		var ubUser *tg.User
		for _, u := range res.Users {
			if us, ok := u.(*tg.User); ok && us.ID == userbotUser.ID {
				ubUser = us
			}
		}
		if ubUser == nil {
			return 0, 0, fmt.Errorf("could not resolve @%s", userbotUser.Username)
		}
		ubInput := &tg.InputUser{UserID: ubUser.ID, AccessHash: ubUser.AccessHash}

		if _, err := botAPI.ChannelsInviteToChannel(ctx, &tg.ChannelsInviteToChannelRequest{
			Channel: botChannel,
			Users:   []tg.InputUserClass{ubInput},
		}); err != nil {
			if !strings.Contains(err.Error(), "USER_ALREADY_PARTICIPANT") &&
				!strings.Contains(err.Error(), "USER_NOT_MUTUAL_CONTACT") {
				return 0, 0, fmt.Errorf("add @%s to the channel: %w\nMake sure the bot is an admin with 'Invite Users' rights in this channel", userbotUser.Username, err)
			}
		}
		time.Sleep(2 * time.Second)
		if _, err := botAPI.ChannelsEditAdmin(ctx, &tg.ChannelsEditAdminRequest{
			Channel:     botChannel,
			UserID:      ubInput,
			AdminRights: tg.ChatAdminRights{InviteUsers: true},
		}); err != nil {
			// Non-fatal: if the userbot account already holds the rights,
			// listing works anyway.
			log.Printf("Promote @%s failed (continuing): %v", userbotUser.Username, err)
		}

		// Give the userbot's session a moment to see the new channel,
		// forcing a dialog refresh on every attempt.
		for attempt := 0; attempt < 6; attempt++ {
			time.Sleep(2 * time.Second)
			if p := userbotLookupChannel(ctx, channelID, true); p != nil {
				ubPeer = p
				break
			}
		}
		if ubPeer == nil {
			return 0, 0, fmt.Errorf("@%s joined but its session cannot see the channel yet - run /approveall again in a moment", userbotUser.Username)
		}
	}

	importers, hashes, err := fetchPendingJoinRequestersWith(ctx, userbotClient.API(), ubPeer)
	if err != nil {
		return 0, 0, fmt.Errorf("list join requests: %w\nMake sure @%s has admin rights with 'Invite Users' in this channel", err, userbotUser.Username)
	}
	approved, failed := approveJoiners(ctx, userbotClient.API(), ubPeer, importers, hashes)

	// Clean up: the userbot leaves the channel again (channel owners cannot
	// leave - ignore that error).
	if pc, ok := ubPeer.(*tg.InputPeerChannel); ok {
		if _, lerr := userbotClient.API().ChannelsLeaveChannel(ctx, &tg.InputChannel{ChannelID: pc.ChannelID, AccessHash: pc.AccessHash}); lerr != nil {
			log.Printf("@%s could not leave the channel: %v", userbotUser.Username, lerr)
		}
	}

	return approved, failed, nil
}

// approveJoiners approves every listed join requester via the given client.
func approveJoiners(ctx context.Context, api *tg.Client, peer tg.InputPeerClass, importers []tg.ChatInviteImporter, hashes map[int64]int64) (approved, failed int) {
	for _, req := range importers {
		if _, err := api.MessagesHideChatJoinRequest(ctx, &tg.MessagesHideChatJoinRequestRequest{
			Peer:     peer,
			UserID:   &tg.InputUser{UserID: req.UserID, AccessHash: hashes[req.UserID]},
			Approved: true,
		}); err != nil {
			failed++
			log.Printf("Join-request approval failed for user %d: %v", req.UserID, err)
			continue
		}
		markUserVerified(req.UserID)
		approved++
	}
	return approved, failed
}

// fetchPendingJoinRequestersWith lists every user with a pending join request
// in the given chat, paginating until the pending list is exhausted (or the
// 10,000-user safety cap is hit). It also returns per-user access hashes.
func fetchPendingJoinRequestersWith(ctx context.Context, api *tg.Client, peer tg.InputPeerClass) ([]tg.ChatInviteImporter, map[int64]int64, error) {
	var all []tg.ChatInviteImporter
	hashes := make(map[int64]int64)
	seen := make(map[int64]struct{})

	// Offset must advance to the last importer of the previous page,
	// otherwise every page returns the same first 200 requesters.
	var offsetUser tg.InputUserClass = &tg.InputUser{}

	for page := 0; page < 50; page++ {
		result, err := api.MessagesGetChatInviteImporters(ctx, &tg.MessagesGetChatInviteImportersRequest{
			Peer:       peer,
			OffsetUser: offsetUser,
			Requested:  true,
			Limit:      200,
		})
		if err != nil {
			return nil, nil, err
		}

		for _, u := range result.Users {
			if us, ok := u.(*tg.User); ok {
				hashes[us.ID] = us.AccessHash
			}
		}

		fresh := 0
		for _, req := range result.Importers {
			if _, dup := seen[req.UserID]; dup {
				continue
			}
			seen[req.UserID] = struct{}{}
			all = append(all, req)
			fresh++
			if hash, ok := hashes[req.UserID]; ok {
				offsetUser = &tg.InputUser{UserID: req.UserID, AccessHash: hash}
			}
		}

		if fresh < 200 {
			break
		}
	}
	return all, hashes, nil
}

func runBroadcast(adminID int64, msgID int) {
	bgCtx := context.Background()

	userFileMutex.Lock()
	if verifiedUsers == nil {
		initVerifiedUsers()
	}
	users := make([]int64, 0, len(verifiedUsers))
	for u := range verifiedUsers {
		users = append(users, u)
	}
	userFileMutex.Unlock()

	sem := make(chan struct{}, 20)
	var wg sync.WaitGroup

	successCount := 0
	blockedCount := 0
	var countMutex sync.Mutex

	for _, t := range users {
		wg.Add(1)
		sem <- struct{}{}
		go func(targetID int64) {
			defer wg.Done()
			defer func() { <-sem }()
			
			_, err := botClient.API().MessagesForwardMessages(bgCtx, &tg.MessagesForwardMessagesRequest{
				FromPeer:   &tg.InputPeerUser{UserID: adminID},
				ToPeer:     &tg.InputPeerUser{UserID: targetID},
				ID:         []int{msgID},
				RandomID:   []int64{rand.Int63()},
				DropAuthor: true,
			})

			countMutex.Lock()
			if err != nil {
				blockedCount++
			} else {
				successCount++
			}
			countMutex.Unlock()
		}(t)
	}

	wg.Wait()

	sender := message.NewSender(botClient.API())
	text := []styling.StyledTextOption{
		styling.Bold(fmt.Sprintf("Broadcast Completed 🟢\n\nSent: %d\nBlocked: %d\nTotal: %d", successCount, blockedCount, len(users))),
	}
	_, _ = sender.To(&tg.InputPeerUser{UserID: adminID}).StyledText(bgCtx, text...)
}

func initVerifiedUsers() {
	verifiedUsers = make(map[int64]struct{})
	dataDir := "data"
	filePath := filepath.Join(dataDir, "verified_users.txt")
	content, err := os.ReadFile(filePath)
	if err == nil {
		lines := strings.Split(string(content), "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			if id, err := strconv.ParseInt(line, 10, 64); err == nil {
				verifiedUsers[id] = struct{}{}
			}
		}
	}
}
