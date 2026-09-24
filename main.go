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
	userFileMutex  sync.Mutex
	knownUsers     map[int64]struct{}
	userbotClient  *telegram.Client
	userbotUser    *tg.User
	botClient      *telegram.Client
	broadcastMutex sync.Mutex
	broadcastState = make(map[int64]int)
)

func isAdmin(userID int64) bool {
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

type termAuth struct{}

func (t termAuth) Phone(_ context.Context) (string, error) {
	fmt.Print("Enter phone number: ")
	reader := bufio.NewReader(os.Stdin)
	phone, _ := reader.ReadString('\n')
	return strings.TrimSpace(phone), nil
}

func (t termAuth) Password(_ context.Context) (string, error) {
	fmt.Print("Enter 2FA password (leave empty if none): ")
	reader := bufio.NewReader(os.Stdin)
	pass, _ := reader.ReadString('\n')
	return strings.TrimSpace(pass), nil
}

func (t termAuth) AcceptTermsOfService(_ context.Context, tos tg.HelpTermsOfService) error {
	return nil
}

func (t termAuth) Code(_ context.Context, _ *tg.AuthSentCode) (string, error) {
	fmt.Print("Enter code: ")
	reader := bufio.NewReader(os.Stdin)
	code, _ := reader.ReadString('\n')
	return strings.TrimSpace(code), nil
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

	apiID, err := strconv.Atoi(apiIDStr)
	if err != nil {
		log.Fatalf("Invalid API_ID: %v", err)
	}

	dispatcher := tg.NewUpdateDispatcher()

	backupMgr := NewBackupManager(context.Background())
	if err := backupMgr.Start(); err != nil {
		log.Printf("BackupManager failed to start: %v", err)
	}
	defer backupMgr.Stop()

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

	var botUsername string

	dispatcher.OnNewMessage(func(ctx context.Context, e tg.Entities, update *tg.UpdateNewMessage) error {
		msg, ok := update.Message.(*tg.Message)
		if !ok || msg.Out {
			return nil
		}

		if peer, ok := msg.PeerID.(*tg.PeerUser); ok {
			saveUserID(peer.UserID)
		}

		var peerUserID int64
		if peer, ok := msg.PeerID.(*tg.PeerUser); ok {
			peerUserID = peer.UserID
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

			text := []styling.StyledTextOption{
				styling.Bold(fmt.Sprintf("Hey %s 👋,\n\nWelcome To Our TelePilot Bot, Which Can Help You To Automatically Approves Upcoming User(s) Join Requests Or Pending Requests For Your Telegram Channel/Group", firstName)),
			}

			markup := &tg.ReplyInlineMarkup{
				Rows: []tg.KeyboardButtonRow{
					{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonURL{
								Text: "Add To Channel",
								URL:  fmt.Sprintf("https://t.me/%s?startchannel&admin=change_info+post_messages+edit_messages+delete_messages+invite_users+restrict_members+pin_messages+manage_video_chats+manage_topics+add_admins", botUsername),
							},
							&tg.KeyboardButtonURL{
								Text: "Add To Group",
								URL:  fmt.Sprintf("https://t.me/%s?startgroup&admin=change_info+post_messages+edit_messages+delete_messages+invite_users+restrict_members+pin_messages+manage_video_chats+manage_topics+add_admins", botUsername),
							},
						},
					},
					{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonCallback{
								Text: "Usage Guide",
								Data: []byte("usage_guide"),
							},
						},
					},
				},
			}

			_, err := sender.Answer(e, update).Markup(markup).StyledText(ctx, text...)
			return err
		} else if strings.HasPrefix(msg.Message, "/approveall") {
			sender := message.NewSender(botClient.API())

			if _, isPrivate := msg.PeerID.(*tg.PeerUser); isPrivate {
				text := []styling.StyledTextOption{
					styling.Bold("This Command is Only Available For Channel/Group if The Bot is An Admin."),
				}
				_, err := sender.Answer(e, update).StyledText(ctx, text...)
				return err
			}
		} else if strings.HasPrefix(msg.Message, "/stats") {
			if peerUserID != 0 && isAdmin(peerUserID) {
				userFileMutex.Lock()
				if knownUsers == nil {
					initKnownUsers()
				}
				totalUsers := len(knownUsers)
				userFileMutex.Unlock()

				sender := message.NewSender(botClient.API())
				text := []styling.StyledTextOption{
					styling.Bold(fmt.Sprintf("Bot Statistics 🗽\n\nBot Users: %d", totalUsers)),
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

		return nil
	})

	dispatcher.OnUpdateJoinChannelRequest(func(ctx context.Context, e tg.Entities, update *tg.UpdateBotAllowUserID) error {
		if userbotClient == nil || userbotUser == nil {
			return nil
		}

		go func() {
			bgCtx := context.Background()

			channelPeer := &tg.InputPeerChannel{
				ChannelID:  update.ChannelID,
				AccessHash: 0,
			}

			if c, found := e.Channels[update.ChannelID]; found {
				channelPeer.AccessHash = c.AccessHash
			}

			_, err := userbotClient.API().MessagesHidePeerSettingsBar(bgCtx, &tg.MessagesHidePeerSettingsBarRequest{
				Peer: channelPeer,
			})
			if err != nil {
			}

			_, err = userbotClient.API().ChannelsEditBanned(bgCtx, &tg.ChannelsEditBannedRequest{
				Channel: channelPeer,
				Participant: &tg.InputPeerUser{
					UserID: update.UserID,
				},
				BannedRights: &tg.ChatBannedRights{
					UntilDate: 0,
				},
			})
			if err != nil {
			}
		}()

		return nil
	})

	dispatcher.OnUpdateChatJoinRequest(func(ctx context.Context, e tg.Entities, update *tg.UpdateBotChatJoinRequest) error {
		if userbotClient == nil || userbotUser == nil {
			return nil
		}

		go func() {
			bgCtx := context.Background()

			var peer tg.InputPeerClass
			if update.ChatID != 0 {
				peer = &tg.InputPeerChat{ChatID: update.ChatID}
			} else if update.ChannelID != 0 {
				channelPeer := &tg.InputPeerChannel{
					ChannelID:  update.ChannelID,
					AccessHash: 0,
				}
				if c, found := e.Channels[update.ChannelID]; found {
					channelPeer.AccessHash = c.AccessHash
				}
				peer = channelPeer
			}

			if peer != nil {
				_, _ = userbotClient.API().MessagesHidePeerSettingsBar(bgCtx, &tg.MessagesHidePeerSettingsBarRequest{
					Peer: peer,
				})
			}
		}()

		return nil
	})

	dispatcher.OnNewChannelMessage(func(ctx context.Context, e tg.Entities, update *tg.UpdateNewChannelMessage) error {
		msg, ok := update.Message.(*tg.Message)
		if !ok || msg.Out {
			return nil
		}

		if strings.HasPrefix(msg.Message, "/approveall") {
			if userbotClient == nil || userbotUser == nil {
				return nil
			}

			go func() {
				bgCtx := context.Background()

				channel, ok := e.Channels[update.ChannelID]
				if !ok {
					return
				}

				result, err := userbotClient.API().ChannelsGetJoinRequests(bgCtx, &tg.ChannelsGetJoinRequestsRequest{
					Channel: channel.AsInputChannel(),
					Limit:   100,
				})
				if err != nil {
					return
				}

				switch r := result.(type) {
				case *tg.ChannelsJoinRequests:
					for _, req := range r.Requests {
						if u, ok := req.(*tg.JoinedByRequest); ok {
							_, _ = userbotClient.API().ChannelsApproveJoinRequest(bgCtx, &tg.ChannelsApproveJoinRequestRequest{
								Channel: channel.AsInputChannel(),
								UserID:  u.UserID,
							})
						}
					}
				}
			}()

			return nil
		}

		return nil
	})

	dispatcher.OnNewChatMessage(func(ctx context.Context, e tg.Entities, update *tg.UpdateNewMessage) error {
		msg, ok := update.Message.(*tg.Message)
		if !ok || msg.Out {
			return nil
		}

		if strings.HasPrefix(msg.Message, "/approveall") {
			if userbotClient == nil || userbotUser == nil {
				return nil
			}

			go func() {
				bgCtx := context.Background()

				chat, ok := e.Chats[update.ChatID]
				if !ok {
					return
				}

				result, err := userbotClient.API().MessagesGetJoinRequests(bgCtx, &tg.MessagesGetJoinRequestsRequest{
					Peer:  chat.AsInputPeer(),
					Limit: 100,
				})
				if err != nil {
					return
				}

				switch r := result.(type) {
				case *tg.JoinRequests:
					for _, req := range r.Updates {
						if u, ok := req.(*tg.JoinedByRequest); ok {
							_, _ = userbotClient.API().MessagesApproveChatJoinRequest(bgCtx, &tg.MessagesApproveChatJoinRequestRequest{
								Peer:   chat.AsInputPeer(),
								UserID: u.UserID,
							})
						}
					}
				}
			}()

			return nil
		}

		return nil
	})

	dispatcher.OnUserUpdate(func(ctx context.Context, e tg.Entities, updates ...tg.Update) error {
		for _, update := range updates {
			if u, ok := update.(*tg.UpdateBotInlineQuery); ok {
				_ = u
			}

			if allowUpdate, ok := update.(*tg.UpdateBotAllowUserID); ok {
				if userbotClient == nil || userbotUser == nil {
					return nil
				}

				go func(update *tg.UpdateBotAllowUserID) {
					defer func() {
						if r := recover(); r != nil {
						}
					}()

					sender := message.NewSender(botClient.API())

					var inputPeer tg.InputPeerClass
					if u, found := e.Users[update.UserID]; found {
						inputPeer = u.AsInputPeer()
					} else {
						inputPeer = &tg.InputPeerUser{UserID: update.UserID}
					}

					text := []styling.StyledTextOption{
						styling.Bold("Approved ✅"),
					}

					_, _ = sender.To(inputPeer).StyledText(context.Background(), text...)
					saveUserID(update.UserID)
				}(allowUpdate)
			}
		}
		return nil
	})

	dispatcher.OnBotCallbackQuery(func(ctx context.Context, e tg.Entities, update *tg.UpdateBotCallbackQuery) error {
		data := string(update.Data)

		saveUserID(update.UserID)

		_, _ = botClient.API().MessagesSetBotCallbackAnswer(ctx, &tg.MessagesSetBotCallbackAnswerRequest{
			QueryID: update.QueryID,
		})

		var text []styling.StyledTextOption
		var markup *tg.ReplyInlineMarkup

		if data == "usage_guide" {
			text = []styling.StyledTextOption{
				styling.Bold("Usage Guide 📖\n\n① Make Me Admin in Your Channel/Group.\n┆\n➤ New Join Requests Are Auto-Approved\n┆\n③ Use /approveall For Pending Requests"),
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
				styling.Bold(fmt.Sprintf("Hey %s 👋,\n\nWelcome To Our TelePilot Bot, Which Can Help You To Automatically Approves Upcoming User(s) Join Requests Or Pending Requests For Your Telegram Channel/Group", firstName)),
			}
			markup = &tg.ReplyInlineMarkup{
				Rows: []tg.KeyboardButtonRow{
					{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonURL{
								Text: "Add To Channel",
								URL:  fmt.Sprintf("https://t.me/%s?startchannel&admin=change_info+post_messages+edit_messages+delete_messages+invite_users+restrict_members+pin_messages+manage_video_chats+manage_topics+add_admins", botUsername),
							},
							&tg.KeyboardButtonURL{
								Text: "Add To Group",
								URL:  fmt.Sprintf("https://t.me/%s?startgroup&admin=change_info+post_messages+edit_messages+delete_messages+invite_users+restrict_members+pin_messages+manage_video_chats+manage_topics+add_admins", botUsername),
							},
						},
					},
					{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonCallback{
								Text: "Usage Guide",
								Data: []byte("usage_guide"),
							},
						},
					},
				},
			}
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
		return userbotClient.Run(gCtx, func(ctx context.Context) error {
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
			
			<-ctx.Done()
			return ctx.Err()
		})
	})
	
	log.Println("Both clients are running. Press Ctrl+C to stop.")

	if err := g.Wait(); err != nil {
		log.Fatalf("Run failed: %v", err)
	}
}

func runBroadcast(adminID int64, msgID int) {
	bgCtx := context.Background()

	dataDir := "data"
	filePath := filepath.Join(dataDir, "usersids.txt")
	content, err := os.ReadFile(filePath)
	if err != nil {
		return
	}

	lines := strings.Split(string(content), "\n")
	var targets []int64
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if id, err := strconv.ParseInt(line, 10, 64); err == nil {
			targets = append(targets, id)
		}
	}

	sem := make(chan struct{}, 20)
	var wg sync.WaitGroup

	for _, t := range targets {
		wg.Add(1)
		sem <- struct{}{}
		go func(targetID int64) {
			defer wg.Done()
			defer func() { <-sem }()
			
			_, _ = botClient.API().MessagesForwardMessages(bgCtx, &tg.MessagesForwardMessagesRequest{
				FromPeer:   &tg.InputPeerUser{UserID: adminID},
				ToPeer:     &tg.InputPeerUser{UserID: targetID},
				ID:         []int{msgID},
				RandomID:   []int64{rand.Int63()},
				DropAuthor: true,
			})
		}(t)
	}

	wg.Wait()

	sender := message.NewSender(botClient.API())
	text := []styling.StyledTextOption{
		styling.Bold("Broadcast Completed 🟢"),
	}
	_, _ = sender.To(&tg.InputPeerUser{UserID: adminID}).StyledText(bgCtx, text...)
}

func initKnownUsers() {
	knownUsers = make(map[int64]struct{})
	dataDir := "data"
	filePath := filepath.Join(dataDir, "usersids.txt")
	content, err := os.ReadFile(filePath)
	if err == nil {
		lines := strings.Split(string(content), "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			if id, err := strconv.ParseInt(line, 10, 64); err == nil {
				knownUsers[id] = struct{}{}
			}
		}
	}
}

func saveUserID(userID int64) {
	userFileMutex.Lock()
	defer userFileMutex.Unlock()

	if knownUsers == nil {
		initKnownUsers()
	}

	if _, exists := knownUsers[userID]; exists {
		return
	}

	dataDir := "data"
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		log.Printf("Error creating data dir: %v", err)
		return
	}

	filePath := filepath.Join(dataDir, "usersids.txt")
	f, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		log.Printf("Error opening usersids.txt: %v", err)
		return
	}
	defer f.Close()

	if _, err := f.WriteString(fmt.Sprintf("%d\n", userID)); err != nil {
		log.Printf("Error writing to usersids.txt: %v", err)
		return
	}
	
	knownUsers[userID] = struct{}{}
}
