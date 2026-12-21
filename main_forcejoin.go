package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	botClient            *telegram.Client
	broadcastMutex       sync.Mutex
	broadcastState       = make(map[int64]int)
	channelID      int64
	channelUsername string
	channelIDEnv         int64
	cachedChannel        *tg.Channel
	cachedInviteLink     string
	botUsername          string
)

// ---------------- i18n: per-user language ----------------

var (
	langMu     sync.Mutex
	userLangs  = make(map[int64]string)
	langLoaded bool
)

var langFile = filepath.Join("data", "languages.json")

var langNames = map[string]string{
	"en": "🇬🇧 English",
	"hi": "🇮🇳 हिंदी",
	"ar": "🇸🇦 العربية",
	"es": "🇪🇸 Español",
	"ru": "🇷🇺 Русский",
	"pt": "🇧🇷 Português",
	"id": "🇮🇩 Indonesia",
	"de": "🇩🇪 Deutsch",
}

var translations = map[string]map[string]string{
	"en": {
		"start_verified":     "Hey %s 👋,\n\nWhat can this bot do?\n\n🤖 I automatically approve new member join requests for channels & groups. Add me as an admin with \"Invite Users via Link\" permission and I will handle the rest!\n\n⚡️ /approveall - approve all pending requests\n\n👨‍💻 Made by PERFORMERXD",
		"start_unverified":   "Hey %s 👋,\n\nWhat can this bot do?\n\n🤖 I automatically approve new member join requests for channels & groups.\n\n📢 You must join our support channel first to use this bot. Join now and verify your membership!",
		"accepted_dm":        "❤️ %s has been accepted in %s!\n\nPlease Click \"Im Not A Robot 🤖\" Button To Verify That You Are A Human.",
		"help_menu":          "🤖 Here Is My Help Menu\n\n👤 User Commands To Be Used In Groups And PM\n\n▶️ /start : Starts The Bot.\n❓ /help : Showcase The Help Menu.\n🆔 /id [username or reply] : Extract The Id.\n\n⚙️ Miscellaneous Commands\n\n🔥 /approveall : Bulk Pending Requests Approve.\n📊 /stats : Check Bot Statistics\n\n⚠️ Note: To use /approveall, tap Login and connect your own Telegram account. Then /approveall lists the channels/groups where you are admin.",
		"verify_complete":    "✅ Verification Complete!\n\nYou are now a verified member. Use /start to access all features.",
		"verify_not_member":  "❌ You are not a member of our channel yet.\n\nPlease join first, then click verify again.",
		"approveall_result":  "✅ Approve All Complete 🟢\n\nApproved: %d\nFailed: %d",
		"approveall_private": "This Command is Only Available For Channel/Group if The Bot is An Admin.",
		"only_channel":       "Join requests are only supported in channels/supergroups.",
		"lang_set":           "✅ Language set to English.",
		"choose_language":    "🌐 Choose your language:",
	},
	"hi": {
		"start_verified":     "नमस्ते %s 👋,\n\nयह बॉट क्या कर सकता है?\n\n🤖 मैं चैनल और ग्रुप की नई सदस्यता रिक्वेस्ट अपने आप अप्रूव करता हूँ। मुझे \"Invite Users via Link\" परमिशन के साथ एडमिन बनाएं और बाकी मैं संभाल लूंगा!\n\n⚡️ /approveall - सभी पेंडिंग रिक्वेस्ट अप्रूव करें\n\n👨‍💻 Made by PERFORMERXD",
		"start_unverified":   "नमस्ते %s 👋,\n\nयह बॉट क्या कर सकता है?\n\n🤖 मैं चैनल और ग्रुप की नई सदस्यता रिक्वेस्ट अपने आप अप्रूव करता हूँ।\n\n📢 इस बॉट का उपयोग करने के लिए पहले हमारे सपोर्ट चैनल को ज्वाइन करें। अभी ज्वाइन करें और मेंबरशिप वेरीफाई करें!",
		"accepted_dm":        "❤️ %s को %s में शामिल कर लिया गया!\n\nकृपया \"Im Not A Robot 🤖\" बटन दबाएं और साबित करें कि आप इंसान हैं।",
		"help_menu":          "🤖 यहाँ है मेरा हेल्प मेनू\n\n👤 यूज़र कमांड्स (ग्रुप और PM में उपयोग करें)\n\n▶️ /start : बॉट शुरू करता है।\n❓ /help : हेल्प मेनू दिखाता है।\n🆔 /id [username या reply] : आईडी निकालें।\n\n⚙️ अन्य कमांड्स\n\n🔥 /approveall : सभी पेंडिंग रिक्वेस्ट अप्रूव करें।\n📊 /stats : बॉट स्टैटिस्टिक्स देखें।\n\n⚠️ नोट: चैनल में /approveall के लिए पहले अप्रूवर (userbot) को 'Invite Users' परमिशन के साथ एडमिन बनाएं।",
		"verify_complete":    "✅ वेरीफिकेशन पूरा हुआ!\n\nअब आप वेरीफाइड सदस्य हैं। सभी फीचर्स के लिए /start दबाएं।",
		"verify_not_member":  "❌ आप अभी हमारे चैनल के सदस्य नहीं हैं।\n\nकृपया पहले ज्वाइन करें, फिर दोबारा वेरीफाई दबाएं।",
		"approveall_result":  "✅ सभी रिक्वेस्ट अप्रूव हो गईं 🟢\n\nअप्रूव: %d\nफेल: %d",
		"approveall_private": "यह कमांड केवल चैनल/ग्रुप में काम करता है जहाँ बॉट एडमिन है।",
		"only_channel":       "ज्वाइन रिक्वेस्ट केवल चैनल/सुपरग्रुप में सपोर्टेड हैं।",
		"lang_set":           "✅ भाषा हिंदी सेट हो गई।",
		"choose_language":    "🌐 अपनी भाषा चुनें:",
	},
	"ar": {
		"start_verified":     "مرحباً %s 👋،\n\nماذا يمكن لهذا البوت أن يفعل؟\n\n🤖 أوافق تلقائياً على طلبات الانضمام الجديدة للقنوات والمجموعات. أضفني كمسؤول بصلاحية \"Invite Users via Link\" وسأتولى الباقي!\n\n⚡️ /approveall - الموافقة على جميع الطلبات المعلقة\n\n👨‍💻 Made by PERFORMERXD",
		"start_unverified":   "مرحباً %s 👋،\n\nماذا يمكن لهذا البوت أن يفعل؟\n\n🤖 أوافق تلقائياً على طلبات الانضمام الجديدة للقنوات والمجموعات.\n\n📢 يجب عليك الانضمام إلى قناة الدعم أولاً لاستخدام هذا البوت. انضم الآن وتحقق من عضويتك!",
		"accepted_dm":        "❤️ تم قبول %s في %s!\n\nيرجى الضغط على زر \"Im Not A Robot 🤖\" للتأكيد أنك إنسان.",
		"help_menu":          "🤖 هذه قائمة المساعدة\n\n👤 أوامر المستخدم (تستخدم في المجموعات والخاص)\n\n▶️ /start : يبدأ البوت.\n❓ /help : يعرض قائمة المساعدة.\n🆔 /id [اسم المستخدم أو رد] : استخراج المعرّف.\n\n⚙️ أوامر أخرى\n\n🔥 /approveall : الموافقة على جميع الطلبات المعلقة.\n📊 /stats : إحصائيات البوت.\n\n⚠️ ملاحظة: لكي يعمل /approveall في القناة، أضف المعتمد (userbot) أولاً كمشرف بصلاحية 'Invite Users'.",
		"verify_complete":    "✅ اكتمل التحقق!\n\nأنت الآن عضو موثّق. اضغط /start للوصول إلى جميع الميزات.",
		"verify_not_member":  "❌ أنت لست عضواً في قناتنا بعد.\n\nيرجى الانضمام أولاً ثم الضغط على تحقق مرة أخرى.",
		"approveall_result":  "✅ تمت الموافقة على الجميع 🟢\n\nتمت الموافقة: %d\nفشل: %d",
		"approveall_private": "هذا الأمر متاح فقط في القنوات/المجموعات حيث البوت مسؤول.",
		"only_channel":       "طلبات الانضمام مدعومة فقط في القنوات/المجموعات الخارقة.",
		"lang_set":           "✅ تم تعيين اللغة إلى العربية.",
		"choose_language":    "🌐 اختر لغتك:",
	},
	"es": {
		"start_verified":     "Hola %s 👋,\n\n¿Qué puede hacer este bot?\n\n🤖 Apruebo automáticamente las nuevas solicitudes de ingreso a canales y grupos. ¡Agrégame como administrador con el permiso \"Invite Users via Link\" y me encargo del resto!\n\n⚡️ /approveall - aprobar todas las solicitudes pendientes\n\n👨‍💻 Made by PERFORMERXD",
		"start_unverified":   "Hola %s 👋,\n\n¿Qué puede hacer este bot?\n\n🤖 Apruebo automáticamente las nuevas solicitudes de ingreso a canales y grupos.\n\n📢 Debes unirte a nuestro canal de soporte primero para usar este bot. ¡Únete ahora y verifica tu membresía!",
		"accepted_dm":        "❤️ ¡%s ha sido aceptado en %s!\n\nPor favor pulsa el botón \"Im Not A Robot 🤖\" para verificar que eres humano.",
		"help_menu":          "🤖 Aquí está mi menú de ayuda\n\n👤 Comandos de usuario (en grupos y MD)\n\n▶️ /start : Inicia el bot.\n❓ /help : Muestra el menú de ayuda.\n🆔 /id [usuario o responder] : Extrae el ID.\n\n⚙️ Comandos varios\n\n🔥 /approveall : Aprueba todas las solicitudes pendientes.\n📊 /stats : Estadísticas del bot.\n\n⚠️ Nota: Para que /approveall funcione en un canal, primero añade el aprobador (userbot) como admin con el permiso 'Invite Users'.",
		"verify_complete":    "✅ ¡Verificación completa!\n\nYa eres miembro verificado. Usa /start para acceder a todas las funciones.",
		"verify_not_member":  "❌ Aún no eres miembro de nuestro canal.\n\nÚnete primero y pulsa verificar de nuevo.",
		"approveall_result":  "✅ Todas las solicitudes aprobadas 🟢\n\nAprobadas: %d\nFallidas: %d",
		"approveall_private": "Este comando solo está disponible en canales/grupos donde el bot es administrador.",
		"only_channel":       "Las solicitudes de ingreso solo están disponibles en canales/supergrupos.",
		"lang_set":           "✅ Idioma configurado a Español.",
		"choose_language":    "🌐 Elige tu idioma:",
	},
	"ru": {
		"start_verified":     "Привет %s 👋,\n\nЧто умеет этот бот?\n\n🤖 Я автоматически одобряю новые заявки на вступление в каналы и группы. Добавьте меня админом с правом \"Invite Users via Link\", и я всё сделаю сам!\n\n⚡️ /approveall - одобрить все заявки\n\n👨‍💻 Made by PERFORMERXD",
		"start_unverified":   "Привет %s 👋,\n\nЧто умеет этот бот?\n\n🤖 Я автоматически одобряю новые заявки на вступление в каналы и группы.\n\n📢 Сначала вступите в наш канал поддержки, чтобы пользоваться ботом. Вступайте и подтвердите участие!",
		"accepted_dm":        "❤️ %s принят в %s!\n\nНажмите кнопку \"Im Not A Robot 🤖\", чтобы подтвердить, что вы человек.",
		"help_menu":          "🤖 Вот моё меню помощи\n\n👤 Команды пользователя (в группах и ЛС)\n\n▶️ /start : Запускает бота.\n❓ /help : Показать меню помощи.\n🆔 /id [username или ответ] : Узнать ID.\n\n⚙️ Прочие команды\n\n🔥 /approveall : Одобрить все ожидающие заявки.\n📊 /stats : Статистика бота.\n\n⚠️ Внимание: для /approveall в канале сначала сделайте одобряющего (userbot) админом с правом 'Invite Users'.",
		"verify_complete":    "✅ Проверка завершена!\n\nВы подтверждённый участник. Используйте /start для доступа ко всем функциям.",
		"verify_not_member":  "❌ Вы ещё не участник нашего канала.\n\nСначала вступите, затем нажмите проверить снова.",
		"approveall_result":  "✅ Все заявки одобрены 🟢\n\nОдобрено: %d\nОшибок: %d",
		"approveall_private": "Эта команда доступна только в каналах/группах, где бот админ.",
		"only_channel":       "Заявки поддерживаются только в каналах/супергруппах.",
		"lang_set":           "✅ Язык установлен: Русский.",
		"choose_language":    "🌐 Выберите язык:",
	},
	"pt": {
		"start_verified":     "Olá %s 👋,\n\nO que este bot pode fazer?\n\n🤖 Eu aprove automaticamente as novas solicitações de entrada em canais e grupos. Adicione-me como admin com a permissão \"Invite Users via Link\" e eu cuidarei do resto!\n\n⚡️ /approveall - aprovar todas as solicitações pendentes\n\n👨‍💻 Made by PERFORMERXD",
		"start_unverified":   "Olá %s 👋,\n\nO que este bot pode fazer?\n\n🤖 Eu aprove automaticamente as novas solicitações de entrada em canais e grupos.\n\n📢 Você precisa entrar no nosso canal de suporte primeiro para usar este bot. Entre agora e verifique sua membresia!",
		"accepted_dm":        "❤️ %s foi aceito em %s!\n\nPor favor clique no botão \"Im Not A Robot 🤖\" para provar que você é humano.",
		"help_menu":          "🤖 Aqui está o meu menu de ajuda\n\n👤 Comandos de usuário (em grupos e MP)\n\n▶️ /start : Inicia o bot.\n❓ /help : Mostra o menu de ajuda.\n🆔 /id [usuário ou responder] : Extrai o ID.\n\n⚙️ Comandos diversos\n\n🔥 /approveall : Aprova todas as solicitações pendentes.\n📊 /stats : Estatísticas do bot.\n\n⚠️ Nota: Para o /approveall funcionar em um canal, primeiro adicione o aprovador (userbot) como admin com a permissão 'Invite Users'.",
		"verify_complete":    "✅ Verificação concluída!\n\nAgora você é um membro verificado. Use /start para acessar todos os recursos.",
		"verify_not_member":  "❌ Você ainda não é membro do nosso canal.\n\nEntre primeiro e clique em verificar novamente.",
		"approveall_result":  "✅ Todas as solicitações aprovadas 🟢\n\nAprovadas: %d\nFalharam: %d",
		"approveall_private": "Este comando só está disponível em canais/grupos onde o bot é admin.",
		"only_channel":       "Solicitações de entrada são suportadas apenas em canais/supergrupos.",
		"lang_set":           "✅ Idioma definido para Português.",
		"choose_language":    "🌐 Escolha seu idioma:",
	},
	"id": {
		"start_verified":     "Hai %s 👋,\n\nApa yang bisa bot ini lakukan?\n\n🤖 Saya menyetujui permintaan bergabung baru untuk channel & grup secara otomatis. Tambahkan saya sebagai admin dengan izin \"Invite Users via Link\" dan sisanya saya yang urus!\n\n⚡️ /approveall - setujui semua permintaan tertunda\n\n👨‍💻 Made by PERFORMERXD",
		"start_unverified":   "Hai %s 👋,\n\nApa yang bisa bot ini lakukan?\n\n🤖 Saya menyetujui permintaan bergabung baru untuk channel & grup secara otomatis.\n\n📢 Anda harus bergabung dengan channel dukungan kami dulu untuk menggunakan bot ini. Gabung sekarang dan verifikasi keanggotaan Anda!",
		"accepted_dm":        "❤️ %s telah diterima di %s!\n\nSilakan klik tombol \"Im Not A Robot 🤖\" untuk membuktikan bahwa Anda manusia.",
		"help_menu":          "🤖 Ini adalah menu bantuan saya\n\n👤 Perintah pengguna (digunakan di grup dan PM)\n\n▶️ /start : Memulai bot.\n❓ /help : Menampilkan menu bantuan.\n🆔 /id [username atau balas] : Ekstrak ID.\n\n⚙️ Perintah lainnya\n\n🔥 /approveall : Setujui semua permintaan tertunda.\n📊 /stats : Statistik bot.\n\n⚠️ Catatan: Agar /approveall bekerja di channel, pertama tambahkan penyetuju (userbot) sebagai admin dengan izin 'Invite Users'.",
		"verify_complete":    "✅ Verifikasi selesai!\n\nAnda sekarang anggota terverifikasi. Gunakan /start untuk mengakses semua fitur.",
		"verify_not_member":  "❌ Anda belum menjadi anggota channel kami.\n\nGabung dulu, lalu klik verifikasi lagi.",
		"approveall_result":  "✅ Semua permintaan disetujui 🟢\n\nDisetujui: %d\nGagal: %d",
		"approveall_private": "Perintah ini hanya tersedia di channel/grup tempat bot menjadi admin.",
		"only_channel":       "Permintaan bergabung hanya didukung di channel/supergroup.",
		"lang_set":           "✅ Bahasa diatur ke Indonesia.",
		"choose_language":    "🌐 Pilih bahasa Anda:",
	},
	"de": {
		"start_verified":     "Hallo %s 👋,\n\nWas kann dieser Bot?\n\n🤖 Ich genehmige neue Beitrittsanfragen für Kanäle & Gruppen automatisch. Füge mich als Admin mit der Berechtigung \"Invite Users via Link\" hinzu und ich kümmere mich um den Rest!\n\n⚡️ /approveall - alle ausstehenden Anfragen genehmigen\n\n👨‍💻 Made by PERFORMERXD",
		"start_unverified":   "Hallo %s 👋,\n\nWas kann dieser Bot?\n\n🤖 Ich genehmige neue Beitrittsanfragen für Kanäle & Gruppen automatisch.\n\n📢 Du musst zuerst unserem Support-Kanal beitreten, um diesen Bot zu nutzen. Tritt jetzt bei und verifiziere deine Mitgliedschaft!",
		"accepted_dm":        "❤️ %s wurde in %s aufgenommen!\n\nBitte klicke auf \"Im Not A Robot 🤖\", um zu bestätigen, dass du ein Mensch bist.",
		"help_menu":          "🤖 Hier ist mein Hilfsmenü\n\n👤 Benutzerbefehle (in Gruppen und PM)\n\n▶️ /start : Startet den Bot.\n❓ /help : Zeigt das Hilfsmenü.\n🆔 /id [Benutzername oder Antwort] : ID extrahieren.\n\n⚙️ Sonstige Befehle\n\n🔥 /approveall : Alle ausstehenden Anfragen genehmigen.\n📊 /stats : Bot-Statistiken.\n\n⚠️ Hinweis: Damit /approveall im Kanal funktioniert, füge zuerst den Genehmiger (Userbot) als Admin mit der Berechtigung 'Invite Users' hinzu.",
		"verify_complete":    "✅ Verifizierung abgeschlossen!\n\nDu bist jetzt verifiziertes Mitglied. Nutze /start für alle Funktionen.",
		"verify_not_member":  "❌ Du bist noch kein Mitglied unseres Kanals.\n\ntritt zuerst bei und klicke dann erneut auf Verifizieren.",
		"approveall_result":  "✅ Alle Anfragen genehmigt 🟢\n\nGenehmigt: %d\nFehlgeschlagen: %d",
		"approveall_private": "Dieser Befehl ist nur in Kanälen/Gruppen verfügbar, in denen der Bot Admin ist.",
		"only_channel":       "Beitrittsanfragen werden nur in Kanälen/Supergruppen unterstützt.",
		"lang_set":           "✅ Sprache auf Deutsch gesetzt.",
		"choose_language":    "🌐 Wähle deine Sprache:",
	},
}

func loadUserLangs() {
	langMu.Lock()
	defer langMu.Unlock()
	if langLoaded {
		return
	}
	langLoaded = true
	raw, err := os.ReadFile(langFile)
	if err != nil {
		return
	}
	var m map[int64]string
	if err := json.Unmarshal(raw, &m); err != nil {
		return
	}
	for id, l := range m {
		if _, ok := langNames[l]; ok {
			userLangs[id] = l
		}
	}
}

func saveUserLangs() {
	langMu.Lock()
	defer langMu.Unlock()
	raw, err := json.Marshal(userLangs)
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(langFile), 0o755); err != nil {
		return
	}
	_ = os.WriteFile(langFile, raw, 0o644)
}

func userLang(id int64) string {
	loadUserLangs()
	langMu.Lock()
	defer langMu.Unlock()
	if l, ok := userLangs[id]; ok {
		return l
	}
	return "en"
}

func setUserLang(id int64, lang string) {
	loadUserLangs()
	if _, ok := langNames[lang]; !ok {
		return
	}
	langMu.Lock()
	userLangs[id] = lang
	langMu.Unlock()
	saveUserLangs()
}

// t returns the translated template for the user's language, falling back
// to English.
func t(id int64, key string) string {
	lang := userLang(id)
	if msgs, ok := translations[lang]; ok {
		if s, ok := msgs[key]; ok {
			return s
		}
	}
	return translations["en"][key]
}

// ---------------- end i18n ----------------

// startScreen builds the translated /start text and buttons for a user.
func startScreen(ctx context.Context, userID int64, firstName string, verified bool) ([]styling.StyledTextOption, *tg.ReplyInlineMarkup) {
	if firstName == "" {
		firstName = "User"
	}

	var key string
	if verified {
		key = "start_verified"
	} else {
		key = "start_unverified"
	}
	text := []styling.StyledTextOption{
		styling.Bold(fmt.Sprintf(t(userID, key), firstName)),
	}

	m := &tg.ReplyInlineMarkup{}
	if botUsername != "" {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{
			Buttons: []tg.KeyboardButtonClass{
				&tg.KeyboardButtonURL{
					Text: "➕ Add To Channel",
					URL:  fmt.Sprintf("https://t.me/%s?startchannel&admin=change_info+post_messages+edit_messages+delete_messages+invite_users+restrict_members+pin_messages+manage_video_chats+manage_topics+add_admins", botUsername),
				},
				&tg.KeyboardButtonURL{
					Text: "➕ Add To Group",
					URL:  fmt.Sprintf("https://t.me/%s?startgroup&admin=change_info+post_messages+edit_messages+delete_messages+invite_users+restrict_members+pin_messages+manage_video_chats+manage_topics+add_admins", botUsername),
				},
			},
		})
	}
	row2 := []tg.KeyboardButtonClass{
		&tg.KeyboardButtonURL{
			Text: "👨‍💻 Developer",
			URL:  "https://t.me/PERFORMERXD",
		},
	}
	if link := joinURL(ctx); link != "" {
		row2 = append(row2, &tg.KeyboardButtonURL{
			Text: "📢 Support Channel",
			URL:  link,
		})
	}
	m.Rows = append(m.Rows, tg.KeyboardButtonRow{Buttons: row2})
	m.Rows = append(m.Rows, tg.KeyboardButtonRow{
		Buttons: []tg.KeyboardButtonClass{
			&tg.KeyboardButtonCallback{
				Text: "🌐 Language",
				Data: []byte("language"),
			},
		},
	})
	// Per-user account login toggle (free-for-all approving).
	if hasUserSession(userID) {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{
			Buttons: []tg.KeyboardButtonClass{
				&tg.KeyboardButtonCallback{
					Text: "🔓 Logout",
					Data: []byte("user_logout"),
				},
			},
		})
	} else {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{
			Buttons: []tg.KeyboardButtonClass{
				&tg.KeyboardButtonCallback{
					Text: "🔐 Login",
					Data: []byte("user_login"),
				},
			},
		})
	}
	if isAdmin(userID) {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{
			Buttons: []tg.KeyboardButtonClass{
				&tg.KeyboardButtonCallback{
					Text: "👥 Groups",
					Data: []byte("admin_groups"),
				},
				&tg.KeyboardButtonCallback{
					Text: "📣 Broadcast",
					Data: []byte("admin_broadcast"),
				},
			},
		})
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{
			Buttons: []tg.KeyboardButtonClass{
				&tg.KeyboardButtonCallback{
					Text: "📊 Statistics",
					Data: []byte("admin_stats"),
				},
			},
		})
	}
	if !verified {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{
			Buttons: []tg.KeyboardButtonClass{
				&tg.KeyboardButtonCallback{
					Text: "✅ Verify Membership",
					Data: []byte("verify_membership"),
				},
			},
		})
	} else {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{
			Buttons: []tg.KeyboardButtonClass{
				&tg.KeyboardButtonCallback{
					Text: "Help Menu",
					Data: []byte("help_menu"),
				},
			},
		})
	}
	return text, m
}

// languageMarkup builds the language selection keyboard.
func languageMarkup() *tg.ReplyInlineMarkup {
	m := &tg.ReplyInlineMarkup{}
	var row []tg.KeyboardButtonClass
	for code, name := range langNames {
		row = append(row, &tg.KeyboardButtonCallback{
			Text: name,
			Data: []byte("setlang:" + code),
		})
		if len(row) == 2 {
			m.Rows = append(m.Rows, tg.KeyboardButtonRow{Buttons: row})
			row = nil
		}
	}
	if len(row) > 0 {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{Buttons: row})
	}
	return m
}

// sendAcceptanceDM delivers the "accepted in channel" DM with the
// "Im Not A Robot" callback button. It is ALWAYS sent by the bot - the
// userbot must never DM anyone first. The approved user's name is included
// in the message.
func sendAcceptanceDM(api *tg.Client, userPeer tg.InputPeerClass, userID int64, userName, channelTitle string) error {
	if userName == "" {
		userName = "New member"
	}
	welcomeText := []styling.StyledTextOption{
		styling.Bold(fmt.Sprintf(t(userID, "accepted_dm"), userName, channelTitle)),
	}
	welcomeMarkup := &tg.ReplyInlineMarkup{}
	welcomeMarkup.Rows = append(welcomeMarkup.Rows, tg.KeyboardButtonRow{
		Buttons: []tg.KeyboardButtonClass{
			&tg.KeyboardButtonCallback{
				Text: "Im Not A Robot 🤖",
				Data: []byte("not_a_robot"),
			},
		},
	})

	bgCtx := context.Background()
	s := message.NewSender(api)
	_, err := s.To(userPeer).Markup(welcomeMarkup).StyledText(bgCtx, welcomeText...)
	if err != nil {
		log.Printf("Failed to send acceptance DM to user %d: %v", userID, err)
	}
	return err
}

// findChannel locates the configured target channel with the bot's session.
func findChannel(ctx context.Context) *tg.Channel {
	return findChannelFor(ctx, botClient.API())
}

// findChannelFor resolves the channel using the given client. Public channels
// use the username; private channels come from CHANNEL_ID - via dialogs for
// user sessions, or channels.getChannels with access_hash = 0 for the bot
// (bots cannot call messages.getDialogs, and getChannels accepts hash 0 when
// the bot is a member/admin of the channel).
func findChannelFor(ctx context.Context, api *tg.Client) *tg.Channel {
	cached := &cachedChannel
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
	if pgEnabled {
		storeMutex.Lock()
		_, exists := adminUsers[userID]
		storeMutex.Unlock()
		if exists {
			return true
		}
		// Fallback: configured admins (ADMIN_USER_IDS env + legacy
		// data/admins.txt) are ALWAYS admins, even if the Postgres load
		// failed at startup or the flag was wiped. The owner can never be
		// locked out of admin features.
		for _, id := range readEnvAdminIDs() {
			if id == userID {
				return true
			}
		}
		for _, id := range readLegacyAdminIDs() {
			if id == userID {
				return true
			}
		}
		return false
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

// ---------------------------------------------------------------------------
// Access-request gate for /approveall: non-admins must request access; the
// owner approves/declines from a DM notification; approval unlocks exactly
// ONE /approveall run, after which a new request is required.
// ---------------------------------------------------------------------------

var (
	accessMu      sync.Mutex
	accessCredits = map[int64]struct{}{} // users with one unused /approveall credit
	accessPending = map[int64]struct{}{} // users with a pending access request
	accessNames   = map[int64]string{}   // requester display names
)

type accessStateFile struct {
	Credits []int64          `json:"credits"`
	Pending []int64          `json:"pending"`
	Names   map[int64]string `json:"names,omitempty"`
}

func accessStatePath() string {
	return filepath.Join("data", "access_state.json")
}

func loadAccessState() {
	accessMu.Lock()
	defer accessMu.Unlock()
	raw, err := os.ReadFile(accessStatePath())
	if err != nil {
		return
	}
	var st accessStateFile
	if err := json.Unmarshal(raw, &st); err != nil {
		return
	}
	for _, id := range st.Credits {
		accessCredits[id] = struct{}{}
	}
	for _, id := range st.Pending {
		accessPending[id] = struct{}{}
	}
	for id, name := range st.Names {
		accessNames[id] = name
	}
}

func saveAccessStateLocked() {
	st := accessStateFile{Names: accessNames}
	for id := range accessCredits {
		st.Credits = append(st.Credits, id)
	}
	for id := range accessPending {
		st.Pending = append(st.Pending, id)
	}
	if err := os.MkdirAll("data", 0755); err == nil {
		if raw, err := json.MarshalIndent(st, "", "  "); err == nil {
			_ = os.WriteFile(accessStatePath(), raw, 0644)
		}
	}
}

func hasAccessCredit(userID int64) bool {
	accessMu.Lock()
	defer accessMu.Unlock()
	_, ok := accessCredits[userID]
	return ok
}

// canUseApproveAll: admins use the shared userbot; everyone else uses their
// own logged-in account (free for all).
func canUseApproveAll(userID int64) bool {
	if isAdmin(userID) {
		return true
	}
	return userLoggedIn(userID)
}

// requestAccessPending registers a pending request; returns false when one
// is already open for this user.
func requestAccessPending(userID int64, name string) bool {
	accessMu.Lock()
	defer accessMu.Unlock()
	if _, ok := accessPending[userID]; ok {
		return false
	}
	accessPending[userID] = struct{}{}
	if name != "" {
		accessNames[userID] = name
	}
	saveAccessStateLocked()
	return true
}

// resolveAccessRequest moves a pending request to accepted/declined.
func resolveAccessRequest(userID int64, approve bool) bool {
	accessMu.Lock()
	defer accessMu.Unlock()
	if _, ok := accessPending[userID]; !ok {
		return false
	}
	delete(accessPending, userID)
	if approve {
		accessCredits[userID] = struct{}{}
	}
	saveAccessStateLocked()
	return true
}

// consumeAccessCredit spends the user's one-time approval.
func consumeAccessCredit(userID int64) bool {
	accessMu.Lock()
	defer accessMu.Unlock()
	if _, ok := accessCredits[userID]; !ok {
		return false
	}
	delete(accessCredits, userID)
	saveAccessStateLocked()
	return true
}

// allAdminIDs lists every configured admin (env + Postgres/legacy file).
func allAdminIDs() []int64 {
	seen := make(map[int64]struct{})
	var ids []int64
	add := func(id int64) {
		if id == 0 {
			return
		}
		if _, dup := seen[id]; dup {
			return
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	for _, id := range readEnvAdminIDs() {
		add(id)
	}
	if pgEnabled {
		storeMutex.Lock()
		for id := range adminUsers {
			add(id)
		}
		storeMutex.Unlock()
	} else {
		for _, id := range readLegacyAdminIDs() {
			add(id)
		}
	}
	return ids
}

// accessGateText and accessGateMarkup form the login gate reply: users must
// connect their own Telegram account before approving.
func accessGateText() []styling.StyledTextOption {
	return []styling.StyledTextOption{
		styling.Bold("🔐 Login Required\n\nTo approve pending join requests, connect your own Telegram account first. Your session stays private and you can /logout anytime."),
	}
}

func accessGateMarkup() *tg.ReplyInlineMarkup {
	return &tg.ReplyInlineMarkup{Rows: []tg.KeyboardButtonRow{{
		Buttons: []tg.KeyboardButtonClass{
			&tg.KeyboardButtonCallback{Text: "🔐 Login", Data: []byte("user_login")},
		},
	}}}
}

// notifyAccessRequest DMs every admin the Accept / Decline notification for
// a new access request. Sent from the BOT.
func notifyAccessRequest(ctx context.Context, requesterID int64) int {
	accessMu.Lock()
	name := accessNames[requesterID]
	accessMu.Unlock()
	if name == "" {
		name = fmt.Sprintf("User %d", requesterID)
	}

	text := []styling.StyledTextOption{
		styling.Bold(fmt.Sprintf("🔐 New Access Request\n\n👤 User: %s\n🆔 ID: %d\n\nThey want one-time permission to approve pending join requests (/approveall).", name, requesterID)),
	}
	markup := &tg.ReplyInlineMarkup{Rows: []tg.KeyboardButtonRow{{
		Buttons: []tg.KeyboardButtonClass{
			&tg.KeyboardButtonCallback{Text: "✅ Accept", Data: []byte("access_yes:" + strconv.FormatInt(requesterID, 10))},
			&tg.KeyboardButtonCallback{Text: "❌ Decline", Data: []byte("access_no:" + strconv.FormatInt(requesterID, 10))},
		},
	}}}

	sent := 0
	sender := message.NewSender(botClient.API())
	for _, adminID := range allAdminIDs() {
		var peer tg.InputPeerClass
		trackMu.Lock()
		peer = userPeers[adminID]
		trackMu.Unlock()
		if peer == nil {
			continue
		}
		if _, err := sender.To(peer).Markup(markup).StyledText(ctx, text...); err == nil {
			sent++
		}
	}
	return sent
}

// accessRequesterName resolves the best-known display name for a user.
func accessRequesterName(e tg.Entities, userID int64) string {
	if u, found := e.Users[userID]; found {
		return strings.TrimSpace(u.FirstName + " " + u.LastName)
	}
	accessMu.Lock()
	defer accessMu.Unlock()
	return accessNames[userID]
}

// ---------------------------------------------------------------------------
// Per-user account login: any user connects their own Telegram account and
// approves pending join requests with it. No shared userbot required.
// ---------------------------------------------------------------------------

var (
	ucMu        sync.Mutex
	userClients = map[int64]*telegram.Client{}      // userID -> live client
	userCancels = map[int64]context.CancelFunc{}    // userID -> client cancel
	lfMu        sync.Mutex
	loginFlows  = map[int64]*userLoginFlow{}        // userID -> in-progress login
)

type userLoginFlow struct {
	Stage   string // phone | code | password
	Phone   string
	Hash    string
	Cancel  context.CancelFunc
	PhoneCh chan string
	CodeCh  chan string
	PassCh  chan string
}

func userSessionPath(userID int64) string {
	return filepath.Join("session", fmt.Sprintf("user_%d.session", userID))
}

func userLoggedIn(userID int64) bool {
	ucMu.Lock()
	defer ucMu.Unlock()
	_, ok := userClients[userID]
	return ok
}

// hasUserSession reports whether the user has a live client or a stored
// session file (so the UI keeps showing Logout across restarts).
func hasUserSession(userID int64) bool {
	if userLoggedIn(userID) {
		return true
	}
	_, err := os.Stat(userSessionPath(userID))
	return err == nil
}

func getUserClient(userID int64) *telegram.Client {
	ucMu.Lock()
	defer ucMu.Unlock()
	return userClients[userID]
}

func registerUserClient(userID int64, client *telegram.Client, cancel context.CancelFunc) {
	ucMu.Lock()
	userClients[userID] = client
	userCancels[userID] = cancel
	ucMu.Unlock()
	lfMu.Lock()
	delete(loginFlows, userID)
	lfMu.Unlock()
}

// replyUserPM sends a bold text DM from the BOT to a user.
func replyUserPM(userID int64, text string) {
	replyUserPMWithMarkup(userID, text, nil)
}

// replyUserPMWithMarkup sends a bold text DM from the BOT with optional inline buttons.
func replyUserPMWithMarkup(userID int64, text string, markup *tg.ReplyInlineMarkup) {
	trackMu.Lock()
	peer := userPeers[userID]
	trackMu.Unlock()
	if peer == nil {
		peer = &tg.InputPeerUser{UserID: userID}
	}
	req := message.NewSender(botClient.API()).To(peer)
	if markup != nil {
		_, _ = req.Markup(markup).StyledText(context.Background(), styling.Bold(text))
	} else {
		_, _ = req.StyledText(context.Background(), styling.Bold(text))
	}
}

// ---------------------------------------------------------------------------
// Running /approveall jobs (for the Stop button in PM and channels)
// ---------------------------------------------------------------------------

type approveJob struct {
	UserID int64
	ChatID int64
	cancel context.CancelFunc
}

var (
	approveJobsMu sync.Mutex
	approveJobs   = make(map[int64]*approveJob)
)

func registerApproveJob(userID, chatID int64, cancel context.CancelFunc) (*approveJob, bool) {
	approveJobsMu.Lock()
	defer approveJobsMu.Unlock()
	if _, busy := approveJobs[userID]; busy {
		return nil, false
	}
	job := &approveJob{UserID: userID, ChatID: chatID, cancel: cancel}
	approveJobs[userID] = job
	return job, true
}

func unregisterApproveJob(job *approveJob) {
	approveJobsMu.Lock()
	defer approveJobsMu.Unlock()
	if cur, ok := approveJobs[job.UserID]; ok && cur == job {
		delete(approveJobs, job.UserID)
	}
}

func stopApproveJob(userID int64) bool {
	approveJobsMu.Lock()
	job := approveJobs[userID]
	approveJobsMu.Unlock()
	if job == nil {
		return false
	}
	job.cancel()
	return true
}

func approveStopMarkup(ownerID int64) *tg.ReplyInlineMarkup {
	return &tg.ReplyInlineMarkup{
		Rows: []tg.KeyboardButtonRow{{
			Buttons: []tg.KeyboardButtonClass{
				&tg.KeyboardButtonCallback{
					Text: "⏹ Stop",
					Data: []byte(fmt.Sprintf("uapprstop:%d", ownerID)),
				},
			},
		}},
	}
}

// startChannelApproveAllAsync runs /approveall for a channel/group from the
// chat itself using the sender's own logged-in account. It posts a Stop button
// in the chat; only admins/owners of that chat may press it there.
func startChannelApproveAllAsync(senderID, chatID int64, channelTitle string, replyPeer tg.InputPeerClass) {
	bgCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	job, ok := registerApproveJob(senderID, chatID, cancel)
	if !ok {
		cancel()
		_, _ = message.NewSender(botClient.API()).To(replyPeer).StyledText(context.Background(),
			styling.Bold("⏳ An /approveall is already running for your account. Tap Stop on the earlier message first."))
		return
	}
	go func() {
		defer func() {
			unregisterApproveJob(job)
			cancel()
		}()
		botSender := message.NewSender(botClient.API())
		resCtx := func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 30*time.Second)
		}

		client := ensureUserClient(senderID)
		if client == nil {
			rctx, rcancel := resCtx()
			defer rcancel()
			_, _ = botSender.To(replyPeer).Markup(accessGateMarkup()).StyledText(rctx, accessGateText()...)
			return
		}
		_, _ = botSender.To(replyPeer).Markup(approveStopMarkup(senderID)).StyledText(bgCtx,
			styling.Bold("⏳ Approving all pending join requests... Tap ⏹ Stop to cancel."))
		approved, failed, aerr := runApproveAllOwnAccount(bgCtx, client.API(), chatID, channelTitle, func(total, failedCount, round int) {
			log.Printf("approveall chat=%d round=%d approved=%d failed=%d", chatID, round, total, failedCount)
		})
		stopped := bgCtx.Err() != nil
		rctx, rcancel := resCtx()
		defer rcancel()
		if aerr != nil {
			_, _ = botSender.To(replyPeer).StyledText(rctx, styling.Bold("❌ "+aerr.Error()))
			return
		}
		if stopped {
			_, _ = botSender.To(replyPeer).StyledText(rctx, styling.Bold(fmt.Sprintf("⏹ Stopped. Approved %d pending request(s) so far (%d failed).", approved, failed)))
			return
		}
		if approved == 0 && failed == 0 {
			_, _ = botSender.To(replyPeer).StyledText(rctx, styling.Bold("✅ No pending join requests were found."))
			return
		}
		_, _ = botSender.To(replyPeer).StyledText(rctx, styling.Bold(fmt.Sprintf("✅ Done. Approved %d pending request(s) (%d failed).", approved, failed)))
	}()
}

// callbackPresserIsAdmin verifies (via the bot's own session) that presserID is
// an admin/owner of the given channel.
func callbackPresserIsAdmin(ctx context.Context, ch *tg.Channel, presserID int64, e tg.Entities) bool {
	user, found := e.Users[presserID]
	if !found {
		return false
	}
	res, err := botClient.API().ChannelsGetParticipant(ctx, &tg.ChannelsGetParticipantRequest{
		Channel:     &tg.InputChannel{ChannelID: ch.ID, AccessHash: ch.AccessHash},
		Participant: &tg.InputPeerUser{UserID: user.ID, AccessHash: user.AccessHash},
	})
	if err != nil || res == nil || res.Participant == nil {
		return false
	}
	switch res.Participant.(type) {
	case *tg.ChannelParticipantAdmin, *tg.ChannelParticipantCreator:
		return true
	}
	return false
}

// startUserLogin begins the interactive login for a user via bot PM.
func startUserLogin(userID int64) {
	if userLoggedIn(userID) {
		replyUserPM(userID, "✅ Your account is already logged in. Run /approveall to approve pending join requests.")
		return
	}
	lfMu.Lock()
	if _, busy := loginFlows[userID]; busy {
		lfMu.Unlock()
		replyUserPM(userID, "⏳ A login is already in progress - send the value I asked for, or send /logout to abort.")
		return
	}
	lfMu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	flow := &userLoginFlow{
		Stage:   "phone",
		Cancel:  cancel,
		PhoneCh: make(chan string, 1),
		CodeCh:  make(chan string, 1),
		PassCh:  make(chan string, 1),
	}
	lfMu.Lock()
	loginFlows[userID] = flow
	lfMu.Unlock()

	go runUserLogin(userID, flow, ctx, cancel)
}

// runUserLogin drives the Telegram auth flow for one user. The client stays
// connected in the background after success; prompts/inputs travel through
// the bot PM via the flow channels.
func runUserLogin(userID int64, flow *userLoginFlow, ctx context.Context, cancel context.CancelFunc) {
	defer func() {
		cancel()
		lfMu.Lock()
		if cur, ok := loginFlows[userID]; ok && cur == flow {
			delete(loginFlows, userID)
		}
		lfMu.Unlock()
	}()

	client := telegram.NewClient(apiIDValue, apiHashValue, telegram.Options{
		SessionStorage: &session.FileStorage{Path: userSessionPath(userID)},
	})
	if err := client.Run(ctx, func(rc context.Context) error {
		api := client.API()

		// A persisted session may already be authorized (reconnect).
		if st, err := client.Auth().Status(rc); err == nil && st.Authorized {
			registerUserClient(userID, client, cancel)
			replyUserPM(userID, "✅ Logged in successfully!\n\nNow send /approveall here in this private chat — I will list every channel and group where your account is admin. Pick one and I will approve all pending join requests with your account.")
			<-rc.Done()
			return rc.Err()
		}

		// Stage 1: phone number.
		replyUserPM(userID, "🔐 Login\n\nPlease Enter your number (Without + and Without Space like 91xxxxxxxxxx) where 91 is country code and xxxxxxxxxx is number.\n\nSend /logout to abort.")
		select {
		case flow.Phone = <-flow.PhoneCh:
		case <-time.After(10 * time.Minute):
			replyUserPM(userID, "⏰ Login timed out. Send /login to try again.")
			return nil
		case <-rc.Done():
			return rc.Err()
		}

		sent, err := api.AuthSendCode(rc, &tg.AuthSendCodeRequest{
			PhoneNumber: flow.Phone,
			APIID:       apiIDValue,
			APIHash:     apiHashValue,
			Settings:    tg.CodeSettings{},
		})
		if err != nil {
			replyUserPM(userID, "❌ Login failed: "+err.Error()+"\n\nSend /login to try again.")
			return nil
		}
		sc, ok := sent.(*tg.AuthSentCode)
		if !ok || sc.PhoneCodeHash == "" {
			replyUserPM(userID, "❌ Login failed: unexpected code response. Send /login to try again.")
			return nil
		}
		flow.Hash = sc.PhoneCodeHash

		// Stage 2: login code.
		flow.Stage = "code"
		replyUserPM(userID, "🔑 Code sent to your Telegram (check the official Telegram service message).\n\nSend the code here - spaces between digits are fine.")
		var code string
		select {
		case code = <-flow.CodeCh:
		case <-time.After(15 * time.Minute):
			replyUserPM(userID, "⏰ Login timed out. Send /login to try again.")
			return nil
		case <-rc.Done():
			return rc.Err()
		}

		_, err = api.AuthSignIn(rc, &tg.AuthSignInRequest{
			PhoneNumber:   flow.Phone,
			PhoneCodeHash: flow.Hash,
			PhoneCode:     code,
		})
		if err != nil && strings.Contains(err.Error(), "SESSION_PASSWORD_NEEDED") {
			// Stage 3: two-step verification password.
			flow.Stage = "password"
			replyUserPM(userID, "🔒 Two-step verification is enabled. Please send your password.")
			var pass string
			select {
			case pass = <-flow.PassCh:
			case <-time.After(10 * time.Minute):
				replyUserPM(userID, "⏰ Login timed out. Send /login to try again.")
				return nil
			case <-rc.Done():
				return rc.Err()
			}
			p, perr := api.AccountGetPassword(rc)
			if perr != nil {
				replyUserPM(userID, "❌ Login failed: "+perr.Error()+"\n\nSend /login to try again.")
				return nil
			}
			hash, herr := auth.PasswordHash([]byte(pass), p.SRPID, p.SRPB, p.SecureRandom, p.CurrentAlgo)
			if herr != nil {
				replyUserPM(userID, "❌ Login failed: "+herr.Error()+"\n\nSend /login to try again.")
				return nil
			}
			_, err = api.AuthCheckPassword(rc, hash)
		}
		if err != nil {
			replyUserPM(userID, "❌ Login failed: "+err.Error()+"\n\nSend /login to try again.")
			return nil
		}

		st, serr := client.Auth().Status(rc)
		if serr != nil || !st.Authorized {
			replyUserPM(userID, "❌ Login could not be confirmed. Send /login to try again.")
			return nil
		}
		registerUserClient(userID, client, cancel)
		replyUserPM(userID, "✅ Logged in successfully!\n\nNow send /approveall here in this private chat — I will list every channel and group where your account is admin. Pick one and I will approve all pending join requests with your account.")
		<-rc.Done()
		return rc.Err()
	}); err != nil && ctx.Err() == nil {
		log.Printf("user login for %d ended: %v", userID, err)
	}
}

// handleUserLoginInput routes a PM message into an in-progress login flow.
// Returns true when the message was consumed.
func handleUserLoginInput(userID int64, text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "/logout" || trimmed == "/cancel" {
		abortUserLogin(userID)
		replyUserPM(userID, "🚫 Login aborted. Send /login to try again.")
		return true
	}
	lfMu.Lock()
	flow := loginFlows[userID]
	lfMu.Unlock()
	if flow == nil {
		return false
	}

	send := func(ch chan string, v string) {
		select {
		case ch <- v:
		default:
		}
	}

	switch flow.Stage {
	case "phone":
		phone := strings.Map(func(r rune) rune {
			if r >= '0' && r <= '9' {
				return r
			}
			return -1
		}, strings.TrimSpace(text))
		if phone == "" {
			replyUserPM(userID, "⚠️ Please send your phone number as digits only, like 91xxxxxxxxxx.")
			return true
		}
		send(flow.PhoneCh, phone)
		return true
	case "code":
		code := strings.ReplaceAll(strings.TrimSpace(text), " ", "")
		if code == "" {
			return true
		}
		send(flow.CodeCh, code)
		return true
	case "password":
		pass := strings.TrimSpace(text)
		if pass == "" {
			return true
		}
		send(flow.PassCh, pass)
		return true
	}
	return true
}

// abortUserLogin cancels an in-progress login flow (without deleting any
// previously stored session).
func abortUserLogin(userID int64) bool {
	lfMu.Lock()
	flow := loginFlows[userID]
	if flow != nil {
		delete(loginFlows, userID)
	}
	lfMu.Unlock()
	if flow != nil && flow.Cancel != nil {
		flow.Cancel()
		return true
	}
	return false
}

// logoutUser disconnects and deletes the user's stored session.
func logoutUser(userID int64) bool {
	abortUserLogin(userID)
	ucMu.Lock()
	cancel := userCancels[userID]
	delete(userClients, userID)
	delete(userCancels, userID)
	ucMu.Unlock()
	if cancel != nil {
		cancel()
		_ = os.Remove(userSessionPath(userID))
		return true
	}
	if _, err := os.Stat(userSessionPath(userID)); err == nil {
		_ = os.Remove(userSessionPath(userID))
		return true
	}
	return false
}

// ensureUserClient reconnects a previously logged-in user from their stored
// session (e.g. after a redeploy). Returns nil when no session exists.
func ensureUserClient(userID int64) *telegram.Client {
	if c := getUserClient(userID); c != nil {
		return c
	}
	if _, err := os.Stat(userSessionPath(userID)); err != nil {
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	client := telegram.NewClient(apiIDValue, apiHashValue, telegram.Options{
		SessionStorage: &session.FileStorage{Path: userSessionPath(userID)},
	})

	connected := make(chan bool, 1)
	go func() {
		err := client.Run(ctx, func(rc context.Context) error {
			if st, serr := client.Auth().Status(rc); serr == nil && st.Authorized {
				connected <- true
				<-rc.Done()
				return rc.Err()
			}
			connected <- false
			return nil
		})
		if err != nil && ctx.Err() == nil {
			log.Printf("user client for %d ended: %v", userID, err)
		}
	}()

	select {
	case ok := <-connected:
		if ok {
			registerUserClient(userID, client, cancel)
			return client
		}
		cancel()
		return nil
	case <-time.After(30 * time.Second):
		cancel()
		return nil
	}
}

// userLookupChannel resolves a channel peer with the given user session
// (access hashes are session-specific). Scans the user's dialogs.
func userLookupChannel(ctx context.Context, api *tg.Client, id int64) tg.InputPeerClass {
	var offset tg.InputPeerClass = &tg.InputPeerEmpty{}
	for page := 0; page < 20; page++ {
		result, err := api.MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
			OffsetPeer: offset,
			Limit:      100,
		})
		if err != nil {
			return nil
		}
		dialogs, ok := result.(*tg.MessagesDialogs)
		if !ok {
			return nil
		}
		for _, ch := range dialogs.Chats {
			if c, ok := ch.(*tg.Channel); ok && c.ID == id && !c.Min {
				return &tg.InputPeerChannel{ChannelID: c.ID, AccessHash: c.AccessHash}
			}
			if c, ok := ch.(*tg.Chat); ok && c.ID == -id && !c.Left && !c.Deactivated {
				return &tg.InputPeerChat{ChatID: c.ID}
			}
		}
		var next tg.InputPeerClass
		for _, d := range dialogs.Dialogs {
			dlg, ok := d.(*tg.Dialog)
			if !ok {
				continue
			}
			if p, ok := dlg.Peer.(*tg.PeerChannel); ok {
				for _, c := range dialogs.Chats {
					if cc, ok := c.(*tg.Channel); ok && cc.ID == p.ChannelID {
						next = &tg.InputPeerChannel{ChannelID: cc.ID, AccessHash: cc.AccessHash}
					}
				}
			}
		}
		if next == nil {
			return nil
		}
		offset = next
	}
	return nil
}

// runApproveAllOwnAccount approves every pending join request in a channel/group
// using the requester's OWN logged-in Telegram account. The account stays in the
// chat (it never leaves). Only chats where this bot is an admin are allowed.
// It keeps fetching and approving in rounds until no pending requests remain.
func runApproveAllOwnAccount(ctx context.Context, api *tg.Client, channelID int64, channelTitle string, progress func(approved, failed, round int)) (int, int, error) {
	peer := userLookupChannel(ctx, api, channelID)
	if peer == nil {
		return 0, 0, fmt.Errorf("your account cannot see this chat anymore. Re-send /approveall to refresh the list")
	}
	if !botIsAdminInPeer(ctx, api, peer) {
		return 0, 0, fmt.Errorf("the bot is not an admin in this chat, so /approveall is disabled here. Add the bot as an admin first")
	}
	if channelTitle == "" {
		channelTitle = "the chat"
	}

	totalApproved, totalFailed := 0, 0
	for round := 1; round <= 100; round++ {
		if ctx.Err() != nil {
			break
		}
		imps, hs, nm, err := fetchPendingJoinRequestersWith(ctx, api, peer)
		if err != nil {
			if round == 1 && ctx.Err() == nil {
				return 0, 0, fmt.Errorf("list join requests: %w\nYour account needs admin rights in this chat", err)
			}
			break
		}
		if len(imps) == 0 {
			break
		}
		a, f := approveJoinersWith(ctx, api, peer, imps, hs, nm, channelTitle)
		totalApproved += a
		totalFailed += f
		if progress != nil {
			progress(totalApproved, totalFailed, round)
		}
		if a == 0 || ctx.Err() != nil {
			break
		}
	}

	// Announce completion (or cancellation) inside the channel/group.
	if totalApproved > 0 || ctx.Err() != nil {
		var notice string
		if ctx.Err() != nil {
			notice = fmt.Sprintf("⏹ Approval stopped by admin.\n\nApproved so far: %d\nFailed: %d", totalApproved, totalFailed)
		} else {
			notice = fmt.Sprintf("✅ Pending join requests approved.\n\nApproved: %d\nFailed: %d", totalApproved, totalFailed)
		}
		noticeCtx, noticeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer noticeCancel()
		if _, err := message.NewSender(api).To(peer).StyledText(noticeCtx, styling.Bold(notice)); err != nil {
			log.Printf("approveall: channel notice failed in %d: %v", channelID, err)
		}
	}
	return totalApproved, totalFailed, nil
}

// resolveBotUser resolves this bot's own user object through the given client.
func resolveBotUser(ctx context.Context, api *tg.Client) *tg.User {
	name := strings.TrimPrefix(strings.TrimSpace(botUsername), "@")
	if name == "" {
		return nil
	}
	res, err := api.ContactsResolveUsername(ctx, name)
	if err != nil {
		return nil
	}
	for _, u := range res.Users {
		if uu, ok := u.(*tg.User); ok && strings.EqualFold(uu.Username, name) {
			return uu
		}
	}
	return nil
}

// botIsAdminInPeer reports whether this bot is an admin (or owner) of the chat.
func botIsAdminInPeer(ctx context.Context, api *tg.Client, peer tg.InputPeerClass) bool {
	bot := resolveBotUser(ctx, api)
	if bot == nil {
		return false
	}
	return botIsAdminInPeerWithBot(ctx, api, peer, bot)
}

func botIsAdminInPeerWithBot(ctx context.Context, api *tg.Client, peer tg.InputPeerClass, bot *tg.User) bool {
	switch p := peer.(type) {
	case *tg.InputPeerChannel:
		res, err := api.ChannelsGetParticipant(ctx, &tg.ChannelsGetParticipantRequest{
			Channel:     &tg.InputChannel{ChannelID: p.ChannelID, AccessHash: p.AccessHash},
			Participant: &tg.InputPeerUser{UserID: bot.ID, AccessHash: bot.AccessHash},
		})
		if err != nil || res == nil || res.Participant == nil {
			return false
		}
		switch res.Participant.(type) {
		case *tg.ChannelParticipantAdmin, *tg.ChannelParticipantCreator:
			return true
		}
		return false
	case *tg.InputPeerChat:
		return isBasicGroupBotAdmin(ctx, api, p.ChatID, bot.ID)
	}
	return false
}

func isBasicGroupBotAdmin(ctx context.Context, api *tg.Client, chatID, botID int64) bool {
	full, err := api.MessagesGetFullChat(ctx, chatID)
	if err != nil {
		return false
	}
	cf, ok := full.FullChat.(*tg.ChatFull)
	if !ok {
		return false
	}
	parts, ok := cf.Participants.(*tg.ChatParticipants)
	if !ok {
		return false
	}
	for _, p := range parts.Participants {
		switch v := p.(type) {
		case *tg.ChatParticipantCreator:
			if v.UserID == botID {
				return true
			}
		case *tg.ChatParticipantAdmin:
			if v.UserID == botID {
				return true
			}
		}
	}
	return false
}

// userAdminChat is one channel/supergroup/basic group where the logged-in
// account is an admin. ID matches userLookupChannel: positive for channels,
// negative for basic groups.
type userAdminChat struct {
	ID        int64
	Title     string
	IsChannel bool
	Creator   bool
}

func hasAnyAdminRight(r tg.ChatAdminRights) bool {
	return r.ChangeInfo || r.PostMessages || r.EditMessages || r.DeleteMessages ||
		r.BanUsers || r.InviteUsers || r.PinMessages || r.AddAdmins || r.Anonymous ||
		r.Other || r.ManageCall
}

// isBasicGroupAdmin checks whether selfID is an admin/creator of a basic group.
func isBasicGroupAdmin(ctx context.Context, api *tg.Client, chatID, selfID int64) bool {
	full, err := api.MessagesGetFullChat(ctx, chatID)
	if err != nil {
		return false
	}
	chatFull, ok := full.FullChat.(*tg.ChatFull)
	if !ok {
		return false
	}
	parts, ok := chatFull.Participants.(*tg.ChatParticipants)
	if !ok {
		return false
	}
	for _, p := range parts.Participants {
		switch v := p.(type) {
		case *tg.ChatParticipantCreator:
			if v.UserID == selfID {
				return true
			}
		case *tg.ChatParticipantAdmin:
			if v.UserID == selfID {
				return true
			}
		}
	}
	return false
}

// listUserAdminChats scans the logged-in account's dialogs and returns every
// channel/supergroup/group where BOTH that account and this bot are admins.
func listUserAdminChats(ctx context.Context, api *tg.Client, selfID int64) []userAdminChat {
	var out []userAdminChat
	seen := map[int64]struct{}{}
	bot := resolveBotUser(ctx, api)
	if bot == nil {
		log.Printf("listUserAdminChats: could not resolve bot @%s", botUsername)
		return out
	}
	var offset tg.InputPeerClass = &tg.InputPeerEmpty{}

	for page := 0; page < 5; page++ {
		res, err := api.MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
			OffsetPeer: offset,
			Limit:      100,
		})
		if err != nil {
			log.Printf("listUserAdminChats: getDialogs failed: %v", err)
			break
		}
		dialogs, ok := res.(*tg.MessagesDialogs)
		if !ok || len(dialogs.Dialogs) == 0 {
			break
		}
		for _, ch := range dialogs.Chats {
			switch c := ch.(type) {
			case *tg.Channel:
				if c.Min || c.Left {
					continue
				}
				if !c.Creator && !hasAnyAdminRight(c.AdminRights) {
					continue
				}
				if _, dup := seen[c.ID]; dup {
					continue
				}
				// The bot must also be an admin in this chat.
				if !botIsAdminInPeerWithBot(ctx, api, &tg.InputPeerChannel{ChannelID: c.ID, AccessHash: c.AccessHash}, bot) {
					continue
				}
				seen[c.ID] = struct{}{}
				out = append(out, userAdminChat{ID: c.ID, Title: c.Title, IsChannel: true, Creator: c.Creator})
			case *tg.Chat:
				if c.Left || c.Deactivated {
					continue
				}
				key := -c.ID
				if _, dup := seen[key]; dup {
					continue
				}
				if isBasicGroupAdmin(ctx, api, c.ID, selfID) && isBasicGroupBotAdmin(ctx, api, c.ID, bot.ID) {
					seen[key] = struct{}{}
					out = append(out, userAdminChat{ID: key, Title: c.Title})
				}
			}
		}
		// Next page offset = peer of the last dialog returned.
		var next tg.InputPeerClass
		last, ok := dialogs.Dialogs[len(dialogs.Dialogs)-1].(*tg.Dialog)
		if !ok {
			break
		}
		switch p := last.Peer.(type) {
		case *tg.PeerChannel:
			for _, ch := range dialogs.Chats {
				if cc, ok := ch.(*tg.Channel); ok && cc.ID == p.ChannelID {
					next = &tg.InputPeerChannel{ChannelID: cc.ID, AccessHash: cc.AccessHash}
				}
			}
		case *tg.PeerChat:
			next = &tg.InputPeerChat{ChatID: p.ChatID}
		case *tg.PeerUser:
			for _, u := range dialogs.Users {
				if uu, ok := u.(*tg.User); ok && uu.ID == p.UserID {
					next = &tg.InputPeerUser{UserID: uu.ID, AccessHash: uu.AccessHash}
				}
			}
		}
		if next == nil || len(dialogs.Dialogs) < 100 {
			break
		}
		offset = next
	}
	sort.Slice(out, func(i, j int) bool {
		return strings.ToLower(out[i].Title) < strings.ToLower(out[j].Title)
	})
	return out
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	if max <= 1 {
		return string(r[:max])
	}
	return string(r[:max-1]) + "…"
}

// userAdminChatsMarkup renders the inline keyboard of admin chats for /approveall.
func userAdminChatsMarkup(chats []userAdminChat) *tg.ReplyInlineMarkup {
	m := &tg.ReplyInlineMarkup{}
	const maxChats = 40
	var row []tg.KeyboardButtonClass
	for i, c := range chats {
		if i >= maxChats {
			break
		}
		icon := "👥 "
		if c.IsChannel {
			icon = "📢 "
		}
		label := truncateRunes(icon+c.Title, 34)
		if c.Creator {
			label += " 👑"
		}
		row = append(row, &tg.KeyboardButtonCallback{
			Text: label,
			Data: []byte(fmt.Sprintf("uappr:%d", c.ID)),
		})
		if len(row) == 2 {
			m.Rows = append(m.Rows, tg.KeyboardButtonRow{Buttons: row})
			row = nil
		}
	}
	if len(row) > 0 {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{Buttons: row})
	}
	return m
}

// isUserInForceChannel checks live whether the user is currently a member of
// the force-join channel (CHANNEL_ID).
func isUserInForceChannel(ctx context.Context, userID int64) bool {
	if channelIDEnv == 0 || botClient == nil {
		return false
	}
	bgCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	c := findChannelFor(bgCtx, botClient.API())
	if c == nil {
		return false
	}

	participant := &tg.InputPeerUser{UserID: userID}
	if p := lookupUserPeer(userID); p != nil {
		if pu, ok := p.(*tg.InputPeerUser); ok {
			participant = pu
		}
	}

	_, err := botClient.API().ChannelsGetParticipant(bgCtx, &tg.ChannelsGetParticipantRequest{
		Channel: &tg.InputChannel{
			ChannelID:  c.ID,
			AccessHash: c.AccessHash,
		},
		Participant: participant,
	})
	return err == nil
}

// resolveVerified returns true only when the user is actually allowed to use
// the bot: previously verified, or currently a member of the force-join
// channel (checked live on every /start). Force join therefore always shows
// until the user has joined the channel.
func resolveVerified(ctx context.Context, userID int64) bool {
	if isVerifiedMember(userID) {
		return true
	}
	if isUserInForceChannel(ctx, userID) {
		markUserVerified(userID)
		return true
	}
	return false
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

	if pgEnabled {
		// Persist first so a failure is visible, then cache in memory.
		pgMarkVerified(userID)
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

// per-user login: shared app credentials (set in main)
var (
	apiIDValue  int
	apiHashValue string
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("Note: No .env file found or failed to load. Using environment variables.")
	}

	apiIDStr := os.Getenv("API_ID")
	apiHash := os.Getenv("API_HASH")
	botToken := os.Getenv("BOT_TOKEN")
	channelUsername = os.Getenv("CHANNEL_USERNAME")
	loadAccessState()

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
	apiIDValue = apiID
	apiHashValue = apiHash
	if err != nil {
		log.Fatalf("Invalid API_ID: %v", err)
	}

	dispatcher := tg.NewUpdateDispatcher()

	// Storage: self-hosted PostgreSQL when DATABASE_URL is configured,
	// otherwise legacy data/ files with the optional GitHub backup.
	if initPGStore() {
		loadPGStore(context.Background())
		log.Println("Storage backend: PostgreSQL")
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

	botWaiter := floodwait.NewSimpleWaiter().WithMaxRetries(5)

	botClient = telegram.NewClient(apiID, apiHash, telegram.Options{
		SessionStorage: &session.FileStorage{
			Path: sessionFile,
		},
		UpdateHandler: dispatcher,
		Middlewares: []telegram.Middleware{
			botWaiter,
		},
	})
	
	dispatcher.OnNewMessage(func(ctx context.Context, e tg.Entities, update *tg.UpdateNewMessage) error {
		msg, ok := update.Message.(*tg.Message)
		if !ok {
			return nil
		}
		if msg.Out {
			bumpOutgoing()
			return nil
		}
		bumpIncoming()

		var peerUserID int64
		if peer, ok := msg.PeerID.(*tg.PeerUser); ok {
			peerUserID = peer.UserID
		}

		trackChat(e, msg.PeerID)

		trackUserPeer(e, peerUserID)

		// Feed per-user account login flow (phone / code / password).
		if _, isPriv := msg.PeerID.(*tg.PeerUser); isPriv {
			if handleUserLoginInput(peerUserID, msg.Message) {
				return nil
			}
		}

		if strings.HasPrefix(msg.Message, "/login") {
			if _, isPriv := msg.PeerID.(*tg.PeerUser); isPriv {
				startUserLogin(peerUserID)
			}
			return nil
		}
		if strings.HasPrefix(msg.Message, "/logout") {
			if _, isPriv := msg.PeerID.(*tg.PeerUser); isPriv {
				if logoutUser(peerUserID) {
					replyUserPM(peerUserID, "🔓 Logged out. Your session was disconnected and deleted.")
				} else {
					replyUserPM(peerUserID, "You are not logged in.")
				}
			}
			return nil
		}

		// Feed admin broadcast draft composition (per-admin state machine).
		if broadcastDraftInput(ctx, e, peerUserID, msg) {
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

			// Show the /start screen (force-join gate or main menu).
			verified := resolveVerified(ctx, peerUserID)
			text, markup := startScreen(ctx, peerUserID, firstName, verified)

			_, err := sender.Answer(e, update).Markup(markup).StyledText(ctx, text...)
			return err

		} else if isApproveAllCmd(msg.Message) {
			sender := message.NewSender(botClient.API())

			var cmdSenderID int64
			if fu, ok := msg.FromID.(*tg.PeerUser); ok {
				cmdSenderID = fu.UserID
			}
			if cmdSenderID == 0 {
				cmdSenderID = peerUserID
			}

			if _, isPrivate := msg.PeerID.(*tg.PeerUser); isPrivate {
				// Every user must log in with their own Telegram account. The
				// session stays private to their chat; /approveall lists the
				// chats where their own account is admin.
				client := ensureUserClient(peerUserID)
				if client == nil {
					_, _ = sender.Answer(e, update).Markup(accessGateMarkup()).StyledText(ctx, accessGateText()...)
					return nil
				}
				chats := listUserAdminChats(ctx, client.API(), peerUserID)
				if len(chats) == 0 {
					text := []styling.StyledTextOption{
						styling.Bold(fmt.Sprintf("❌ No channels or groups found where both your Telegram account and @%s are admins.\n\nAdd @%s as an admin (with 'Invite Users' permission) in the channel/group, make sure your own account is an admin there too, then send /approveall again.", strings.TrimPrefix(botUsername, "@"), strings.TrimPrefix(botUsername, "@"))),
					}
					_, _ = sender.Answer(e, update).StyledText(ctx, text...)
					return nil
				}
				text := []styling.StyledTextOption{
					styling.Bold(fmt.Sprintf("📋 Select a channel or group below where both your account and @%s are admins.\n\nI will keep approving pending requests until none are left. Your account stays in the chat (it will not leave), and a confirmation is posted in the chat when done.", strings.TrimPrefix(botUsername, "@"))),
				}
				_, err := sender.Answer(e, update).Markup(userAdminChatsMarkup(chats)).StyledText(ctx, text...)
				return err
			}

			// /approveall sent inside a group/channel: use the sender's own
			// logged-in account for that chat.
			p, ok := msg.PeerID.(*tg.PeerChannel)
			if !ok {
				text := []styling.StyledTextOption{
					styling.Bold(t(peerUserID, "only_channel")),
				}
				_, err := sender.Answer(e, update).StyledText(ctx, text...)
				return err
			}
			channelTitle := ""
			var replyPeer tg.InputPeerClass = &tg.InputPeerChannel{ChannelID: p.ChannelID}
			if ch, found := e.Channels[p.ChannelID]; found {
				channelTitle = ch.Title
				replyPeer = ch.AsInputPeer()
			}
			startChannelApproveAllAsync(cmdSenderID, p.ChannelID, channelTitle, replyPeer)
			return nil

		} else if strings.HasPrefix(msg.Message, "/help") {
			sender := message.NewSender(botClient.API())
			text := []styling.StyledTextOption{
				styling.Bold(t(peerUserID, "help_menu")),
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
						Text: "🌐 Language",
						Data: []byte("language"),
					},
					&tg.KeyboardButtonCallback{
						Text: "🏠 Main Menu",
						Data: []byte("got_it"),
					},
				},
			})
			_, err := sender.Answer(e, update).Markup(markup).StyledText(ctx, text...)
			return err

		} else if strings.HasPrefix(msg.Message, "/id") {
			sender := message.NewSender(botClient.API())
			arg := strings.TrimSpace(strings.TrimPrefix(msg.Message, "/id"))
			arg = strings.TrimSpace(strings.TrimPrefix(arg, "@"))

			sendID := func(line string) error {
				text := []styling.StyledTextOption{
					styling.Bold(line),
				}
				_, err := sender.Answer(e, update).StyledText(ctx, text...)
				return err
			}

			// Reply to a message -> extract the replied user's ID.
			if arg == "" {
				if rt, ok := msg.ReplyTo.(*tg.MessageReplyHeader); ok {
					targetID := int64(0)
					if rt.ReplyToPeerID != nil {
						if pu, ok := rt.ReplyToPeerID.(*tg.PeerUser); ok {
							targetID = pu.UserID
						}
					} else if pc, ok := msg.PeerID.(*tg.PeerChannel); ok {
						var ch tg.InputChannelClass
						if c, found := e.Channels[pc.ChannelID]; found {
							ch = &tg.InputChannel{ChannelID: pc.ChannelID, AccessHash: c.AccessHash}
						} else {
							ch = &tg.InputChannel{ChannelID: pc.ChannelID}
						}
						if res, err := botClient.API().ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{
							Channel: ch,
							ID:      []tg.InputMessageClass{&tg.InputMessageID{ID: rt.ReplyToMsgID}},
						}); err == nil {
							if cm, ok := res.(*tg.MessagesChannelMessages); ok {
								for _, m := range cm.Messages {
									if mm, ok := m.(*tg.Message); ok && mm.FromID != nil {
										if pu, ok := mm.FromID.(*tg.PeerUser); ok {
											targetID = pu.UserID
										}
									}
								}
							}
						}
					} else {
						if res, err := botClient.API().MessagesGetMessages(ctx, []tg.InputMessageClass{&tg.InputMessageID{ID: rt.ReplyToMsgID}}); err == nil {
							if mm2, ok := res.(*tg.MessagesMessages); ok {
								for _, m := range mm2.Messages {
									if mm, ok := m.(*tg.Message); ok && mm.FromID != nil {
										if pu, ok := mm.FromID.(*tg.PeerUser); ok {
											targetID = pu.UserID
										}
									}
								}
							}
						}
					}
					if targetID != 0 {
						return sendID(fmt.Sprintf("🆔 User ID: %d", targetID))
					}
					return sendID("❌ Could not extract the ID from that reply.")
				}
				return sendID(fmt.Sprintf("🆔 Your ID: %d", peerUserID))
			}

			// /id @username -> resolve.
			res, err := botClient.API().ContactsResolveUsername(ctx, arg)
			if err != nil {
				return sendID("❌ Could not resolve that username.")
			}
			for _, u := range res.Users {
				if us, ok := u.(*tg.User); ok {
					return sendID(fmt.Sprintf("🆔 @%s: %d", us.Username, us.ID))
				}
			}
			for _, c := range res.Chats {
				if ch, ok := c.(*tg.Channel); ok {
					return sendID(fmt.Sprintf("🆔 @%s: %d", ch.Username, ch.ID))
				}
			}
			return sendID("❌ Could not extract the ID.")

		} else if strings.HasPrefix(msg.Message, "/stats") {
			// Public: anyone can check bot statistics.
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
		if !ok {
			return nil
		}
		if msg.Out {
			bumpOutgoing()
			return nil
		}
		bumpIncoming()

		trackChat(e, msg.PeerID)

		if !isApproveAllCmd(msg.Message) {
			return nil
		}

		if pcLog, okLog := msg.PeerID.(*tg.PeerChannel); okLog {
			log.Printf("/approveall received in channel %d", pcLog.ChannelID)
		}

		p, ok := msg.PeerID.(*tg.PeerChannel)
		if !ok {
			return nil
		}
		var channelTitle string
		var replyPeer tg.InputPeerClass = &tg.InputPeerChannel{ChannelID: p.ChannelID}
		if ch, found := e.Channels[p.ChannelID]; found {
			channelTitle = ch.Title
			replyPeer = ch.AsInputPeer()
		}

		var senderID int64
		if fu, ok := msg.FromID.(*tg.PeerUser); ok {
			senderID = fu.UserID
		}

		// /approveall in a channel/group runs asynchronously with a Stop button
		// posted in the chat (only admins of the chat can stop it there).
		startChannelApproveAllAsync(senderID, p.ChannelID, channelTitle, replyPeer)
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
		// Remember the requester's bot-session peer so /approveall can DM
		// them from the bot later.
		trackUserPeer(e, update.UserID)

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
		if userPeer := user.AsInputPeer(); botUsername != "" {
			var channelTitle string
			if p, ok := update.Peer.(*tg.PeerChannel); ok {
				if ch, found := e.Channels[p.ChannelID]; found {
					channelTitle = ch.Title
				}
			}
			sendAcceptanceDM(botClient.API(), userPeer, update.UserID, user.FirstName, channelTitle)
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

		} else if data == "help_menu" {
			text = []styling.StyledTextOption{
				styling.Bold(t(update.UserID, "help_menu")),
			}
			markup = &tg.ReplyInlineMarkup{
				Rows: []tg.KeyboardButtonRow{
					{
						Buttons: []tg.KeyboardButtonClass{
							&tg.KeyboardButtonCallback{
								Text: "🌐 Language",
								Data: []byte("language"),
							},
							&tg.KeyboardButtonCallback{
								Text: "🏠 Main Menu",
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
			verified := resolveVerified(ctx, update.UserID)
			text, markup = startScreen(ctx, update.UserID, firstName, verified)

		} else if data == "language" {
			text = []styling.StyledTextOption{
				styling.Bold(t(update.UserID, "choose_language")),
			}
			markup = languageMarkup()

		} else if strings.HasPrefix(data, "setlang:") {
			code := strings.TrimPrefix(data, "setlang:")
			setUserLang(update.UserID, code)
			var firstName string
			if user, found := e.Users[update.UserID]; found {
				firstName = user.FirstName
			}
			text, markup = startScreen(ctx, update.UserID, firstName, resolveVerified(ctx, update.UserID))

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
			text, markup = startScreen(ctx, update.UserID, firstName, resolveVerified(ctx, update.UserID))

		} else if data == "user_login" {
			startUserLogin(update.UserID)
			text = []styling.StyledTextOption{
				styling.Bold("🔐 Starting login... check the messages below."),
			}

		} else if data == "user_logout" {
			if logoutUser(update.UserID) {
				text = []styling.StyledTextOption{
					styling.Bold("🔓 Logged out. Your session was disconnected and deleted."),
				}
			} else {
				text = []styling.StyledTextOption{
					styling.Bold("You are not logged in."),
				}
			}

		} else if data == "req_access" {
			// User tapped "Request Access".
			uid := update.UserID
			if isAdmin(uid) {
				text = []styling.StyledTextOption{
					styling.Bold("✅ You are the owner - /approveall is always available to you."),
				}
			} else if hasAccessCredit(uid) {
				text = []styling.StyledTextOption{
					styling.Bold("✅ You already have one-time access - run /approveall now."),
				}
			} else if !requestAccessPending(uid, accessRequesterName(e, uid)) {
				text = []styling.StyledTextOption{
					styling.Bold("⏳ You already have a pending request - wait for the owner's decision."),
				}
			} else {
				text = []styling.StyledTextOption{
					styling.Bold("🔐 Request sent to the owner.\n\nYou'll be notified here once it is accepted or declined. Approval unlocks ONE /approveall run."),
				}
				notifyAccessRequest(ctx, uid)
			}

		} else if strings.HasPrefix(data, "access_yes:") || strings.HasPrefix(data, "access_no:") {
			// Server-side admin authorization: only admins decide.
			if !isAdmin(update.UserID) {
				return nil
			}
			target, _ := strconv.ParseInt(strings.TrimPrefix(strings.TrimPrefix(data, "access_yes:"), "access_no:"), 10, 64)
			approve := strings.HasPrefix(data, "access_yes:")
			accessMu.Lock()
			name := accessNames[target]
			accessMu.Unlock()
			if name == "" {
				name = fmt.Sprintf("User %d", target)
			}
			if !resolveAccessRequest(target, approve) {
				text = []styling.StyledTextOption{
					styling.Bold("⚠️ This request was already handled."),
				}
			} else if approve {
				text = []styling.StyledTextOption{
					styling.Bold(fmt.Sprintf("✅ Approved %s (%d) for ONE /approveall run.", name, target)),
				}
				trackMu.Lock()
				reqPeer := userPeers[target]
				trackMu.Unlock()
				if reqPeer != nil {
					go func() {
						bgCtx := context.Background()
						_, _ = message.NewSender(botClient.API()).To(reqPeer).StyledText(bgCtx,
							styling.Bold("✅ Your access request was approved!\n\nYou can now run /approveall ONE time. After that, request access again."))
					}()
				}
			} else {
				text = []styling.StyledTextOption{
					styling.Bold(fmt.Sprintf("❌ Declined %s (%d).", name, target)),
				}
				trackMu.Lock()
				reqPeer := userPeers[target]
				trackMu.Unlock()
				if reqPeer != nil {
					go func() {
						bgCtx := context.Background()
						_, _ = message.NewSender(botClient.API()).To(reqPeer).StyledText(bgCtx,
							styling.Bold("❌ Your access request was declined by the owner."))
					}()
				}
			}

		} else if strings.HasPrefix(data, "uappr:") {
			// User picked a channel/group from the /approveall list.
			uid := update.UserID
			chatID, perr := strconv.ParseInt(strings.TrimPrefix(data, "uappr:"), 10, 64)
			if perr != nil {
				return nil
			}
			go func() {
				client := ensureUserClient(uid)
				if client == nil {
					replyUserPM(uid, "🔐 Login required. Tap Login and connect your Telegram account, then send /approveall again.")
					return
				}
				bgCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
				job, ok := registerApproveJob(uid, chatID, cancel)
				if !ok {
					cancel()
					replyUserPM(uid, "⏳ An /approveall is already running for your account. Tap Stop on the earlier message first.")
					return
				}
				defer func() {
					unregisterApproveJob(job)
					cancel()
				}()

				stopMarkup := approveStopMarkup(uid)
				replyUserPMWithMarkup(uid, "⏳ Approving all pending join requests... I will keep going until every pending request is handled. Tap ⏹ Stop to cancel.", stopMarkup)
				progress := func(total, failed, round int) {
					replyUserPMWithMarkup(uid, fmt.Sprintf("⏳ Still approving — round %d done: %d approved, %d failed so far. Keep the bot running; continuing until no pending requests remain.", round, total, failed), stopMarkup)
				}
				approved, failed, aerr := runApproveAllOwnAccount(bgCtx, client.API(), chatID, "", progress)
				stopped := bgCtx.Err() != nil
				if aerr != nil {
					replyUserPM(uid, "❌ "+aerr.Error())
					return
				}
				if stopped {
					replyUserPM(uid, fmt.Sprintf("⏹ Stopped. Approved %d pending request(s) so far (%d failed).\n\nYour account stayed in the chat.", approved, failed))
					return
				}
				if approved == 0 && failed == 0 {
					replyUserPM(uid, "✅ No pending join requests were found. Nothing to approve.")
					return
				}
				replyUserPM(uid, fmt.Sprintf("✅ Done. Approved %d pending request(s) (%d failed).\n\nYour account stayed in the chat and a confirmation message was posted there.", approved, failed))
			}()
			return nil

		} else if strings.HasPrefix(data, "uapprstop:") {
			// Stop button on an approveall progress message (PM or channel).
			// In PM only the job owner may stop it; in a channel/group only an
			// admin/owner of that chat may stop it.
			targetUID, perr := strconv.ParseInt(strings.TrimPrefix(data, "uapprstop:"), 10, 64)
			if perr != nil {
				return nil
			}
			presser := update.UserID
			allowed := presser == targetUID
			if !allowed {
				switch peer := update.Peer.(type) {
				case *tg.PeerChannel:
					if ch, found := e.Channels[peer.ChannelID]; found {
						allowed = callbackPresserIsAdmin(ctx, ch, presser, e)
					}
				case *tg.PeerChat:
					allowed = isBasicGroupAdmin(ctx, botClient.API(), peer.ChatID, presser)
				}
			}
			if !allowed {
				log.Printf("uapprstop denied: presser=%d owner=%d", presser, targetUID)
				return nil
			}
			if stopApproveJob(targetUID) {
				log.Printf("approveall stop requested by %d for job owner %d", presser, targetUID)
				text = []styling.StyledTextOption{
					styling.Bold("⏹ Stopping the approval job..."),
				}
			} else {
				text = []styling.StyledTextOption{
					styling.Bold("ℹ️ No running approval job to stop."),
				}
			}

		} else if data == "admin_groups" || strings.HasPrefix(data, "admin_groups:") {
			// Server-side admin authorization: non-admins are silently ignored.
			if !isAdmin(update.UserID) {
				return nil
			}
			page := 0
			if s := strings.TrimPrefix(data, "admin_groups"); s != "" {
				page, _ = strconv.Atoi(strings.TrimPrefix(s, ":"))
			}
			text, markup = adminGroupsScreen(ctx, page)

		} else if strings.HasPrefix(data, "admin_group:") {
			if !isAdmin(update.UserID) {
				return nil
			}
			gid, _ := strconv.ParseInt(strings.TrimPrefix(data, "admin_group:"), 10, 64)
			text, markup = adminGroupDetail(ctx, gid)

		} else if data == "admin_broadcast" {
			if !isAdmin(update.UserID) {
				return nil
			}
			bc := getAdminBC(update.UserID)
			if bc == nil || bc.State == "completed" || bc.State == "cancelled" {
				bc = &adminBroadcast{State: "draft"}
				setAdminBC(update.UserID, bc)
			}
			if bc.State == running_state {
				text = []styling.StyledTextOption{
					styling.Bold(broadcastProgressText(bc, "")),
				}
				markup = broadcastButtons(false)
			} else if bc.State == "paused" {
				text = []styling.StyledTextOption{
					styling.Bold(broadcastProgressText(bc, "⏸ The broadcast is paused.")),
				}
				markup = broadcastButtons(true)
			} else {
				text = adminBroadcastIntro(update.UserID)
			}

		} else if data == "admin_stats" {
			if !isAdmin(update.UserID) {
				return nil
			}
			text = adminStatsScreen(botUsername)

		} else if data == "admin_bc_pause" {
			if !isAdmin(update.UserID) {
				return nil
			}
			if bc := getAdminBC(update.UserID); bc != nil {
				bc.PauseFlag.Store(true)
			}
			text = []styling.StyledTextOption{
				styling.Bold("⏸ Pausing the broadcast..."),
			}

		} else if data == "admin_bc_resume" {
			if !isAdmin(update.UserID) {
				return nil
			}
			if bc := getAdminBC(update.UserID); bc != nil {
				bc.PauseFlag.Store(false)
			}
			text = []styling.StyledTextOption{
				styling.Bold("▶️ Resuming the broadcast..."),
			}

		} else if data == "admin_bc_cancel" {
			if !isAdmin(update.UserID) {
				return nil
			}
			if bc := getAdminBC(update.UserID); bc != nil {
				bc.CancelFlag.Store(true)
			}
			text = []styling.StyledTextOption{
				styling.Bold("⏹ Cancelling the broadcast..."),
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

	log.Println("Starting bot...")
	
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

	// New join requests are approved instantly via the
	// updateBotChatInviteRequester handler; pending backlogs are purged
	// on demand with /approveall (userbot-assisted).
	log.Println("Bot is running. Press Ctrl+C to stop.")

	if err := g.Wait(); err != nil {
		log.Fatalf("Run failed: %v", err)
	}
}

func verifyUserMembership(ctx context.Context, e tg.Entities, userID int64) {
	if botClient == nil {
		return
	}

	// Use the bot itself for membership checks (requires the bot to be an
	// admin of the channel).
	api := botClient.API()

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
			styling.Bold(t(userID, "verify_complete")),
		}
		_, _ = sender.To(inputPeer).StyledText(bgCtx, text...)
		return
	}

	log.Printf("Membership check failed for user %d: %v", userID, err)

	text := []styling.StyledTextOption{
		styling.Bold(t(userID, "verify_not_member")),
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
	peersLoaded  bool
)

var peersFile = filepath.Join("data", "user_peers.json")

func loadUserPeers() {
	trackMu.Lock()
	defer trackMu.Unlock()
	if peersLoaded {
		return
	}
	peersLoaded = true
	raw, err := os.ReadFile(peersFile)
	if err != nil {
		return
	}
	var m map[int64]struct {
		UserID     int64 `json:"user_id"`
		AccessHash int64 `json:"access_hash"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return
	}
	for id, row := range m {
		userPeers[id] = &tg.InputPeerUser{UserID: row.UserID, AccessHash: row.AccessHash}
	}
}

func saveUserPeers() {
	trackMu.Lock()
	defer trackMu.Unlock()
	m := make(map[int64]struct {
		UserID     int64 `json:"user_id"`
		AccessHash int64 `json:"access_hash"`
	}, len(userPeers))
	for id, p := range userPeers {
		m[id] = struct {
			UserID     int64 `json:"user_id"`
			AccessHash int64 `json:"access_hash"`
		}{UserID: p.UserID, AccessHash: p.AccessHash}
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(peersFile), 0o755); err != nil {
		return
	}
	_ = os.WriteFile(peersFile, raw, 0o644)
}

// trackUserPeer remembers each user's InputPeer (with access hash) so the
// bot can proactively message them - required by Telegram, a bare
// InputPeerUser without a hash fails with PEER_ID_INVALID. Persisted to
// disk so bot-sent DMs survive redeploys.
func trackUserPeer(e tg.Entities, userID int64) {
	if userID == 0 {
		return
	}
	u, ok := e.Users[userID]
	if !ok {
		return
	}
	loadUserPeers()
	trackMu.Lock()
	userPeers[userID] = &tg.InputPeerUser{UserID: u.ID, AccessHash: u.AccessHash}
	trackMu.Unlock()
	saveUserPeers()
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
	saveTrackedChats(e)
}

// ---------------- admin panel: groups / broadcast / statistics ----------------

// trackedChatRow is the persisted form of a chat the bot has seen.
type trackedChatRow struct {
	Type       string `json:"type"` // supergroup | group | channel
	Title      string `json:"title"`
	AccessHash int64  `json:"access_hash"`
}

var trackedTitles = make(map[int64]trackedChatRow)

var trackedFile = filepath.Join("data", "tracked_chats.json")

func saveTrackedChats(e tg.Entities) {
	trackMu.Lock()
	defer trackMu.Unlock()
	for id, peer := range trackedChats {
		row, exists := trackedTitles[id]
		if !exists {
			row = trackedChatRow{AccessHash: chatAccessHash(peer)}
		}
		switch peer.(type) {
		case *tg.InputPeerChannel:
			row.Type = "supergroup"
		case *tg.InputPeerChat:
			row.Type = "group"
		}
		{
			if ch, found := e.Channels[id]; found {
				row.Title = ch.Title
				row.AccessHash = ch.AccessHash
				if ch.Megagroup {
					row.Type = "supergroup"
				} else {
					row.Type = "channel"
				}
			}
			if ch, found := e.Chats[id]; found {
				row.Title = ch.Title
				row.Type = "group"
			}
		}
		trackedTitles[id] = row
	}
	m := make(map[int64]trackedChatRow, len(trackedTitles))
	for id, row := range trackedTitles {
		m[id] = row
	}
	if raw, err := json.Marshal(m); err == nil {
		if err := os.MkdirAll(filepath.Dir(trackedFile), 0o755); err == nil {
			_ = os.WriteFile(trackedFile, raw, 0o644)
		}
	}
}

func chatAccessHash(peer tg.InputPeerClass) int64 {
	switch p := peer.(type) {
	case *tg.InputPeerChannel:
		return p.AccessHash
	}
	return 0
}

func loadTrackedChats() {
	trackMu.Lock()
	defer trackMu.Unlock()
	raw, err := os.ReadFile(trackedFile)
	if err != nil {
		return
	}
	var m map[int64]trackedChatRow
	if err := json.Unmarshal(raw, &m); err != nil {
		return
	}
	for id, row := range m {
		trackedTitles[id] = row
		if _, ok := trackedChats[id]; !ok {
			switch row.Type {
			case "supergroup", "channel":
				trackedChats[id] = &tg.InputPeerChannel{ChannelID: id, AccessHash: row.AccessHash}
			case "group":
				trackedChats[id] = &tg.InputPeerChat{ChatID: id}
			}
		}
	}
}

var (
	botSelfMu sync.Mutex
	botSelf   *tg.User
)

// botSelfUser returns the bot's own user object (cached).
func botSelfUser(ctx context.Context) *tg.User {
	botSelfMu.Lock()
	defer botSelfMu.Unlock()
	if botSelf != nil {
		return botSelf
	}
	users, err := botClient.API().UsersGetUsers(ctx, []tg.InputUserClass{&tg.InputUserSelf{}})
	if err != nil || len(users) == 0 {
		return nil
	}
	if u, ok := users[0].(*tg.User); ok {
		botSelf = u
	}
	return botSelf
}

// groupInfo is one group/supergroup where the bot is (still) an admin.
type groupInfo struct {
	ID      int64
	Type    string // supergroup | group
	Title   string
	Members int
	AccessHash int64
}

var (
	groupCacheMu sync.Mutex
	groupCache   []groupInfo
	groupCacheAt time.Time
)

// collectGroups lists every group/supergroup the bot is currently an admin
// of, with live member counts. Chats the bot left, was removed from, or is
// no longer admin in are excluded.
func collectGroups(ctx context.Context) []groupInfo {
	groupCacheMu.Lock()
	if groupCache != nil && time.Since(groupCacheAt) < time.Minute {
		out := groupCache
		groupCacheMu.Unlock()
		return out
	}
	groupCacheMu.Unlock()

	self := botSelfUser(ctx)

	loadTrackedChats()
	trackMu.Lock()
	chats := make(map[int64]tg.InputPeerClass, len(trackedChats))
	for id, p := range trackedChats {
		chats[id] = p
	}
	trackMu.Unlock()

	var out []groupInfo
	for id, peer := range chats {
		row, ok := trackedTitles[id]
		if !ok {
			continue
		}
		switch row.Type {
		case "supergroup":
			ipc, ok := peer.(*tg.InputPeerChannel)
			if !ok {
				continue
			}
			input := &tg.InputChannel{ChannelID: ipc.ChannelID, AccessHash: ipc.AccessHash}
			// Bot must still be admin there.
			if self != nil {
				if _, err := botClient.API().ChannelsGetParticipant(ctx, &tg.ChannelsGetParticipantRequest{
					Channel:     input,
					Participant: &tg.InputPeerUser{UserID: self.ID, AccessHash: self.AccessHash},
				}); err != nil {
					continue
				}
			}
			full, err := botClient.API().ChannelsGetFullChannel(ctx, input)
			if err != nil {
				continue
			}
			f, ok := full.FullChat.(*tg.ChannelFull)
			if !ok {
				continue
			}
			out = append(out, groupInfo{ID: id, Type: "supergroup", Title: row.Title, Members: f.ParticipantsCount, AccessHash: ipc.AccessHash})

		case "group":
			full, err := botClient.API().MessagesGetFullChat(ctx, id)
			if err != nil {
				continue
			}
			mcf := full
			cf, ok := mcf.FullChat.(*tg.ChatFull)
			if !ok {
				continue
			}
			participants, ok := cf.Participants.(*tg.ChatParticipants)
			if !ok {
				continue
			}
			// Basic groups: our admin rights come back on the chat object.
			isAdminChat := false
			for _, c := range mcf.Chats {
				if chat, ok := c.(*tg.Chat); ok && chat.ID == id &&
					(chat.Creator || chat.AdminRights != tg.ChatAdminRights{}) {
					isAdminChat = true
					if row.Title == "" {
						row.Title = chat.Title
					}
				}
			}
			if !isAdminChat {
				continue
			}
			out = append(out, groupInfo{ID: id, Type: "group", Title: row.Title, Members: len(participants.Participants)})
		}
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Members > out[j].Members })

	groupCacheMu.Lock()
	groupCache = out
	groupCacheAt = time.Now()
	groupCacheMu.Unlock()
	return out
}

// adminGroupsScreen renders the paginated Groups panel.
func adminGroupsScreen(ctx context.Context, page int) ([]styling.StyledTextOption, *tg.ReplyInlineMarkup) {
	groups := collectGroups(ctx)

	combined := 0
	for _, g := range groups {
		combined += g.Members
	}

	text := []styling.StyledTextOption{
		styling.Bold(fmt.Sprintf("Groups\n\n👥 Total groups: %d\n👤 Combined members: %s", len(groups), formatNumber(int64(combined)))),
	}

	m := &tg.ReplyInlineMarkup{}
	const perPage = 8
	start := page * perPage
	end := start + perPage
	if end > len(groups) {
		end = len(groups)
	}
	for _, g := range groups[start:end] {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{
			Buttons: []tg.KeyboardButtonClass{
				&tg.KeyboardButtonCallback{
					Text: fmt.Sprintf("%s — %s", g.Title, formatNumber(int64(g.Members))),
					Data: []byte(fmt.Sprintf("admin_group:%d", g.ID)),
				},
			},
		})
	}

	var nav []tg.KeyboardButtonClass
	if page > 0 {
		nav = append(nav, &tg.KeyboardButtonCallback{Text: "⬅️ Prev", Data: []byte(fmt.Sprintf("admin_groups:%d", page-1))})
	}
	if end < len(groups) {
		nav = append(nav, &tg.KeyboardButtonCallback{Text: "Next ➡️", Data: []byte(fmt.Sprintf("admin_groups:%d", page+1))})
	}
	if len(nav) > 0 {
		m.Rows = append(m.Rows, tg.KeyboardButtonRow{Buttons: nav})
	}
	m.Rows = append(m.Rows, tg.KeyboardButtonRow{
		Buttons: []tg.KeyboardButtonClass{
			&tg.KeyboardButtonCallback{Text: "🏠 Main Menu", Data: []byte("got_it")},
		},
	})
	return text, m
}

// adminGroupDetail renders one group's info with a Back button.
func adminGroupDetail(ctx context.Context, id int64) ([]styling.StyledTextOption, *tg.ReplyInlineMarkup) {
	groups := collectGroups(ctx)
	text := []styling.StyledTextOption{
		styling.Bold("Group not found or the bot is no longer an admin there."),
	}
	for _, g := range groups {
		if g.ID != id {
			continue
		}
		text = []styling.StyledTextOption{
			styling.Bold(fmt.Sprintf("👥 %s\n\nType: %s\nMembers: %s\n\n🤖 The bot auto-approves new join requests in this group.", g.Title, g.Type, formatNumber(int64(g.Members)))),
		}
		break
	}
	m := &tg.ReplyInlineMarkup{
		Rows: []tg.KeyboardButtonRow{
			{
				Buttons: []tg.KeyboardButtonClass{
					&tg.KeyboardButtonCallback{Text: "⬅️ Back", Data: []byte("admin_groups:0")},
					&tg.KeyboardButtonCallback{Text: "🏠 Main Menu", Data: []byte("got_it")},
				},
			},
		},
	}
	return text, m
}

// formatNumber renders 8421 as 8,421.
func formatNumber(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	var parts []string
	for len(s) > 3 {
		parts = append([]string{s[len(s)-3:]}, parts...)
		s = s[:len(s)-3]
	}
	parts = append([]string{s}, parts...)
	return strings.Join(parts, ",")
}

// ---------------- per-admin broadcast state machine ----------------

type bcItem struct {
	Peer  tg.InputPeerClass `json:"-"`
	PeerUserID  int64  `json:"peer_user_id"`
	PeerHash    int64  `json:"peer_hash"`
	MsgID int   `json:"msg_id"`
}

type adminBroadcast struct {
	State    string // draft | confirming | running | paused | cancelled | completed
	Items    []bcItem
	Silent   bool
	Total    int
	Sent     int64
	Blocked  int64
	ProgressMsgID int
	ProgressPeer  tg.InputPeerClass
	PauseFlag  atomic.Bool
	CancelFlag atomic.Bool
}

var (
	adminBroadcasts = make(map[int64]*adminBroadcast)
	bcMu            sync.Mutex
)

func getAdminBC(adminID int64) *adminBroadcast {
	bcMu.Lock()
	defer bcMu.Unlock()
	return adminBroadcasts[adminID]
}

func setAdminBC(adminID int64, bc *adminBroadcast) {
	bcMu.Lock()
	defer bcMu.Unlock()
	if bc == nil {
		delete(adminBroadcasts, adminID)
	} else {
		adminBroadcasts[adminID] = bc
	}
}

func totalBroadcastUsers() int {
	userFileMutex.Lock()
	defer userFileMutex.Unlock()
	if verifiedUsers == nil {
		initVerifiedUsers()
	}
	return len(verifiedUsers)
}

// adminBroadcastIntro is the first screen of the Broadcast flow.
func adminBroadcastIntro(adminID int64) []styling.StyledTextOption {
	return []styling.StyledTextOption{
		styling.Bold(fmt.Sprintf("A broadcast post will be sent to %s users of all language.\n\nSend one or multiple messages you want to include in the post. It can be anything — text, photo, video, sticker, etc.\n\nType /silent to send the messages without sound.\nType /cancel to cancel the operation.", formatNumber(int64(totalBroadcastUsers())))),
	}
}

const bcAddedText = "This message has been added to the post. You can continue to send messages.\n\n/preview — preview the broadcast post\n/cancel — cancel the current operation\n\nType /done to send this broadcast post."

const bcConfirmText = "Are you sure you want to send this broadcast post?\n\nType /send to confirm or /back to go to the main menu."

// broadcastDraftInput intercepts messages from an admin that is building or
// sending a broadcast. Returns true when the message was consumed.
func broadcastDraftInput(ctx context.Context, e tg.Entities, adminID int64, msg *tg.Message) bool {
	if adminID == 0 || !isAdmin(adminID) {
		return false
	}
	bc := getAdminBC(adminID)
	if bc == nil || bc.State == running_state || bc.State == "paused" || bc.State == "completed" || bc.State == "cancelled" {
		return false
	}

	// Draft flow only applies to private chats with the bot.
	adminPeer, isPM := msg.PeerID.(*tg.PeerUser)
	if !isPM {
		return false
	}
	var peer tg.InputPeerClass = &tg.InputPeerUser{UserID: adminID}
	if u, found := e.Users[adminID]; found {
		peer = u.AsInputPeer()
	}
	_ = adminPeer

	sender := message.NewSender(botClient.API())
	reply := func(text string, markup *tg.ReplyInlineMarkup) {
		t := []styling.StyledTextOption{styling.Bold(text)}
		if markup == nil {
			_, _ = sender.To(peer).StyledText(ctx, t...)
			return
		}
		_, _ = sender.To(peer).Markup(markup).StyledText(ctx, t...)
	}

	cmd := strings.ToLower(strings.TrimSpace(msg.Message))

	switch cmd {
	case "/cancel":
		bc.State = "cancelled"
		bc.Items = nil
		setAdminBC(adminID, bc)
		reply("❌ The broadcast post has been cancelled.", nil)
		return true

	case "/silent":
		if bc.State != "draft" {
			reply("Silence can only be toggled while composing the post.", nil)
			return true
		}
		bc.Silent = true
		setAdminBC(adminID, bc)
		reply("🔇 The post will be sent without sound. Send more messages, /preview, or /done.", nil)
		return true

	case "/preview":
		if len(bc.Items) == 0 {
			reply("The post is empty. Send at least one message first.", nil)
			return true
		}
		ids := make([]int, 0, len(bc.Items))
		rands := make([]int64, 0, len(bc.Items))
		for _, it := range bc.Items {
			ids = append(ids, it.MsgID)
			rands = append(rands, rand.Int63())
		}
		_, err := botClient.API().MessagesForwardMessages(ctx, &tg.MessagesForwardMessagesRequest{
			FromPeer: peer,
			ToPeer:   &tg.InputPeerSelf{},
			ID:       ids,
			RandomID: rands,
			Silent:   bc.Silent,
		})
		if err != nil {
			reply("❌ Preview failed: "+err.Error(), nil)
		}
		return true

	case "/done":
		if len(bc.Items) == 0 {
			reply("The post is empty. Send at least one message first.", nil)
			return true
		}
		bc.State = "confirming"
		setAdminBC(adminID, bc)
		reply(bcConfirmText, nil)
		return true

	case "/back":
		if bc.State == "confirming" {
			bc.State = "draft"
			setAdminBC(adminID, bc)
			reply("↩️ Back to composing. Send more messages, /preview, or /done.", nil)
			return true
		}
		return true

	case "/send":
		if bc.State != "confirming" {
			reply("Compose the post first and type /done to confirm.", nil)
			return true
		}
		// Prevent duplicate broadcasts.
		bcMu.Lock()
		if cur := adminBroadcasts[adminID]; cur != nil && cur.State == running_state {
			bcMu.Unlock()
			reply("⏳ A broadcast is already running for you. Use the progress message to pause or cancel it.", nil)
			return true
		}
		bc.State = running_state
		bc.Sent = 0
		bc.Blocked = 0
		bc.Total = totalBroadcastUsers()
		bc.PauseFlag.Store(false)
		bc.CancelFlag.Store(false)
		bcMu.Unlock()
		reply(fmt.Sprintf("🕐 Sending of the broadcast post to %s users is started!\n\nSent: 0 from %d (0%%)\nBlocked: 0\nWaiting: %s", formatNumber(int64(bc.Total)), bc.Total, formatNumber(int64(bc.Total))), nil)
		go runAdminBroadcast(adminID)
		return true
	}

	// Regular content: add to the draft (only while composing/confirming).
	if bc.State == "draft" || bc.State == "confirming" {
		bc.Items = append(bc.Items, bcItem{Peer: peer, PeerUserID: adminID, MsgID: msg.ID})
		if bc.State == "confirming" {
			bc.State = "draft"
		}
		setAdminBC(adminID, bc)
		reply(bcAddedText, nil)
		return true
	}
	return true
}

const running_state = "running"

// broadcastProgressText renders the live progress message.
func broadcastProgressText(bc *adminBroadcast, note string) string {
	waiting := bc.Total - int(bc.Sent) - int(bc.Blocked)
	if waiting < 0 {
		waiting = 0
	}
	pct := 0
	if bc.Total > 0 {
		pct = int(bc.Sent) * 100 / bc.Total
	}
	s := fmt.Sprintf("🕐 Sending of the broadcast post to %s users is started!\n\nSent: %s from %s (%d%%)\nBlocked: %s\nWaiting: %s\n\nDate and time of statistics update:\n%s",
		formatNumber(int64(bc.Total)), formatNumber(bc.Sent), formatNumber(int64(bc.Total)), pct,
		formatNumber(bc.Blocked), formatNumber(int64(waiting)),
		time.Now().Format("02 Jan 2006, 15:04:05"))
	if note != "" {
		s += "\n\n" + note
	}
	s += "\n\n⚠️ Pausing and completely canceling a broadcast is not done instantly, but within approximately 30 seconds."
	return s
}

func broadcastButtons(paused bool) *tg.ReplyInlineMarkup {
	if paused {
		return &tg.ReplyInlineMarkup{
			Rows: []tg.KeyboardButtonRow{
				{
					Buttons: []tg.KeyboardButtonClass{
						&tg.KeyboardButtonCallback{Text: "▶️ Resume the broadcast", Data: []byte("admin_bc_resume")},
						&tg.KeyboardButtonCallback{Text: "⏹ Cancel the broadcast", Data: []byte("admin_bc_cancel")},
					},
				},
			},
		}
	}
	return &tg.ReplyInlineMarkup{
		Rows: []tg.KeyboardButtonRow{
			{
				Buttons: []tg.KeyboardButtonClass{
					&tg.KeyboardButtonCallback{Text: "⏸ Pause the broadcast", Data: []byte("admin_bc_pause")},
					&tg.KeyboardButtonCallback{Text: "⏹ Cancel the broadcast", Data: []byte("admin_bc_cancel")},
				},
			},
		},
	}
}

// editBroadcastProgress updates the live progress message (best effort).
func editBroadcastProgress(ctx context.Context, bc *adminBroadcast, note string, paused bool) {
	if bc.ProgressMsgID == 0 || bc.ProgressPeer == nil {
		return
	}
	_, err := botClient.API().MessagesEditMessage(ctx, &tg.MessagesEditMessageRequest{
		Peer:    bc.ProgressPeer,
		ID:      bc.ProgressMsgID,
		Message: broadcastProgressText(bc, note),
		ReplyMarkup: broadcastButtons(paused),
	})
	if err != nil {
		log.Printf("Progress update failed: %v", err)
	}
}

// runAdminBroadcast sends the draft to all users in the background with
// flood handling, pause and cancel support.
func runAdminBroadcast(adminID int64) {
	ctx := context.Background()
	bcMu.Lock()
	bc := adminBroadcasts[adminID]
	bcMu.Unlock()
	if bc == nil || len(bc.Items) == 0 {
		return
	}

	userFileMutex.Lock()
	if verifiedUsers == nil {
		initVerifiedUsers()
	}
	users := make([]int64, 0, len(verifiedUsers))
	for u := range verifiedUsers {
		users = append(users, u)
	}
	userFileMutex.Unlock()

	bcMu.Lock()
	bc.Total = len(users)
	bc.ProgressPeer = bc.Items[0].Peer
	bcMu.Unlock()

	// Initial progress message carrying the pause/cancel buttons.
	ids := make([]int, 0, len(bc.Items))
	rands := make([]int64, 0, len(bc.Items))
	for _, it := range bc.Items {
		ids = append(ids, it.MsgID)
		rands = append(rands, rand.Int63())
	}
	sender := message.NewSender(botClient.API())
	if sent, err := sender.To(bc.ProgressPeer).Markup(broadcastButtons(false)).StyledText(ctx,
		styling.Bold(broadcastProgressText(bc, ""))); err == nil && sent != nil {
		if ups, ok := sent.(*tg.Updates); ok {
			for _, u := range ups.Updates {
				if mu, ok := u.(*tg.UpdateNewMessage); ok {
					if m, ok := mu.Message.(*tg.Message); ok {
						bcMu.Lock()
						bc.ProgressMsgID = m.ID
						bcMu.Unlock()
					}
				}
			}
		}
	}

	lastEdit := time.Now()
	justPaused := false

	for _, uid := range users {
		// Honor pause / cancel promptly.
		for bc.PauseFlag.Load() && !bc.CancelFlag.Load() {
			if !justPaused {
				justPaused = true
				bcMu.Lock()
				bc.State = "paused"
				bcMu.Unlock()
				editBroadcastProgress(ctx, bc, "⏸ The broadcast is paused.", true)
			}
			time.Sleep(500 * time.Millisecond)
		}
		if bc.CancelFlag.Load() {
			break
		}
		if justPaused {
			justPaused = false
			bcMu.Lock()
			bc.State = running_state
			bcMu.Unlock()
			editBroadcastProgress(ctx, bc, "", false)
		}

		if isBlockedUser(uid) {
			bcMu.Lock()
			bc.Blocked++
			bcMu.Unlock()
		} else if peer := lookupUserPeer(uid); peer != nil {
			ok := false
			var fwdErr error
			for attempt := 0; attempt < 2; attempt++ {
				_, fwdErr = botClient.API().MessagesForwardMessages(ctx, &tg.MessagesForwardMessagesRequest{
					FromPeer: bc.Items[0].Peer,
					ToPeer:   peer,
					ID:       ids,
					RandomID: rands,
					Silent:   bc.Silent,
					DropAuthor: bc.Silent == false && false,
				})
				if fwdErr == nil {
					ok = true
					break
				}
				// Flood limit: wait what Telegram asked for (capped), retry once.
				if wait, ok2 := parseFloodWait(fwdErr.Error()); ok2 {
					time.Sleep(time.Duration(wait) * time.Second)
					continue
				}
				break
			}
			if ok {
				bcMu.Lock()
				bc.Sent++
				bcMu.Unlock()
				bumpOutgoing()
			} else {
				bcMu.Lock()
				bc.Blocked++
				bcMu.Unlock()
				if strings.Contains(fwdErr.Error(), "USER_IS_BLOCKED") || strings.Contains(fwdErr.Error(), "PEER_ID_INVALID") {
					markBlockedUser(uid)
				}
			}
		} else {
			// Never interacted with the bot in a way we can reach.
			bcMu.Lock()
			bc.Blocked++
			bcMu.Unlock()
		}

		if time.Since(lastEdit) >= 5*time.Second {
			lastEdit = time.Now()
			editBroadcastProgress(ctx, bc, "", false)
		}
		time.Sleep(50 * time.Millisecond)
	}

	finalState := "completed"
	note := "✅ The broadcast has been completed."
	if bc.CancelFlag.Load() {
		finalState = "cancelled"
		note = "⏹ The broadcast has been cancelled."
	}
	bcMu.Lock()
	bc.State = finalState
	bcMu.Unlock()
	editBroadcastProgress(ctx, bc, note, false)
	setAdminBC(adminID, bc)
}

// parseFloodWait extracts FLOOD_WAIT_<n> seconds from a gotd error string.
func parseFloodWait(errText string) (int, bool) {
	idx := strings.Index(errText, "FLOOD_WAIT_")
	if idx < 0 {
		return 0, false
	}
	numStr := ""
	for _, r := range errText[idx+len("FLOOD_WAIT_"):] {
		if r < '0' || r > '9' {
			break
		}
		numStr += string(r)
	}
	n, err := strconv.Atoi(numStr)
	if err != nil || n <= 0 {
		return 0, false
	}
	if n > 60 {
		n = 60
	}
	return n, true
}

func lookupUserPeer(id int64) tg.InputPeerClass {
	loadUserPeers()
	trackMu.Lock()
	defer trackMu.Unlock()
	return userPeers[id]
}

// ---------------- statistics: real counters ----------------

var (
	msgIncoming atomic.Int64
	msgOutgoing atomic.Int64
	statsLoaded bool
	statsMu     sync.Mutex
	lastStatsSave time.Time
)

var (
	statsFile   = filepath.Join("data", "msg_stats.json")
	blockedFile = filepath.Join("data", "blocked_users.json")
	blockedMu     sync.Mutex
	blockedSet    = make(map[int64]struct{})
	blockedLoaded bool
)

type msgStatsRow struct {
	Incoming int64 `json:"incoming"`
	Outgoing int64 `json:"outgoing"`
}

func loadStats() {
	statsMu.Lock()
	defer statsMu.Unlock()
	if statsLoaded {
		return
	}
	statsLoaded = true
	raw, err := os.ReadFile(statsFile)
	if err != nil {
		return
	}
	var row msgStatsRow
	if err := json.Unmarshal(raw, &row); err == nil {
		msgIncoming.Store(row.Incoming)
		msgOutgoing.Store(row.Outgoing)
	}
}

func saveStatsLocked() {
	if time.Since(lastStatsSave) < 30*time.Second {
		return
	}
	lastStatsSave = time.Now()
	row := msgStatsRow{Incoming: msgIncoming.Load(), Outgoing: msgOutgoing.Load()}
	if raw, err := json.Marshal(row); err == nil {
		if err := os.MkdirAll(filepath.Dir(statsFile), 0o755); err == nil {
			_ = os.WriteFile(statsFile, raw, 0o644)
		}
	}
}

func bumpIncoming() {
	loadStats()
	msgIncoming.Add(1)
	statsMu.Lock()
	saveStatsLocked()
	statsMu.Unlock()
}

func bumpOutgoing() {
	loadStats()
	msgOutgoing.Add(1)
	statsMu.Lock()
	saveStatsLocked()
	statsMu.Unlock()
}

func loadBlocked() {
	blockedMu.Lock()
	defer blockedMu.Unlock()
	if blockedLoaded {
		return
	}
	blockedLoaded = true
	raw, err := os.ReadFile(blockedFile)
	if err != nil {
		return
	}
	var ids []int64
	if err := json.Unmarshal(raw, &ids); err == nil {
		for _, id := range ids {
			blockedSet[id] = struct{}{}
		}
	}
}

func saveBlockedLocked() {
	ids := make([]int64, 0, len(blockedSet))
	for id := range blockedSet {
		ids = append(ids, id)
	}
	if raw, err := json.Marshal(ids); err == nil {
		if err := os.MkdirAll(filepath.Dir(blockedFile), 0o755); err == nil {
			_ = os.WriteFile(blockedFile, raw, 0o644)
		}
	}
}

func markBlockedUser(id int64) {
	loadBlocked()
	blockedMu.Lock()
	blockedSet[id] = struct{}{}
	saveBlockedLocked()
	blockedMu.Unlock()
}

func isBlockedUser(id int64) bool {
	loadBlocked()
	blockedMu.Lock()
	defer blockedMu.Unlock()
	_, ok := blockedSet[id]
	return ok
}

// adminStatsScreen renders the Statistics panel from real values.
func adminStatsScreen(botUname string) []styling.StyledTextOption {
	loadStats()
	in := msgIncoming.Load()
	out := msgOutgoing.Load()

	userFileMutex.Lock()
	if verifiedUsers == nil {
		initVerifiedUsers()
	}
	allUsers := len(verifiedUsers)
	userFileMutex.Unlock()

	loadBlocked()
	blockedMu.Lock()
	blockedCount := len(blockedSet)
	blockedMu.Unlock()

	return []styling.StyledTextOption{
		styling.Bold(fmt.Sprintf("Statistics for @%s:\n\nUsers:\n\nAll users: %s\nBlocked the bot: %s\n\nMessages:\n\nAll messages: %s\nIncoming: %s\nOutgoing: %s",
			botUname, formatNumber(int64(allUsers)), formatNumber(int64(blockedCount)),
			formatNumber(in+out), formatNumber(in), formatNumber(out))),
	}
}

// ---------------- end admin panel ----------------

// isApproveAllCmd matches /approveall, /approve all, and both with a
// trailing channel-ID argument (e.g. "/approveall -1001234567890").
func isApproveAllCmd(text string) bool {
	t := strings.ToLower(strings.TrimSpace(text))
	return t == "/approveall" || strings.HasPrefix(t, "/approveall@") ||
		strings.HasPrefix(t, "/approveall ") ||
		t == "/approve all" || strings.HasPrefix(t, "/approve all@") ||
		strings.HasPrefix(t, "/approve all ")
}

// parseApproveChannelArg extracts an optional "-100..." channel ID argument
// from an /approveall command. Returns 0 when absent.
func parseApproveChannelArg(text string) int64 {
	f := strings.Fields(text)
	if len(f) < 2 {
		return 0
	}
	last := f[len(f)-1]
	id, err := strconv.ParseInt(last, 10, 64)
	if err != nil {
		return 0
	}
	// Telegram channel IDs are sent as -100XXXXXXXXXX; strip the -100 pad.
	if id <= -1000000000000 {
		return -id - 1000000000000
	}
	if id > 0 {
		return id
	}
	return 0
}

// approveJoinersWith approves every listed join requester via the given
// client (shared userbot OR a user's own logged-in account) and sends each
// approved user the acceptance DM with the "Im Not A Robot" callback button.
// The DM is ALWAYS sent by the bot - no user session ever DMs anyone first.
func approveJoinersWith(ctx context.Context, approveAPI *tg.Client, peer tg.InputPeerClass, importers []tg.ChatInviteImporter, hashes map[int64]int64, names map[int64]string, channelTitle string) (approved, failed int) {
	for _, req := range importers {
		if ctx.Err() != nil {
			break
		}
		if _, err := approveAPI.MessagesHideChatJoinRequest(ctx, &tg.MessagesHideChatJoinRequestRequest{
			Peer:     peer,
			UserID:   &tg.InputUser{UserID: req.UserID, AccessHash: hashes[req.UserID]},
			Approved: true,
		}); err != nil {
			if ctx.Err() != nil {
				break
			}
			failed++
			log.Printf("Join-request approval failed for user %d: %v", req.UserID, err)
			continue
		}
		markUserVerified(req.UserID)
		approved++
		// Send the acceptance DM from the BOT only. If the bot has never
		// seen this user, no DM is sent - the userbot must never message
		// anyone first.
		trackMu.Lock()
		botPeer := userPeers[req.UserID]
		trackMu.Unlock()
		if botPeer != nil {
			sendAcceptanceDM(botClient.API(), botPeer, req.UserID, names[req.UserID], channelTitle)
		} else {
			log.Printf("No bot peer for user %d - acceptance DM skipped", req.UserID)
		}
	}
	return approved, failed
}

// fetchPendingJoinRequestersWith lists every user with a pending join request
// in the given chat, paginating until the pending list is exhausted (or the
// 10,000-user safety cap is hit). It also returns per-user access hashes and
// display names.
func fetchPendingJoinRequestersWith(ctx context.Context, api *tg.Client, peer tg.InputPeerClass) ([]tg.ChatInviteImporter, map[int64]int64, map[int64]string, error) {
	var all []tg.ChatInviteImporter
	hashes := make(map[int64]int64)
	names := make(map[int64]string)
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
			return nil, nil, nil, err
		}

		for _, u := range result.Users {
			if us, ok := u.(*tg.User); ok {
				hashes[us.ID] = us.AccessHash
				names[us.ID] = strings.TrimSpace(us.FirstName + " " + us.LastName)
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
	return all, hashes, names, nil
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
