use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::io;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use eframe::egui;
use tungstenite::{Error as WsError, Message};

pub mod protocol;
use protocol::{
    base64_decode, base64_encode, format_bytes, sanitize_filename, ChatKind, ChatMessage,
    ChatSummary, ClientRequest, MediaAttachment, MediaKind, ServerEvent, UserInfo,
    MAX_MEDIA_BYTES, MEDIA_CHUNK_BYTES,
};

const ICON_64_RGBA: &[u8] = include_bytes!("../assets/icon_64.rgba");
const LOGO_128_RGBA: &[u8] = include_bytes!("../assets/logo_128.rgba");

const EMOJI_FACES: &[&str] = &[
    "😀", "😃", "😄", "😁", "😂", "🤣", "😊", "😇", "😍", "🥰", "😘", "😎",
    "🤩", "🤔", "😮", "😢", "😭", "😡", "🤯", "🥳", "😴", "🤒", "😈", "🤡",
];

const EMOJI_GESTURES: &[&str] = &[
    "👍", "👎", "👏", "🙌", "🤝", "🙏", "💪", "✌", "👌", "🤞", "👋", "🤘",
    "👊", "✊", "👀", "💀",
];

const EMOJI_SYMBOLS: &[&str] = &[
    "❤", "💚", "💙", "💜", "🖤", "🔥", "✨", "⭐", "🎉", "💯", "🚀", "⚡",
    "📷", "🎬", "🎵", "💬", "✅", "❌", "🏆", "👑",
];

enum NetEvent {
    Event(ServerEvent),
    Disconnected(String),
}

#[derive(PartialEq, Eq)]
enum AuthTab {
    Login,
    Register,
}

#[derive(PartialEq, Eq)]
enum SidebarTab {
    Chats,
    Users,
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum EmojiCategory {
    Faces,
    Gestures,
    Symbols,
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum AppTheme {
    NeonZema,
    Cyberpunk,
    DarkClassic,
    LightDay,
}

impl AppTheme {
    fn all() -> [AppTheme; 4] {
        [
            AppTheme::NeonZema,
            AppTheme::Cyberpunk,
            AppTheme::DarkClassic,
            AppTheme::LightDay,
        ]
    }

    fn label(&self) -> &'static str {
        match self {
            AppTheme::NeonZema => "Неон Zema (Зелёная)",
            AppTheme::Cyberpunk => "Киберпанк (Фиолетовая)",
            AppTheme::DarkClassic => "Тёмная классика",
            AppTheme::LightDay => "Светлая (Дневная)",
        }
    }

    fn palette(&self) -> ThemePalette {
        match self {
            AppTheme::NeonZema => ThemePalette {
                is_dark: true,
                panel_bg: egui::Color32::from_rgb(10, 14, 12),
                window_bg: egui::Color32::from_rgb(16, 21, 18),
                card_bg: egui::Color32::from_rgb(20, 26, 22),
                card_selected_bg: egui::Color32::from_rgb(24, 58, 34),
                card_border: egui::Color32::from_rgb(40, 115, 65),
                accent: egui::Color32::from_rgb(57, 255, 20),
                accent_text: egui::Color32::BLACK,
                secondary_accent: egui::Color32::from_rgb(0, 240, 255),
                my_bubble_bg: egui::Color32::from_rgb(18, 48, 26),
                my_bubble_border: egui::Color32::from_rgb(57, 255, 20),
                other_bubble_bg: egui::Color32::from_rgb(24, 30, 28),
                other_bubble_border: egui::Color32::from_rgb(0, 175, 190),
                text_primary: egui::Color32::from_rgb(235, 248, 238),
                text_secondary: egui::Color32::from_rgb(155, 190, 168),
                text_muted: egui::Color32::from_rgb(115, 140, 122),
                online_dot: egui::Color32::from_rgb(57, 255, 20),
                offline_dot: egui::Color32::from_rgb(100, 115, 105),
                error_text: egui::Color32::from_rgb(255, 95, 95),
            },
            AppTheme::Cyberpunk => ThemePalette {
                is_dark: true,
                panel_bg: egui::Color32::from_rgb(15, 11, 26),
                window_bg: egui::Color32::from_rgb(23, 17, 38),
                card_bg: egui::Color32::from_rgb(30, 22, 50),
                card_selected_bg: egui::Color32::from_rgb(66, 26, 92),
                card_border: egui::Color32::from_rgb(150, 60, 210),
                accent: egui::Color32::from_rgb(255, 46, 151),
                accent_text: egui::Color32::WHITE,
                secondary_accent: egui::Color32::from_rgb(0, 230, 255),
                my_bubble_bg: egui::Color32::from_rgb(65, 22, 84),
                my_bubble_border: egui::Color32::from_rgb(255, 46, 151),
                other_bubble_bg: egui::Color32::from_rgb(31, 25, 56),
                other_bubble_border: egui::Color32::from_rgb(0, 210, 245),
                text_primary: egui::Color32::from_rgb(245, 238, 255),
                text_secondary: egui::Color32::from_rgb(185, 165, 215),
                text_muted: egui::Color32::from_rgb(135, 115, 165),
                online_dot: egui::Color32::from_rgb(0, 245, 185),
                offline_dot: egui::Color32::from_rgb(120, 105, 145),
                error_text: egui::Color32::from_rgb(255, 105, 115),
            },
            AppTheme::DarkClassic => ThemePalette {
                is_dark: true,
                panel_bg: egui::Color32::from_rgb(20, 26, 34),
                window_bg: egui::Color32::from_rgb(26, 34, 44),
                card_bg: egui::Color32::from_rgb(31, 41, 54),
                card_selected_bg: egui::Color32::from_rgb(43, 82, 120),
                card_border: egui::Color32::from_rgb(62, 92, 124),
                accent: egui::Color32::from_rgb(64, 155, 240),
                accent_text: egui::Color32::WHITE,
                secondary_accent: egui::Color32::from_rgb(125, 195, 255),
                my_bubble_bg: egui::Color32::from_rgb(43, 82, 120),
                my_bubble_border: egui::Color32::from_rgb(72, 130, 186),
                other_bubble_bg: egui::Color32::from_rgb(34, 44, 56),
                other_bubble_border: egui::Color32::from_rgb(66, 82, 102),
                text_primary: egui::Color32::from_rgb(238, 244, 250),
                text_secondary: egui::Color32::from_rgb(165, 180, 198),
                text_muted: egui::Color32::from_rgb(122, 138, 156),
                online_dot: egui::Color32::from_rgb(70, 210, 120),
                offline_dot: egui::Color32::from_rgb(120, 132, 146),
                error_text: egui::Color32::from_rgb(245, 100, 100),
            },
            AppTheme::LightDay => ThemePalette {
                is_dark: false,
                panel_bg: egui::Color32::from_rgb(240, 244, 247),
                window_bg: egui::Color32::from_rgb(255, 255, 255),
                card_bg: egui::Color32::from_rgb(255, 255, 255),
                card_selected_bg: egui::Color32::from_rgb(218, 244, 228),
                card_border: egui::Color32::from_rgb(188, 206, 196),
                accent: egui::Color32::from_rgb(22, 163, 74),
                accent_text: egui::Color32::WHITE,
                secondary_accent: egui::Color32::from_rgb(14, 116, 144),
                my_bubble_bg: egui::Color32::from_rgb(220, 248, 228),
                my_bubble_border: egui::Color32::from_rgb(74, 195, 118),
                other_bubble_bg: egui::Color32::from_rgb(255, 255, 255),
                other_bubble_border: egui::Color32::from_rgb(200, 210, 218),
                text_primary: egui::Color32::from_rgb(24, 32, 38),
                text_secondary: egui::Color32::from_rgb(78, 92, 104),
                text_muted: egui::Color32::from_rgb(120, 134, 146),
                online_dot: egui::Color32::from_rgb(22, 180, 82),
                offline_dot: egui::Color32::from_rgb(155, 165, 175),
                error_text: egui::Color32::from_rgb(210, 42, 42),
            },
        }
    }
}

#[derive(Clone, Copy)]
struct ThemePalette {
    is_dark: bool,
    panel_bg: egui::Color32,
    window_bg: egui::Color32,
    card_bg: egui::Color32,
    card_selected_bg: egui::Color32,
    card_border: egui::Color32,
    accent: egui::Color32,
    accent_text: egui::Color32,
    secondary_accent: egui::Color32,
    my_bubble_bg: egui::Color32,
    my_bubble_border: egui::Color32,
    other_bubble_bg: egui::Color32,
    other_bubble_border: egui::Color32,
    text_primary: egui::Color32,
    text_secondary: egui::Color32,
    text_muted: egui::Color32,
    online_dot: egui::Color32,
    offline_dot: egui::Color32,
    error_text: egui::Color32,
}

#[derive(Clone)]
struct PendingAttachment {
    path: PathBuf,
    file_name: String,
    kind: MediaKind,
    size_bytes: u64,
}

struct MediaDownloadBuffer {
    file_name: String,
    kind: MediaKind,
    total_size: u64,
    bytes: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DownloadAction {
    CacheOnly,
    OpenExternal,
    SaveToDownloads,
}

struct ChatApp {
    logo_texture: egui::TextureHandle,
    theme: AppTheme,

    server_addr: String,
    auth_tab: AuthTab,
    username_input: String,
    password_input: String,
    password_confirm: String,
    auth_error: Option<String>,
    connecting: bool,

    out_tx: Option<mpsc::Sender<ClientRequest>>,
    in_rx: Option<mpsc::Receiver<NetEvent>>,

    current_user: Option<String>,
    sidebar_tab: SidebarTab,
    search_query: String,
    users: Vec<UserInfo>,
    chats: Vec<ChatSummary>,
    selected_chat_id: Option<String>,
    messages_by_chat: HashMap<String, Vec<ChatMessage>>,
    unread_by_chat: HashMap<String, usize>,
    message_input: String,
    status_notice: Option<String>,

    // Смайлики
    show_emoji_picker: bool,
    emoji_category: EmojiCategory,

    // Фото и видео
    pending_attachment: Option<PendingAttachment>,
    file_picker_rx: Option<mpsc::Receiver<Option<PathBuf>>>,
    next_upload_id: u64,
    media_cache_dir: PathBuf,
    downloads_dir: PathBuf,
    cached_files: HashMap<String, PathBuf>,
    image_textures: HashMap<String, egui::TextureHandle>,
    failed_images: HashSet<String>,
    downloading_media: HashMap<String, MediaDownloadBuffer>,
    download_actions: HashMap<String, DownloadAction>,
    preview_image_id: Option<(String, String)>, // (media_id, file_name)

    // Модальные окна
    show_create_group: bool,
    new_group_title: String,
    new_group_filter: String,
    new_group_selected: HashSet<String>,
    show_add_member: bool,
}

impl ChatApp {
    fn new(cc: &eframe::CreationContext<'_>) -> Self {
        setup_fonts(&cc.egui_ctx);
        let theme = AppTheme::NeonZema;
        apply_theme(&cc.egui_ctx, theme);

        let logo_image = egui::ColorImage::from_rgba_unmultiplied([128, 128], LOGO_128_RGBA);
        let logo_texture = cc.egui_ctx.load_texture(
            "zema_massage_logo",
            logo_image,
            egui::TextureOptions::LINEAR,
        );

        let (media_cache_dir, downloads_dir) = resolve_client_dirs();

        Self {
            logo_texture,
            theme,

            server_addr: "127.0.0.1:9001".to_string(),
            auth_tab: AuthTab::Login,
            username_input: String::new(),
            password_input: String::new(),
            password_confirm: String::new(),
            auth_error: None,
            connecting: false,

            out_tx: None,
            in_rx: None,

            current_user: None,
            sidebar_tab: SidebarTab::Chats,
            search_query: String::new(),
            users: Vec::new(),
            chats: Vec::new(),
            selected_chat_id: None,
            messages_by_chat: HashMap::new(),
            unread_by_chat: HashMap::new(),
            message_input: String::new(),
            status_notice: None,

            show_emoji_picker: false,
            emoji_category: EmojiCategory::Faces,

            pending_attachment: None,
            file_picker_rx: None,
            next_upload_id: 1,
            media_cache_dir,
            downloads_dir,
            cached_files: HashMap::new(),
            image_textures: HashMap::new(),
            failed_images: HashSet::new(),
            downloading_media: HashMap::new(),
            download_actions: HashMap::new(),
            preview_image_id: None,

            show_create_group: false,
            new_group_title: String::new(),
            new_group_filter: String::new(),
            new_group_selected: HashSet::new(),
            show_add_member: false,
        }
    }

    fn send_req(&self, req: ClientRequest) {
        if let Some(ref tx) = self.out_tx {
            let _ = tx.send(req);
        }
    }

    fn render_theme_selector(&mut self, ctx: &egui::Context, ui: &mut egui::Ui, id_salt: &str) {
        let mut selected = self.theme;
        egui::ComboBox::from_id_source(id_salt)
            .selected_text(format!("Тема: {}", self.theme.label()))
            .width(195.0)
            .show_ui(ui, |ui| {
                for t in AppTheme::all() {
                    ui.selectable_value(&mut selected, t, t.label());
                }
            });
        if selected != self.theme {
            self.theme = selected;
            apply_theme(ctx, self.theme);
        }
    }

    fn attach_path(&mut self, path: PathBuf) {
        let meta = match fs::metadata(&path) {
            Ok(m) if m.is_file() => m,
            _ => {
                self.status_notice = Some("Не удалось прочитать выбранный файл.".to_string());
                return;
            }
        };

        let size_bytes = meta.len();
        if size_bytes == 0 {
            self.status_notice = Some("Нельзя отправить пустой файл.".to_string());
            return;
        }
        if size_bytes as usize > MAX_MEDIA_BYTES {
            self.status_notice = Some(format!(
                "Файл слишком большой ({}). Максимум: {}.",
                format_bytes(size_bytes),
                format_bytes(MAX_MEDIA_BYTES as u64)
            ));
            return;
        }

        let kind = match detect_media_kind(&path) {
            Some(k) => k,
            None => {
                self.status_notice = Some(
                    "Поддерживаются фото (png, jpg, gif, bmp, webp) и видео (mp4, mkv, avi, mov, webm)."
                        .to_string(),
                );
                return;
            }
        };

        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("media")
            .to_string();

        self.status_notice = None;
        self.pending_attachment = Some(PendingAttachment {
            path,
            file_name,
            kind,
            size_bytes,
        });
    }

    fn open_file_picker(&mut self, ctx: &egui::Context) {
        if self.file_picker_rx.is_some() {
            return;
        }
        let (tx, rx) = mpsc::channel();
        self.file_picker_rx = Some(rx);
        let repaint_ctx = ctx.clone();
        thread::spawn(move || {
            let picked = pick_media_file_blocking();
            let _ = tx.send(picked);
            repaint_ctx.request_repaint();
        });
    }

    fn poll_file_picker(&mut self) {
        if let Some(ref rx) = self.file_picker_rx {
            if let Ok(result) = rx.try_recv() {
                self.file_picker_rx = None;
                if let Some(path) = result {
                    self.attach_path(path);
                }
            }
        }
    }

    fn send_current_message(&mut self, chat_id: String) {
        let text = self.message_input.trim().to_string();

        if let Some(att) = self.pending_attachment.take() {
            let bytes = match fs::read(&att.path) {
                Ok(b) => b,
                Err(e) => {
                    self.status_notice = Some(format!("Ошибка чтения файла: {}", e));
                    return;
                }
            };

            let upload_id = format!("up_{}", self.next_upload_id);
            self.next_upload_id += 1;

            self.send_req(ClientRequest::StartMediaUpload {
                upload_id: upload_id.clone(),
                chat_id,
                text,
                file_name: att.file_name,
                kind: att.kind,
                total_size: bytes.len() as u64,
            });

            for chunk in bytes.chunks(MEDIA_CHUNK_BYTES) {
                self.send_req(ClientRequest::MediaUploadChunk {
                    upload_id: upload_id.clone(),
                    data_b64: base64_encode(chunk),
                });
            }

            self.send_req(ClientRequest::FinishMediaUpload { upload_id });
            self.message_input.clear();
            self.status_notice = None;
            return;
        }

        if !text.is_empty() {
            self.send_req(ClientRequest::SendMessage { chat_id, text });
            self.message_input.clear();
            self.status_notice = None;
        }
    }

    fn request_media(&mut self, att: &MediaAttachment, action: DownloadAction, ctx: &egui::Context) {
        if let Some(existing_path) = self.cached_files.get(&att.media_id).cloned() {
            if existing_path.exists() {
                self.perform_cached_action(att, &existing_path, action, ctx);
                return;
            }
        }

        // Проверяем, не сохранён ли файл в кэше на диске с прошлого запуска
        let candidate = self.cache_file_path(&att.media_id, &att.file_name);
        if candidate.exists() {
            self.cached_files
                .insert(att.media_id.clone(), candidate.clone());
            self.perform_cached_action(att, &candidate, action, ctx);
            return;
        }

        // Обновляем действие, если уже качается
        if action != DownloadAction::CacheOnly {
            self.download_actions.insert(att.media_id.clone(), action);
        } else {
            self.download_actions
                .entry(att.media_id.clone())
                .or_insert(DownloadAction::CacheOnly);
        }

        if !self.downloading_media.contains_key(&att.media_id) {
            self.downloading_media.insert(
                att.media_id.clone(),
                MediaDownloadBuffer {
                    file_name: att.file_name.clone(),
                    kind: att.kind.clone(),
                    total_size: att.size_bytes,
                    bytes: Vec::new(),
                },
            );
            self.send_req(ClientRequest::DownloadMedia {
                media_id: att.media_id.clone(),
            });
        }
    }

    fn perform_cached_action(
        &mut self,
        att: &MediaAttachment,
        cached_path: &Path,
        action: DownloadAction,
        ctx: &egui::Context,
    ) {
        if att.kind == MediaKind::Image && !self.image_textures.contains_key(&att.media_id) {
            if let Ok(bytes) = fs::read(cached_path) {
                self.decode_and_store_texture(&att.media_id, &bytes, ctx);
            }
        }

        match action {
            DownloadAction::CacheOnly => {}
            DownloadAction::OpenExternal => {
                open_file_externally(cached_path);
            }
            DownloadAction::SaveToDownloads => {
                let _ = fs::create_dir_all(&self.downloads_dir);
                let dest = self
                    .downloads_dir
                    .join(sanitize_filename(&att.file_name));
                match fs::copy(cached_path, &dest) {
                    Ok(_) => {
                        self.status_notice =
                            Some(format!("Файл сохранён в: {}", dest.display()));
                    }
                    Err(e) => {
                        self.status_notice = Some(format!("Ошибка сохранения файла: {}", e));
                    }
                }
            }
        }
    }

    fn decode_and_store_texture(&mut self, media_id: &str, bytes: &[u8], ctx: &egui::Context) {
        if self.image_textures.contains_key(media_id) || self.failed_images.contains(media_id) {
            return;
        }
        match image::load_from_memory(bytes) {
            Ok(img) => {
                let thumb = img.thumbnail(800, 800);
                let rgba = thumb.to_rgba8();
                let size = [rgba.width() as usize, rgba.height() as usize];
                let color_image = egui::ColorImage::from_rgba_unmultiplied(size, rgba.as_raw());
                let tex = ctx.load_texture(
                    format!("chat_img_{}", media_id),
                    color_image,
                    egui::TextureOptions::LINEAR,
                );
                self.image_textures.insert(media_id.to_string(), tex);
            }
            Err(_) => {
                self.failed_images.insert(media_id.to_string());
            }
        }
    }

    fn cache_file_path(&self, media_id: &str, file_name: &str) -> PathBuf {
        self.media_cache_dir
            .join(format!("{}_{}", media_id, sanitize_filename(file_name)))
    }

    fn start_auth(&mut self, ctx: &egui::Context) {
        let username = self.username_input.trim().to_string();
        let password = self.password_input.clone();

        if username.is_empty() || password.is_empty() {
            self.auth_error = Some("Введите логин и пароль.".to_string());
            return;
        }
        if self.auth_tab == AuthTab::Register && password != self.password_confirm {
            self.auth_error = Some("Пароли не совпадают.".to_string());
            return;
        }

        let initial_req = match self.auth_tab {
            AuthTab::Login => ClientRequest::Login { username, password },
            AuthTab::Register => ClientRequest::Register { username, password },
        };

        let raw_addr = self.server_addr.trim().to_string();
        let host_port = raw_addr
            .strip_prefix("ws://")
            .or_else(|| raw_addr.strip_prefix("http://"))
            .unwrap_or(&raw_addr)
            .trim_end_matches('/')
            .to_string();

        if host_port.is_empty() {
            self.auth_error = Some("Укажите адрес сервера (например, 127.0.0.1:9001).".to_string());
            return;
        }

        self.out_tx = None;
        self.in_rx = None;
        self.auth_error = None;
        self.connecting = true;

        let (out_tx, out_rx) = mpsc::channel::<ClientRequest>();
        let (in_tx, in_rx) = mpsc::channel::<NetEvent>();
        let _ = out_tx.send(initial_req);

        self.out_tx = Some(out_tx);
        self.in_rx = Some(in_rx);

        let repaint_ctx = ctx.clone();
        thread::spawn(move || {
            let stream = match TcpStream::connect(&host_port) {
                Ok(s) => s,
                Err(e) => {
                    let _ = in_tx.send(NetEvent::Disconnected(format!(
                        "Не удалось подключиться к {}: {}. Проверьте, запущен ли zema_server.",
                        host_port, e
                    )));
                    repaint_ctx.request_repaint();
                    return;
                }
            };

            let ws_url = format!("ws://{}/", host_port);
            let (mut ws, _) = match tungstenite::client(ws_url.as_str(), stream) {
                Ok(pair) => pair,
                Err(e) => {
                    let _ = in_tx.send(NetEvent::Disconnected(format!(
                        "Ошибка WebSocket handshake: {}",
                        e
                    )));
                    repaint_ctx.request_repaint();
                    return;
                }
            };

            let _ = ws
                .get_ref()
                .set_read_timeout(Some(Duration::from_millis(30)));

            loop {
                let mut channel_closed = false;
                loop {
                    match out_rx.try_recv() {
                        Ok(req) => {
                            if let Ok(json) = serde_json::to_string(&req) {
                                if ws.send(Message::Text(json)).is_err() {
                                    let _ = in_tx.send(NetEvent::Disconnected(
                                        "Соединение с сервером потеряно.".to_string(),
                                    ));
                                    repaint_ctx.request_repaint();
                                    return;
                                }
                            }
                        }
                        Err(mpsc::TryRecvError::Empty) => break,
                        Err(mpsc::TryRecvError::Disconnected) => {
                            channel_closed = true;
                            break;
                        }
                    }
                }
                if channel_closed {
                    let _ = ws.close(None);
                    break;
                }

                match ws.read() {
                    Ok(Message::Text(text)) => {
                        if let Ok(ev) = serde_json::from_str::<ServerEvent>(&text) {
                            if in_tx.send(NetEvent::Event(ev)).is_err() {
                                break;
                            }
                            repaint_ctx.request_repaint();
                        }
                    }
                    Ok(Message::Ping(p)) => {
                        let _ = ws.send(Message::Pong(p));
                    }
                    Ok(Message::Close(_)) => {
                        let _ = in_tx.send(NetEvent::Disconnected(
                            "Сервер закрыл соединение.".to_string(),
                        ));
                        repaint_ctx.request_repaint();
                        break;
                    }
                    Ok(_) => {}
                    Err(WsError::Io(ref e))
                        if e.kind() == io::ErrorKind::WouldBlock
                            || e.kind() == io::ErrorKind::TimedOut =>
                    {
                        continue;
                    }
                    Err(_) => {
                        let _ = in_tx.send(NetEvent::Disconnected(
                            "Соединение с сервером разорвано.".to_string(),
                        ));
                        repaint_ctx.request_repaint();
                        break;
                    }
                }
            }
        });
    }

    fn logout(&mut self) {
        self.send_req(ClientRequest::Logout);
        self.out_tx = None;
        self.in_rx = None;
        self.current_user = None;
        self.connecting = false;
        self.users.clear();
        self.chats.clear();
        self.selected_chat_id = None;
        self.messages_by_chat.clear();
        self.unread_by_chat.clear();
        self.message_input.clear();
        self.search_query.clear();
        self.status_notice = None;
        self.pending_attachment = None;
        self.show_emoji_picker = false;
        self.preview_image_id = None;
        self.show_create_group = false;
        self.show_add_member = false;
    }

    fn select_chat(&mut self, chat_id: String) {
        self.selected_chat_id = Some(chat_id.clone());
        self.unread_by_chat.remove(&chat_id);
        self.status_notice = None;
        self.send_req(ClientRequest::GetMessages { chat_id });
    }

    fn is_user_online(&self, username: &str) -> bool {
        self.users
            .iter()
            .find(|u| u.username == username)
            .map(|u| u.online)
            .unwrap_or(false)
    }

    fn sort_users(&mut self) {
        self.users.sort_by(|a, b| {
            b.online
                .cmp(&a.online)
                .then_with(|| a.username.to_lowercase().cmp(&b.username.to_lowercase()))
        });
    }

    fn process_network_events(&mut self, ctx: &egui::Context) {
        let mut pending = Vec::new();
        if let Some(ref rx) = self.in_rx {
            while let Ok(item) = rx.try_recv() {
                pending.push(item);
            }
        }

        for item in pending {
            match item {
                NetEvent::Disconnected(reason) => {
                    self.connecting = false;
                    self.out_tx = None;
                    self.in_rx = None;
                    self.current_user = None;
                    self.auth_error = Some(reason);
                }
                NetEvent::Event(ev) => match ev {
                    ServerEvent::AuthSuccess {
                        username,
                        users,
                        chats,
                    } => {
                        self.connecting = false;
                        self.auth_error = None;
                        self.password_input.clear();
                        self.password_confirm.clear();
                        self.current_user = Some(username);
                        self.users = users;
                        self.sort_users();
                        self.chats = chats;
                        self.messages_by_chat.clear();
                        self.unread_by_chat.clear();

                        if let Some(first_id) = self.chats.first().map(|c| c.id.clone()) {
                            self.select_chat(first_id);
                        }
                    }
                    ServerEvent::AuthError { message } => {
                        self.connecting = false;
                        self.out_tx = None;
                        self.in_rx = None;
                        self.auth_error = Some(message);
                    }
                    ServerEvent::Error { message } => {
                        self.status_notice = Some(message);
                    }
                    ServerEvent::UsersList { users } => {
                        self.users = users;
                        self.sort_users();
                    }
                    ServerEvent::PresenceUpdate { username, online } => {
                        if let Some(u) = self.users.iter_mut().find(|u| u.username == username) {
                            u.online = online;
                        } else {
                            self.users.push(UserInfo { username, online });
                        }
                        self.sort_users();
                    }
                    ServerEvent::ChatCreated { chat, auto_select } => {
                        let chat_id = chat.id.clone();
                        if let Some(existing) = self.chats.iter_mut().find(|c| c.id == chat_id) {
                            *existing = chat;
                        } else {
                            self.chats.push(chat);
                        }
                        if auto_select {
                            self.sidebar_tab = SidebarTab::Chats;
                            self.select_chat(chat_id);
                        }
                    }
                    ServerEvent::ChatUpdated { chat } => {
                        if let Some(existing) = self.chats.iter_mut().find(|c| c.id == chat.id) {
                            *existing = chat;
                        } else {
                            self.chats.push(chat);
                        }
                    }
                    ServerEvent::ChatHistory { chat_id, messages } => {
                        // Автоматически подгружаем превью фотографий в истории
                        let images_to_load: Vec<MediaAttachment> = messages
                            .iter()
                            .filter_map(|m| m.attachment.as_ref())
                            .filter(|a| a.kind == MediaKind::Image)
                            .cloned()
                            .collect();
                        self.messages_by_chat.insert(chat_id, messages);
                        for att in images_to_load {
                            self.request_media(&att, DownloadAction::CacheOnly, ctx);
                        }
                    }
                    ServerEvent::NewMessage { message } => {
                        let chat_id = message.chat_id.clone();
                        let preview = if let Some(ref att) = message.attachment {
                            let tag = match att.kind {
                                MediaKind::Image => "[Фото]",
                                MediaKind::Video => "[Видео]",
                            };
                            if message.text.trim().is_empty() {
                                format!("{}: {} {}", message.sender, tag, att.file_name)
                            } else {
                                format!("{}: {} {}", message.sender, tag, message.text)
                            }
                        } else {
                            format!("{}: {}", message.sender, message.text)
                        };

                        if let Some(chat) = self.chats.iter_mut().find(|c| c.id == chat_id) {
                            chat.last_message = Some(preview);
                            chat.last_time = Some(message.timestamp.clone());
                        }

                        let is_selected = self
                            .selected_chat_id
                            .as_deref()
                            .map(|id| id == chat_id.as_str())
                            .unwrap_or(false);
                        if !is_selected {
                            *self.unread_by_chat.entry(chat_id.clone()).or_insert(0) += 1;
                        }

                        let img_att = message
                            .attachment
                            .as_ref()
                            .filter(|a| a.kind == MediaKind::Image)
                            .cloned();

                        self.messages_by_chat
                            .entry(chat_id)
                            .or_default()
                            .push(message);

                        if let Some(att) = img_att {
                            self.request_media(&att, DownloadAction::CacheOnly, ctx);
                        }
                    }
                    ServerEvent::MediaDownloadStart {
                        media_id,
                        file_name,
                        kind,
                        total_size,
                    } => {
                        self.downloading_media.insert(
                            media_id,
                            MediaDownloadBuffer {
                                file_name,
                                kind,
                                total_size,
                                bytes: Vec::with_capacity(total_size as usize),
                            },
                        );
                    }
                    ServerEvent::MediaDownloadChunk { media_id, data_b64 } => {
                        if let Some(buf) = self.downloading_media.get_mut(&media_id) {
                            if let Ok(chunk) = base64_decode(&data_b64) {
                                buf.bytes.extend_from_slice(&chunk);
                            }
                        }
                    }
                    ServerEvent::MediaDownloadEnd { media_id } => {
                        if let Some(buf) = self.downloading_media.remove(&media_id) {
                            let _ = fs::create_dir_all(&self.media_cache_dir);
                            let cache_path = self.cache_file_path(&media_id, &buf.file_name);
                            if fs::write(&cache_path, &buf.bytes).is_ok() {
                                self.cached_files
                                    .insert(media_id.clone(), cache_path.clone());
                            }

                            if buf.kind == MediaKind::Image {
                                self.decode_and_store_texture(&media_id, &buf.bytes, ctx);
                            }

                            let action = self
                                .download_actions
                                .remove(&media_id)
                                .unwrap_or(DownloadAction::CacheOnly);

                            let att = MediaAttachment {
                                media_id,
                                file_name: buf.file_name,
                                kind: buf.kind,
                                size_bytes: buf.bytes.len() as u64,
                            };
                            self.perform_cached_action(&att, &cache_path, action, ctx);
                        }
                    }
                },
            }
        }
    }

    fn render_auth_screen(&mut self, ctx: &egui::Context) {
        let pal = self.theme.palette();

        egui::TopBottomPanel::top("auth_top")
            .exact_height(42.0)
            .show(ctx, |ui| {
                ui.add_space(6.0);
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    self.render_theme_selector(ctx, ui, "auth_theme_selector");
                });
            });

        egui::CentralPanel::default().show(ctx, |ui| {
            let avail = ui.available_size();
            let top_pad = ((avail.y - 500.0) * 0.38).max(16.0);
            ui.add_space(top_pad);

            ui.vertical_centered(|ui| {
                egui::Frame::none()
                    .fill(pal.window_bg)
                    .stroke(egui::Stroke::new(1.2, pal.card_border))
                    .rounding(egui::Rounding::same(14.0))
                    .inner_margin(egui::Margin::symmetric(28.0, 22.0))
                    .show(ui, |ui| {
                        ui.set_width(360.0);

                        ui.vertical_centered(|ui| {
                            ui.add(
                                egui::Image::from_texture((
                                    self.logo_texture.id(),
                                    egui::vec2(86.0, 86.0),
                                ))
                                .rounding(egui::Rounding::same(16.0)),
                            );
                            ui.add_space(8.0);
                            ui.label(
                                egui::RichText::new("ZemaMassage")
                                    .size(26.0)
                                    .strong()
                                    .color(pal.accent),
                            );
                            ui.label(
                                egui::RichText::new("WebSocket мессенджер • Фото • Видео • Темы")
                                    .size(13.0)
                                    .color(pal.text_secondary),
                            );
                        });

                        ui.add_space(14.0);

                        ui.horizontal(|ui| {
                            if ui
                                .add_sized(
                                    [174.0, 32.0],
                                    egui::SelectableLabel::new(
                                        self.auth_tab == AuthTab::Login,
                                        egui::RichText::new("Вход").size(15.0),
                                    ),
                                )
                                .clicked()
                            {
                                self.auth_tab = AuthTab::Login;
                                self.auth_error = None;
                            }
                            if ui
                                .add_sized(
                                    [174.0, 32.0],
                                    egui::SelectableLabel::new(
                                        self.auth_tab == AuthTab::Register,
                                        egui::RichText::new("Регистрация").size(15.0),
                                    ),
                                )
                                .clicked()
                            {
                                self.auth_tab = AuthTab::Register;
                                self.auth_error = None;
                            }
                        });

                        ui.add_space(12.0);

                        ui.label(egui::RichText::new("Адрес WebSocket-сервера:").color(pal.text_primary));
                        ui.add(
                            egui::TextEdit::singleline(&mut self.server_addr)
                                .desired_width(f32::INFINITY)
                                .hint_text("127.0.0.1:9001"),
                        );

                        ui.add_space(8.0);
                        ui.label(egui::RichText::new("Логин:").color(pal.text_primary));
                        let user_resp = ui.add(
                            egui::TextEdit::singleline(&mut self.username_input)
                                .desired_width(f32::INFINITY)
                                .hint_text("Придумайте или введите логин"),
                        );

                        ui.add_space(8.0);
                        ui.label(egui::RichText::new("Пароль:").color(pal.text_primary));
                        let pass_resp = ui.add(
                            egui::TextEdit::singleline(&mut self.password_input)
                                .password(true)
                                .desired_width(f32::INFINITY)
                                .hint_text("Минимум 3 символа"),
                        );

                        let mut submit_enter = (user_resp.lost_focus() || pass_resp.lost_focus())
                            && ui.input(|i| i.key_pressed(egui::Key::Enter));

                        if self.auth_tab == AuthTab::Register {
                            ui.add_space(8.0);
                            ui.label(egui::RichText::new("Повторите пароль:").color(pal.text_primary));
                            let conf_resp = ui.add(
                                egui::TextEdit::singleline(&mut self.password_confirm)
                                    .password(true)
                                    .desired_width(f32::INFINITY)
                                    .hint_text("Повторите пароль"),
                            );
                            if conf_resp.lost_focus()
                                && ui.input(|i| i.key_pressed(egui::Key::Enter))
                            {
                                submit_enter = true;
                            }
                        }

                        if let Some(ref err) = self.auth_error {
                            ui.add_space(10.0);
                            ui.label(
                                egui::RichText::new(err)
                                    .color(pal.error_text)
                                    .size(13.5),
                            );
                        }

                        ui.add_space(14.0);
                        let btn_text = if self.connecting {
                            "Подключение..."
                        } else if self.auth_tab == AuthTab::Login {
                            "Войти"
                        } else {
                            "Зарегистрироваться"
                        };

                        let btn = egui::Button::new(
                            egui::RichText::new(btn_text)
                                .size(15.0)
                                .strong()
                                .color(pal.accent_text),
                        )
                        .fill(pal.accent)
                        .min_size(egui::vec2(360.0, 36.0));

                        if ui.add_enabled(!self.connecting, btn).clicked()
                            || (submit_enter && !self.connecting)
                        {
                            self.start_auth(ctx);
                        }
                    });
            });
        });
    }

    fn render_main_screen(&mut self, ctx: &egui::Context) {
        let me = match self.current_user.clone() {
            Some(u) => u,
            None => return,
        };

        // Обработка перетаскивания (Drag-and-Drop) фото и видео прямо в окно чата
        let dropped: Vec<PathBuf> = ctx.input(|i| {
            i.raw
                .dropped_files
                .iter()
                .filter_map(|f| f.path.clone())
                .collect()
        });
        if let Some(first_path) = dropped.into_iter().next() {
            self.attach_path(first_path);
        }

        let pal = self.theme.palette();
        let online_count = self.users.iter().filter(|u| u.online).count();

        // Верхняя панель
        egui::TopBottomPanel::top("top_bar")
            .exact_height(50.0)
            .show(ctx, |ui| {
                ui.add_space(5.0);
                ui.horizontal(|ui| {
                    ui.add(
                        egui::Image::from_texture((
                            self.logo_texture.id(),
                            egui::vec2(30.0, 30.0),
                        ))
                        .rounding(egui::Rounding::same(6.0)),
                    );
                    ui.label(
                        egui::RichText::new("ZemaMassage")
                            .size(16.0)
                            .strong()
                            .color(pal.accent),
                    );
                    ui.separator();
                    draw_status_dot(ui, true, 5.0, pal);
                    ui.label(
                        egui::RichText::new(&me)
                            .size(15.0)
                            .strong()
                            .color(pal.text_primary),
                    );
                    ui.label(
                        egui::RichText::new(format!(" • {} онлайн", online_count))
                            .size(13.0)
                            .color(pal.text_secondary),
                    );

                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("Выйти").clicked() {
                            self.logout();
                        }
                        if ui
                            .add(
                                egui::Button::new(
                                    egui::RichText::new("+ Новый чат")
                                        .strong()
                                        .color(pal.accent_text),
                                )
                                .fill(pal.accent),
                            )
                            .clicked()
                        {
                            self.show_create_group = true;
                            self.new_group_title.clear();
                            self.new_group_filter.clear();
                            self.new_group_selected.clear();
                        }
                        self.render_theme_selector(ctx, ui, "main_theme_selector");
                    });
                });
            });

        // Боковая панель
        egui::SidePanel::left("sidebar")
            .default_width(300.0)
            .width_range(240.0..=400.0)
            .show(ctx, |ui| {
                ui.add_space(8.0);

                ui.horizontal(|ui| {
                    let prev_q = self.search_query.clone();
                    ui.add(
                        egui::TextEdit::singleline(&mut self.search_query)
                            .hint_text("Поиск чатов и пользователей...")
                            .desired_width(ui.available_width() - 28.0),
                    );
                    if !self.search_query.is_empty() && ui.button("x").clicked() {
                        self.search_query.clear();
                    }
                    if self.search_query != prev_q {
                        self.send_req(ClientRequest::SearchUsers {
                            query: String::new(),
                        });
                    }
                });

                ui.add_space(6.0);

                ui.horizontal(|ui| {
                    let half = (ui.available_width() - 8.0) / 2.0;
                    if ui
                        .add_sized(
                            [half, 28.0],
                            egui::SelectableLabel::new(
                                self.sidebar_tab == SidebarTab::Chats,
                                format!("Чаты ({})", self.chats.len()),
                            ),
                        )
                        .clicked()
                    {
                        self.sidebar_tab = SidebarTab::Chats;
                    }
                    if ui
                        .add_sized(
                            [half, 28.0],
                            egui::SelectableLabel::new(
                                self.sidebar_tab == SidebarTab::Users,
                                format!("Пользователи ({})", self.users.len()),
                            ),
                        )
                        .clicked()
                    {
                        self.sidebar_tab = SidebarTab::Users;
                        self.send_req(ClientRequest::SearchUsers {
                            query: String::new(),
                        });
                    }
                });

                ui.separator();

                let q = self.search_query.trim().to_lowercase();
                let mut chat_to_select: Option<String> = None;
                let mut dm_target: Option<String> = None;

                egui::ScrollArea::vertical()
                    .id_source("sidebar_scroll")
                    .show(ui, |ui| match self.sidebar_tab {
                        SidebarTab::Chats => {
                            let chats_snapshot = self.chats.clone();
                            for chat in &chats_snapshot {
                                if !q.is_empty() && !chat.title.to_lowercase().contains(&q) {
                                    continue;
                                }

                                let is_selected = self
                                    .selected_chat_id
                                    .as_deref()
                                    .map(|id| id == chat.id.as_str())
                                    .unwrap_or(false);
                                let unread = self.unread_by_chat.get(&chat.id).copied().unwrap_or(0);

                                let fill = if is_selected {
                                    pal.card_selected_bg
                                } else {
                                    pal.card_bg
                                };

                                let resp = egui::Frame::none()
                                    .fill(fill)
                                    .stroke(egui::Stroke::new(
                                        if is_selected { 1.0 } else { 0.5 },
                                        if is_selected {
                                            pal.accent
                                        } else {
                                            pal.card_border
                                        },
                                    ))
                                    .rounding(egui::Rounding::same(8.0))
                                    .inner_margin(egui::Margin::symmetric(10.0, 8.0))
                                    .show(ui, |ui| {
                                        ui.set_width(ui.available_width());
                                        ui.horizontal(|ui| {
                                            if chat.kind == ChatKind::Direct {
                                                let other = chat
                                                    .members
                                                    .iter()
                                                    .find(|m| m.as_str() != me.as_str())
                                                    .map(String::as_str)
                                                    .unwrap_or(me.as_str());
                                                let is_on = self.is_user_online(other);
                                                draw_status_dot(ui, is_on, 4.5, pal);
                                            } else {
                                                ui.label(
                                                    egui::RichText::new("[#]")
                                                        .color(pal.secondary_accent)
                                                        .strong(),
                                                );
                                            }

                                            ui.label(
                                                egui::RichText::new(&chat.title)
                                                    .size(14.5)
                                                    .strong()
                                                    .color(pal.text_primary),
                                            );

                                            ui.with_layout(
                                                egui::Layout::right_to_left(egui::Align::Center),
                                                |ui| {
                                                    if unread > 0 {
                                                        egui::Frame::none()
                                                            .fill(pal.accent)
                                                            .rounding(egui::Rounding::same(10.0))
                                                            .inner_margin(egui::Margin::symmetric(6.0, 1.0))
                                                            .show(ui, |ui| {
                                                                ui.label(
                                                                    egui::RichText::new(unread.to_string())
                                                                        .size(11.5)
                                                                        .strong()
                                                                        .color(pal.accent_text),
                                                                );
                                                            });
                                                    }
                                                    if let Some(ref ts) = chat.last_time {
                                                        ui.label(
                                                            egui::RichText::new(ts)
                                                                .size(11.5)
                                                                .color(pal.text_muted),
                                                        );
                                                    }
                                                },
                                            );
                                        });

                                        if let Some(ref preview) = chat.last_message {
                                            let short = truncate_chars(preview, 34);
                                            ui.label(
                                                egui::RichText::new(short)
                                                    .size(12.5)
                                                    .color(pal.text_secondary),
                                            );
                                        } else {
                                            ui.label(
                                                egui::RichText::new("Нет сообщений")
                                                    .size(12.0)
                                                    .italics()
                                                    .color(pal.text_muted),
                                            );
                                        }
                                    })
                                    .response
                                    .interact(egui::Sense::click());

                                if resp.clicked() {
                                    chat_to_select = Some(chat.id.clone());
                                }
                                ui.add_space(4.0);
                            }

                            if !q.is_empty() {
                                let matched: Vec<UserInfo> = self
                                    .users
                                    .iter()
                                    .filter(|u| u.username.to_lowercase().contains(&q))
                                    .cloned()
                                    .collect();
                                if !matched.is_empty() {
                                    ui.add_space(8.0);
                                    ui.label(
                                        egui::RichText::new("Найденные пользователи:")
                                            .size(12.5)
                                            .color(pal.text_secondary),
                                    );
                                    ui.add_space(4.0);
                                    for u in matched {
                                        ui.horizontal(|ui| {
                                            draw_status_dot(ui, u.online, 4.5, pal);
                                            ui.label(
                                                egui::RichText::new(&u.username)
                                                    .color(pal.text_primary),
                                            );
                                            ui.with_layout(
                                                egui::Layout::right_to_left(egui::Align::Center),
                                                |ui| {
                                                    if ui.small_button("Написать").clicked() {
                                                        dm_target = Some(u.username.clone());
                                                    }
                                                },
                                            );
                                        });
                                        ui.add_space(2.0);
                                    }
                                }
                            }
                        }

                        SidebarTab::Users => {
                            let users_snapshot = self.users.clone();
                            let mut shown = 0usize;
                            for user in &users_snapshot {
                                if !q.is_empty() && !user.username.to_lowercase().contains(&q) {
                                    continue;
                                }
                                shown += 1;

                                egui::Frame::none()
                                    .fill(pal.card_bg)
                                    .stroke(egui::Stroke::new(0.5, pal.card_border))
                                    .rounding(egui::Rounding::same(8.0))
                                    .inner_margin(egui::Margin::symmetric(10.0, 7.0))
                                    .show(ui, |ui| {
                                        ui.set_width(ui.available_width());
                                        ui.horizontal(|ui| {
                                            draw_status_dot(ui, user.online, 4.5, pal);
                                            ui.vertical(|ui| {
                                                let name_label = if user.username == me {
                                                    format!("{} (вы)", user.username)
                                                } else {
                                                    user.username.clone()
                                                };
                                                ui.label(
                                                    egui::RichText::new(name_label)
                                                        .size(14.0)
                                                        .strong()
                                                        .color(pal.text_primary),
                                                );
                                                let (st_text, st_color) = if user.online {
                                                    ("В сети", pal.online_dot)
                                                } else {
                                                    ("Не в сети", pal.text_muted)
                                                };
                                                ui.label(
                                                    egui::RichText::new(st_text)
                                                        .size(12.0)
                                                        .color(st_color),
                                                );
                                            });

                                            ui.with_layout(
                                                egui::Layout::right_to_left(egui::Align::Center),
                                                |ui| {
                                                    if ui.button("Написать").clicked() {
                                                        dm_target = Some(user.username.clone());
                                                    }
                                                },
                                            );
                                        });
                                    });
                                ui.add_space(4.0);
                            }

                            if shown == 0 {
                                ui.label(
                                    egui::RichText::new("Пользователи не найдены.")
                                        .color(pal.text_muted),
                                );
                            }
                        }
                    });

                if let Some(cid) = chat_to_select {
                    self.select_chat(cid);
                }
                if let Some(target) = dm_target {
                    self.send_req(ClientRequest::CreateDirectChat {
                        target_username: target,
                    });
                }
            });

        // Центральная область активного чата
        let mut media_actions_queue: Vec<(MediaAttachment, DownloadAction)> = Vec::new();
        let mut open_preview: Option<(String, String)> = None;

        egui::CentralPanel::default().show(ctx, |ui| {
            let active_chat = self
                .selected_chat_id
                .as_deref()
                .and_then(|id| self.chats.iter().find(|c| c.id == id))
                .cloned();

            let Some(chat) = active_chat else {
                ui.centered_and_justified(|ui| {
                    ui.label(
                        egui::RichText::new("Выберите чат слева или найдите пользователя, чтобы начать общение")
                            .size(15.0)
                            .color(pal.text_muted),
                    );
                });
                return;
            };

            // Шапка активного чата
            egui::Frame::none()
                .fill(pal.window_bg)
                .stroke(egui::Stroke::new(0.8, pal.card_border))
                .inner_margin(egui::Margin::symmetric(12.0, 8.0))
                .rounding(egui::Rounding::same(8.0))
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    ui.horizontal(|ui| {
                        ui.vertical(|ui| {
                            ui.label(
                                egui::RichText::new(&chat.title)
                                    .size(16.5)
                                    .strong()
                                    .color(pal.secondary_accent),
                            );
                            match chat.kind {
                                ChatKind::Direct => {
                                    let other = chat
                                        .members
                                        .iter()
                                        .find(|m| m.as_str() != me.as_str())
                                        .map(String::as_str)
                                        .unwrap_or(me.as_str());
                                    let online = self.is_user_online(other);
                                    ui.horizontal(|ui| {
                                        draw_status_dot(ui, online, 4.0, pal);
                                        let (lbl, col) = if online {
                                            ("В сети", pal.online_dot)
                                        } else {
                                            ("Не в сети", pal.text_muted)
                                        };
                                        ui.label(egui::RichText::new(lbl).size(12.5).color(col));
                                    });
                                }
                                ChatKind::Group => {
                                    let online_in_group = chat
                                        .members
                                        .iter()
                                        .filter(|m| self.is_user_online(m))
                                        .count();
                                    ui.label(
                                        egui::RichText::new(format!(
                                            "Групповой чат • Участников: {} • В сети: {} ({})",
                                            chat.members.len(),
                                            online_in_group,
                                            chat.members.join(", ")
                                        ))
                                        .size(12.5)
                                        .color(pal.text_secondary),
                                    );
                                }
                            }
                        });

                        if chat.kind == ChatKind::Group {
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui.button("+ Участник").clicked() {
                                        self.show_add_member = true;
                                    }
                                },
                            );
                        }
                    });
                });

            if let Some(ref notice) = self.status_notice {
                ui.add_space(4.0);
                ui.label(
                    egui::RichText::new(notice)
                        .size(13.0)
                        .color(pal.secondary_accent),
                );
            }

            ui.add_space(6.0);

            // Вычисляем запас высоты под вложение, панель эмодзи и строку ввода
            let mut bottom_reserve = 56.0;
            if self.pending_attachment.is_some() {
                bottom_reserve += 36.0;
            }
            if self.show_emoji_picker {
                bottom_reserve += 136.0;
            }
            let messages_height = (ui.available_height() - bottom_reserve).max(120.0);

            let msgs = self
                .messages_by_chat
                .get(&chat.id)
                .cloned()
                .unwrap_or_default();

            egui::ScrollArea::vertical()
                .id_source(format!("chat_messages_{}", chat.id))
                .max_height(messages_height)
                .stick_to_bottom(true)
                .show(ui, |ui| {
                    ui.set_width(ui.available_width());
                    if msgs.is_empty() {
                        ui.add_space(24.0);
                        ui.vertical_centered(|ui| {
                            ui.label(
                                egui::RichText::new(
                                    "Сообщений пока нет. Напишите, отправьте фото/видео или смайлик!",
                                )
                                .size(14.0)
                                .color(pal.text_muted),
                            );
                        });
                    }

                    let max_bubble_w = (ui.available_width() * 0.72).max(240.0);
                    for msg in &msgs {
                        let is_mine = msg.sender == me;
                        let bubble_fill = if is_mine {
                            pal.my_bubble_bg
                        } else {
                            pal.other_bubble_bg
                        };
                        let bubble_border = if is_mine {
                            pal.my_bubble_border
                        } else {
                            pal.other_bubble_border
                        };

                        let layout = if is_mine {
                            egui::Layout::right_to_left(egui::Align::TOP)
                        } else {
                            egui::Layout::left_to_right(egui::Align::TOP)
                        };

                        ui.with_layout(layout, |ui| {
                            egui::Frame::none()
                                .fill(bubble_fill)
                                .stroke(egui::Stroke::new(0.8, bubble_border))
                                .rounding(egui::Rounding::same(10.0))
                                .inner_margin(egui::Margin::symmetric(12.0, 8.0))
                                .show(ui, |ui| {
                                    ui.set_max_width(max_bubble_w);
                                    ui.with_layout(
                                        egui::Layout::top_down(egui::Align::LEFT),
                                        |ui| {
                                            ui.horizontal(|ui| {
                                                let sender_color = if is_mine {
                                                    pal.accent
                                                } else {
                                                    pal.secondary_accent
                                                };
                                                ui.label(
                                                    egui::RichText::new(&msg.sender)
                                                        .size(12.5)
                                                        .strong()
                                                        .color(sender_color),
                                                );
                                                ui.label(
                                                    egui::RichText::new(&msg.timestamp)
                                                        .size(11.5)
                                                        .color(pal.text_muted),
                                                );
                                            });

                                            // Вложение (фото или видео)
                                            if let Some(ref att) = msg.attachment {
                                                ui.add_space(4.0);
                                                match att.kind {
                                                    MediaKind::Image => {
                                                        if let Some(tex) =
                                                            self.image_textures.get(&att.media_id)
                                                        {
                                                            let raw = tex.size_vec2();
                                                            let scale = (280.0 / raw.x.max(1.0))
                                                                .min(220.0 / raw.y.max(1.0))
                                                                .min(1.0);
                                                            let disp = raw * scale;
                                                            let img_resp = ui
                                                                .add(
                                                                    egui::Image::from_texture((
                                                                        tex.id(),
                                                                        disp,
                                                                    ))
                                                                    .rounding(
                                                                        egui::Rounding::same(8.0),
                                                                    ),
                                                                )
                                                                .interact(egui::Sense::click());
                                                            if img_resp.clicked() {
                                                                open_preview = Some((
                                                                    att.media_id.clone(),
                                                                    att.file_name.clone(),
                                                                ));
                                                            }
                                                        } else if let Some(dl) =
                                                            self.downloading_media.get(&att.media_id)
                                                        {
                                                            let pct = if dl.total_size > 0 {
                                                                (dl.bytes.len() as u64 * 100)
                                                                    / dl.total_size
                                                            } else {
                                                                0
                                                            };
                                                            ui.label(
                                                                egui::RichText::new(format!(
                                                                    "📷 Загрузка фото {} ({}%)...",
                                                                    att.file_name, pct
                                                                ))
                                                                .size(13.0)
                                                                .color(pal.text_secondary),
                                                            );
                                                        } else {
                                                            ui.label(
                                                                egui::RichText::new(format!(
                                                                    "📷 Фото: {} ({})",
                                                                    att.file_name,
                                                                    format_bytes(att.size_bytes)
                                                                ))
                                                                .size(13.0)
                                                                .color(pal.text_primary),
                                                            );
                                                        }

                                                        ui.add_space(2.0);
                                                        ui.horizontal(|ui| {
                                                            ui.label(
                                                                egui::RichText::new(format!(
                                                                    "{} • {}",
                                                                    truncate_chars(&att.file_name, 22),
                                                                    format_bytes(att.size_bytes)
                                                                ))
                                                                .size(11.5)
                                                                .color(pal.text_muted),
                                                            );
                                                            if ui.small_button("Открыть").clicked() {
                                                                media_actions_queue.push((
                                                                    att.clone(),
                                                                    DownloadAction::OpenExternal,
                                                                ));
                                                            }
                                                            if ui.small_button("Сохранить").clicked() {
                                                                media_actions_queue.push((
                                                                    att.clone(),
                                                                    DownloadAction::SaveToDownloads,
                                                                ));
                                                            }
                                                        });
                                                    }
                                                    MediaKind::Video => {
                                                        egui::Frame::none()
                                                            .fill(pal.window_bg)
                                                            .stroke(egui::Stroke::new(
                                                                0.8,
                                                                pal.secondary_accent,
                                                            ))
                                                            .rounding(egui::Rounding::same(8.0))
                                                            .inner_margin(egui::Margin::symmetric(
                                                                10.0, 8.0,
                                                            ))
                                                            .show(ui, |ui| {
                                                                ui.horizontal(|ui| {
                                                                    ui.label(
                                                                        egui::RichText::new("🎬")
                                                                            .size(22.0)
                                                                            .color(pal.accent),
                                                                    );
                                                                    ui.vertical(|ui| {
                                                                        ui.label(
                                                                            egui::RichText::new(
                                                                                truncate_chars(
                                                                                    &att.file_name,
                                                                                    28,
                                                                                ),
                                                                            )
                                                                            .size(13.5)
                                                                            .strong()
                                                                            .color(pal.text_primary),
                                                                        );
                                                                        let info_line = if let Some(dl) =
                                                                            self.downloading_media
                                                                                .get(&att.media_id)
                                                                        {
                                                                            let pct = if dl.total_size > 0 {
                                                                                (dl.bytes.len() as u64
                                                                                    * 100)
                                                                                    / dl.total_size
                                                                            } else {
                                                                                0
                                                                            };
                                                                            format!(
                                                                                "Загрузка видео... {}%",
                                                                                pct
                                                                            )
                                                                        } else {
                                                                            format!(
                                                                                "Видео • {}",
                                                                                format_bytes(
                                                                                    att.size_bytes
                                                                                )
                                                                            )
                                                                        };
                                                                        ui.label(
                                                                            egui::RichText::new(
                                                                                info_line,
                                                                            )
                                                                            .size(12.0)
                                                                            .color(
                                                                                pal.text_secondary,
                                                                            ),
                                                                        );
                                                                    });
                                                                });
                                                                ui.add_space(4.0);
                                                                ui.horizontal(|ui| {
                                                                    if ui
                                                                        .add(
                                                                            egui::Button::new(
                                                                                egui::RichText::new(
                                                                                    "▶ Смотреть видео",
                                                                                )
                                                                                .strong()
                                                                                .color(
                                                                                    pal.accent_text,
                                                                                ),
                                                                            )
                                                                            .fill(pal.accent),
                                                                        )
                                                                        .clicked()
                                                                    {
                                                                        media_actions_queue.push((
                                                                            att.clone(),
                                                                            DownloadAction::OpenExternal,
                                                                        ));
                                                                    }
                                                                    if ui
                                                                        .button("Сохранить")
                                                                        .clicked()
                                                                    {
                                                                        media_actions_queue.push((
                                                                            att.clone(),
                                                                            DownloadAction::SaveToDownloads,
                                                                        ));
                                                                    }
                                                                });
                                                            });
                                                    }
                                                }
                                            }

                                            // Текст сообщения / подпись к медиа
                                            if !msg.text.is_empty() {
                                                ui.add_space(3.0);
                                                ui.label(
                                                    egui::RichText::new(&msg.text)
                                                        .size(14.5)
                                                        .color(pal.text_primary),
                                                );
                                            }
                                        },
                                    );
                                });
                        });
                        ui.add_space(6.0);
                    }
                });

            // Панель выбора смайликов
            if self.show_emoji_picker {
                ui.add_space(4.0);
                egui::Frame::none()
                    .fill(pal.window_bg)
                    .stroke(egui::Stroke::new(0.8, pal.card_border))
                    .rounding(egui::Rounding::same(8.0))
                    .inner_margin(egui::Margin::symmetric(10.0, 6.0))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            ui.selectable_value(
                                &mut self.emoji_category,
                                EmojiCategory::Faces,
                                "😀 Эмоции",
                            );
                            ui.selectable_value(
                                &mut self.emoji_category,
                                EmojiCategory::Gestures,
                                "👍 Жесты",
                            );
                            ui.selectable_value(
                                &mut self.emoji_category,
                                EmojiCategory::Symbols,
                                "🔥 Символы",
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui.small_button("Закрыть").clicked() {
                                        self.show_emoji_picker = false;
                                    }
                                },
                            );
                        });
                        ui.add_space(4.0);
                        let list = match self.emoji_category {
                            EmojiCategory::Faces => EMOJI_FACES,
                            EmojiCategory::Gestures => EMOJI_GESTURES,
                            EmojiCategory::Symbols => EMOJI_SYMBOLS,
                        };
                        ui.horizontal_wrapped(|ui| {
                            for &em in list {
                                if ui
                                    .add(
                                        egui::Button::new(egui::RichText::new(em).size(18.0))
                                            .min_size(egui::vec2(34.0, 30.0)),
                                    )
                                    .clicked()
                                {
                                    self.message_input.push_str(em);
                                }
                            }
                        });
                    });
            }

            // Полоска прикреплённого фото или видео перед отправкой
            if let Some(att) = self.pending_attachment.clone() {
                ui.add_space(4.0);
                egui::Frame::none()
                    .fill(pal.card_selected_bg)
                    .stroke(egui::Stroke::new(0.8, pal.accent))
                    .rounding(egui::Rounding::same(6.0))
                    .inner_margin(egui::Margin::symmetric(10.0, 5.0))
                    .show(ui, |ui| {
                        ui.horizontal(|ui| {
                            let tag = match att.kind {
                                MediaKind::Image => "📷 Фото",
                                MediaKind::Video => "🎬 Видео",
                            };
                            ui.label(
                                egui::RichText::new(format!(
                                    "Прикреплено ({}): {} ({})",
                                    tag,
                                    att.file_name,
                                    format_bytes(att.size_bytes)
                                ))
                                .size(13.0)
                                .color(pal.text_primary),
                            );
                            ui.with_layout(
                                egui::Layout::right_to_left(egui::Align::Center),
                                |ui| {
                                    if ui.small_button("Убрать").clicked() {
                                        self.pending_attachment = None;
                                    }
                                },
                            );
                        });
                    });
            }

            ui.separator();

            // Нижняя панель ввода: [Фото/Видео] [😀] [Текст] [Отправить]
            let mut should_send = false;
            ui.horizontal(|ui| {
                let attach_label = if self.file_picker_rx.is_some() {
                    "Выбор..."
                } else {
                    "📎 Фото/Видео"
                };
                if ui
                    .add_enabled(
                        self.file_picker_rx.is_none(),
                        egui::Button::new(attach_label).min_size(egui::vec2(106.0, 28.0)),
                    )
                    .clicked()
                {
                    self.open_file_picker(ctx);
                }

                let emoji_btn = egui::Button::new(egui::RichText::new("😀").size(16.0))
                    .min_size(egui::vec2(36.0, 28.0));
                if ui.add(emoji_btn).clicked() {
                    self.show_emoji_picker = !self.show_emoji_picker;
                }

                let input_w = (ui.available_width() - 110.0).max(120.0);
                let hint = if self.pending_attachment.is_some() {
                    "Подпись к фото/видео (необязательно) и Enter..."
                } else {
                    "Сообщение (или перетащите фото/видео в окно)..."
                };
                let resp = ui.add(
                    egui::TextEdit::singleline(&mut self.message_input)
                        .hint_text(hint)
                        .desired_width(input_w),
                );
                if resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                    should_send = true;
                    resp.request_focus();
                }

                let send_btn = egui::Button::new(
                    egui::RichText::new("Отправить")
                        .strong()
                        .color(pal.accent_text),
                )
                .fill(pal.accent);
                if ui.add_sized([98.0, 28.0], send_btn).clicked() {
                    should_send = true;
                }
            });

            if should_send {
                self.send_current_message(chat.id.clone());
            }
        });

        for (att, action) in media_actions_queue {
            self.request_media(&att, action, ctx);
        }
        if let Some(prev) = open_preview {
            self.preview_image_id = Some(prev);
        }

        // Модальное окно полноразмерного просмотра фото
        if let Some((media_id, file_name)) = self.preview_image_id.clone() {
            let mut open = true;
            let mut external_click = false;
            egui::Window::new(format!("Просмотр фото: {}", file_name))
                .open(&mut open)
                .collapsible(false)
                .resizable(true)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ctx, |ui| {
                    if let Some(tex) = self.image_textures.get(&media_id) {
                        let raw = tex.size_vec2();
                        let scale = (760.0 / raw.x.max(1.0)).min(520.0 / raw.y.max(1.0)).min(1.0);
                        ui.add(
                            egui::Image::from_texture((tex.id(), raw * scale))
                                .rounding(egui::Rounding::same(8.0)),
                        );
                    }
                    ui.add_space(6.0);
                    ui.horizontal(|ui| {
                        if ui.button("Открыть в системном просмотрщике").clicked() {
                            external_click = true;
                        }
                    });
                });
            if external_click {
                if let Some(path) = self.cached_files.get(&media_id) {
                    open_file_externally(path);
                }
            }
            if !open {
                self.preview_image_id = None;
            }
        }

        // Модальное окно создания группового чата
        if self.show_create_group {
            let mut open = self.show_create_group;
            let mut create_clicked = false;

            egui::Window::new("Создать групповой чат")
                .open(&mut open)
                .collapsible(false)
                .resizable(false)
                .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                .show(ctx, |ui| {
                    ui.set_width(340.0);
                    ui.label("Название чата:");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.new_group_title)
                            .hint_text("Например: Проектная команда")
                            .desired_width(f32::INFINITY),
                    );

                    ui.add_space(8.0);
                    ui.label("Выберите участников:");
                    ui.add(
                        egui::TextEdit::singleline(&mut self.new_group_filter)
                            .hint_text("Фильтр по логину...")
                            .desired_width(f32::INFINITY),
                    );
                    ui.add_space(4.0);

                    let filter = self.new_group_filter.trim().to_lowercase();
                    egui::ScrollArea::vertical()
                        .id_source("create_group_users")
                        .max_height(180.0)
                        .show(ui, |ui| {
                            for user in &self.users {
                                if user.username == me {
                                    continue;
                                }
                                if !filter.is_empty()
                                    && !user.username.to_lowercase().contains(&filter)
                                {
                                    continue;
                                }
                                let mut checked = self.new_group_selected.contains(&user.username);
                                ui.horizontal(|ui| {
                                    if ui.checkbox(&mut checked, "").changed() {
                                        if checked {
                                            self.new_group_selected.insert(user.username.clone());
                                        } else {
                                            self.new_group_selected.remove(&user.username);
                                        }
                                    }
                                    draw_status_dot(ui, user.online, 4.0, pal);
                                    ui.label(&user.username);
                                });
                            }
                        });

                    ui.add_space(10.0);
                    ui.horizontal(|ui| {
                        if ui
                            .add(
                                egui::Button::new(
                                    egui::RichText::new("Создать")
                                        .strong()
                                        .color(pal.accent_text),
                                )
                                .fill(pal.accent),
                            )
                            .clicked()
                        {
                            create_clicked = true;
                        }
                        if ui.button("Отмена").clicked() {
                            self.show_create_group = false;
                        }
                    });
                });

            if !open {
                self.show_create_group = false;
            }
            if create_clicked {
                let title = self.new_group_title.trim().to_string();
                if !title.is_empty() {
                    let members: Vec<String> = self.new_group_selected.iter().cloned().collect();
                    self.send_req(ClientRequest::CreateGroupChat { title, members });
                    self.show_create_group = false;
                }
            }
        }

        // Модальное окно добавления участника
        if self.show_add_member {
            let mut open = self.show_add_member;
            let active_chat = self
                .selected_chat_id
                .as_deref()
                .and_then(|id| self.chats.iter().find(|c| c.id == id))
                .cloned();
            let mut user_to_add: Option<(String, String)> = None;

            if let Some(chat) = active_chat {
                egui::Window::new(format!("Добавить в «{}»", chat.title))
                    .open(&mut open)
                    .collapsible(false)
                    .resizable(false)
                    .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
                    .show(ctx, |ui| {
                        ui.set_width(300.0);
                        let candidates: Vec<UserInfo> = self
                            .users
                            .iter()
                            .filter(|u| !chat.members.iter().any(|m| m == &u.username))
                            .cloned()
                            .collect();

                        if candidates.is_empty() {
                            ui.label("Все зарегистрированные пользователи уже в этом чате.");
                        } else {
                            egui::ScrollArea::vertical()
                                .id_source("add_member_scroll")
                                .max_height(200.0)
                                .show(ui, |ui| {
                                    for u in candidates {
                                        ui.horizontal(|ui| {
                                            draw_status_dot(ui, u.online, 4.0, pal);
                                            ui.label(&u.username);
                                            ui.with_layout(
                                                egui::Layout::right_to_left(egui::Align::Center),
                                                |ui| {
                                                    if ui.small_button("Добавить").clicked() {
                                                        user_to_add = Some((
                                                            chat.id.clone(),
                                                            u.username.clone(),
                                                        ));
                                                    }
                                                },
                                            );
                                        });
                                        ui.add_space(3.0);
                                    }
                                });
                        }
                    });
            } else {
                open = false;
            }

            if !open {
                self.show_add_member = false;
            }
            if let Some((chat_id, username)) = user_to_add {
                self.send_req(ClientRequest::AddMemberToGroup { chat_id, username });
                self.show_add_member = false;
            }
        }
    }
}

impl eframe::App for ChatApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.poll_file_picker();
        self.process_network_events(ctx);

        if self.current_user.is_some() {
            self.render_main_screen(ctx);
        } else {
            self.render_auth_screen(ctx);
        }

        ctx.request_repaint_after(Duration::from_millis(120));
    }
}

fn detect_media_kind(path: &Path) -> Option<MediaKind> {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_lowercase();
    match ext.as_str() {
        "png" | "jpg" | "jpeg" | "gif" | "bmp" | "webp" => Some(MediaKind::Image),
        "mp4" | "mkv" | "avi" | "mov" | "webm" | "wmv" | "m4v" => Some(MediaKind::Video),
        _ => None,
    }
}

fn resolve_client_dirs() -> (PathBuf, PathBuf) {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = if manifest_dir.exists() {
        manifest_dir.to_path_buf()
    } else {
        env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
    };
    (root.join("media_cache"), root.join("downloads"))
}

#[cfg(target_os = "windows")]
fn pick_media_file_blocking() -> Option<PathBuf> {
    let script = r#"
Add-Type -AssemblyName System.Windows.Forms
$dlg = New-Object System.Windows.Forms.OpenFileDialog
$dlg.Title = 'Выберите фото или видео для ZemaMassage'
$dlg.Filter = 'Фото и видео|*.png;*.jpg;*.jpeg;*.gif;*.bmp;*.webp;*.mp4;*.mkv;*.avi;*.mov;*.webm;*.wmv|Фото|*.png;*.jpg;*.jpeg;*.gif;*.bmp;*.webp|Видео|*.mp4;*.mkv;*.avi;*.mov;*.webm;*.wmv|Все файлы|*.*'
if ($dlg.ShowDialog() -eq [System.Windows.Forms.DialogResult]::OK) {
    [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
    Write-Output $dlg.FileName
}
"#;
    let output = Command::new("powershell")
        .args([
            "-NoProfile",
            "-STA",
            "-WindowStyle",
            "Hidden",
            "-Command",
            script,
        ])
        .output()
        .ok()?;
    let path_str = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if path_str.is_empty() {
        None
    } else {
        Some(PathBuf::from(path_str))
    }
}

#[cfg(not(target_os = "windows"))]
fn pick_media_file_blocking() -> Option<PathBuf> {
    let output = Command::new("zenity")
        .args(["--file-selection", "--title=Выберите фото или видео"])
        .output()
        .ok()?;
    let path_str = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if path_str.is_empty() {
        None
    } else {
        Some(PathBuf::from(path_str))
    }
}

#[cfg(target_os = "windows")]
fn open_file_externally(path: &Path) {
    let _ = Command::new("explorer").arg(path).spawn();
}

#[cfg(target_os = "macos")]
fn open_file_externally(path: &Path) {
    let _ = Command::new("open").arg(path).spawn();
}

#[cfg(all(not(target_os = "windows"), not(target_os = "macos")))]
fn open_file_externally(path: &Path) {
    let _ = Command::new("xdg-open").arg(path).spawn();
}

fn draw_status_dot(ui: &mut egui::Ui, online: bool, radius: f32, pal: ThemePalette) {
    let size = radius * 2.0 + 3.0;
    let (rect, _) = ui.allocate_exact_size(egui::vec2(size, size), egui::Sense::hover());
    let color = if online {
        pal.online_dot
    } else {
        pal.offline_dot
    };
    ui.painter().circle_filled(rect.center(), radius, color);
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    let count = s.chars().count();
    if count <= max_chars {
        s.to_string()
    } else {
        let cut: String = s.chars().take(max_chars.saturating_sub(1)).collect();
        format!("{}…", cut)
    }
}

fn setup_fonts(ctx: &egui::Context) {
    let mut fonts = egui::FontDefinitions::default();

    // 1. Основной шрифт с поддержкой кириллицы
    let base_candidates = [
        "C:\\Windows\\Fonts\\segoeui.ttf",
        "C:\\Windows\\Fonts\\arial.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/System/Library/Fonts/Supplemental/Arial.ttf",
    ];
    for path in base_candidates {
        if let Ok(bytes) = fs::read(path) {
            fonts.font_data.insert(
                "system_cyrillic".to_owned(),
                egui::FontData::from_owned(bytes),
            );
            if let Some(family) = fonts.families.get_mut(&egui::FontFamily::Proportional) {
                family.insert(0, "system_cyrillic".to_owned());
            }
            if let Some(family) = fonts.families.get_mut(&egui::FontFamily::Monospace) {
                family.push("system_cyrillic".to_owned());
            }
            break;
        }
    }

    // 2. Fallback-шрифты со смайликами и символами (чтобы эмодзи не превращались в квадратики)
    let emoji_candidates = [
        ("win_emoji", "C:\\Windows\\Fonts\\seguiemj.ttf"),
        ("win_symbol", "C:\\Windows\\Fonts\\seguisym.ttf"),
        (
            "linux_symbol",
            "/usr/share/fonts/truetype/noto/NotoSansSymbols2-Regular.ttf",
        ),
    ];
    for (name, path) in emoji_candidates {
        if let Ok(bytes) = fs::read(path) {
            fonts
                .font_data
                .insert(name.to_owned(), egui::FontData::from_owned(bytes));
            if let Some(family) = fonts.families.get_mut(&egui::FontFamily::Proportional) {
                family.push(name.to_owned());
            }
            if let Some(family) = fonts.families.get_mut(&egui::FontFamily::Monospace) {
                family.push(name.to_owned());
            }
        }
    }

    ctx.set_fonts(fonts);
}

fn apply_theme(ctx: &egui::Context, theme: AppTheme) {
    let pal = theme.palette();
    let mut visuals = if pal.is_dark {
        egui::Visuals::dark()
    } else {
        egui::Visuals::light()
    };
    visuals.panel_fill = pal.panel_bg;
    visuals.window_fill = pal.window_bg;
    visuals.window_rounding = egui::Rounding::same(10.0);
    visuals.selection.bg_fill = pal.card_selected_bg;
    visuals.selection.stroke = egui::Stroke::new(1.0, pal.accent);
    ctx.set_visuals(visuals);
}

fn main() -> eframe::Result<()> {
    let window_icon = Arc::new(egui::IconData {
        rgba: ICON_64_RGBA.to_vec(),
        width: 64,
        height: 64,
    });

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1080.0, 720.0])
            .with_min_inner_size([800.0, 580.0])
            .with_icon(window_icon),
        ..Default::default()
    };

    eframe::run_native(
        "ZemaMassage — WebSocket Чат",
        options,
        Box::new(|cc| Box::new(ChatApp::new(cc))),
    )
}
