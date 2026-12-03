use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::io;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use chrono::Local;
use serde::{Deserialize, Serialize};
use tungstenite::{accept, Error as WsError, Message};

pub mod protocol;
use protocol::{
    base64_decode, base64_encode, format_bytes, sanitize_filename, ChatKind, ChatMessage,
    ChatSummary, ClientRequest, MediaAttachment, MediaKind, ServerEvent, UserInfo,
    MAX_MEDIA_BYTES, MEDIA_CHUNK_BYTES,
};

fn default_next_id() -> u64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredUser {
    username: String,
    password_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredChat {
    id: String,
    title: String,
    kind: ChatKind,
    members: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredMedia {
    media_id: String,
    file_name: String,
    stored_file: String,
    kind: MediaKind,
    size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedData {
    users: HashMap<String, StoredUser>,
    chats: HashMap<String, StoredChat>,
    messages: HashMap<String, Vec<ChatMessage>>,
    #[serde(default)]
    media_files: HashMap<String, StoredMedia>,
    #[serde(default = "default_next_id")]
    next_chat_id: u64,
    #[serde(default = "default_next_id")]
    next_message_id: u64,
    #[serde(default = "default_next_id")]
    next_media_id: u64,
}

impl Default for PersistedData {
    fn default() -> Self {
        let mut chats = HashMap::new();
        let mut messages = HashMap::new();
        chats.insert(
            "general".to_string(),
            StoredChat {
                id: "general".to_string(),
                title: "Общий чат".to_string(),
                kind: ChatKind::Group,
                members: Vec::new(),
            },
        );
        messages.insert("general".to_string(), Vec::new());

        Self {
            users: HashMap::new(),
            chats,
            messages,
            media_files: HashMap::new(),
            next_chat_id: 1,
            next_message_id: 1,
            next_media_id: 1,
        }
    }
}

struct PendingUpload {
    chat_id: String,
    text: String,
    file_name: String,
    kind: MediaKind,
    bytes: Vec<u8>,
}

struct ServerState {
    data: PersistedData,
    data_path: PathBuf,
    media_dir: PathBuf,
    connections: HashMap<usize, mpsc::Sender<ServerEvent>>,
    online_sessions: HashMap<String, HashSet<usize>>,
    next_session_id: usize,
}

impl ServerState {
    fn load(data_path: PathBuf, media_dir: PathBuf) -> Self {
        let _ = fs::create_dir_all(&media_dir);
        let mut data = if data_path.exists() {
            match fs::read_to_string(&data_path)
                .ok()
                .and_then(|txt| serde_json::from_str::<PersistedData>(&txt).ok())
            {
                Some(loaded) => {
                    println!(
                        "[Хранилище] Загружены данные из {} (пользователей: {}, чатов: {}, медиа: {})",
                        data_path.display(),
                        loaded.users.len(),
                        loaded.chats.len(),
                        loaded.media_files.len()
                    );
                    loaded
                }
                None => {
                    println!("[Хранилище] Не удалось прочитать JSON, создаётся новая база.");
                    PersistedData::default()
                }
            }
        } else {
            PersistedData::default()
        };

        if !data.chats.contains_key("general") {
            data.chats.insert(
                "general".to_string(),
                StoredChat {
                    id: "general".to_string(),
                    title: "Общий чат".to_string(),
                    kind: ChatKind::Group,
                    members: data.users.keys().cloned().collect(),
                },
            );
            data.messages.entry("general".to_string()).or_default();
        }

        Self {
            data,
            data_path,
            media_dir,
            connections: HashMap::new(),
            online_sessions: HashMap::new(),
            next_session_id: 1,
        }
    }

    fn save(&self) {
        if let Some(parent) = self.data_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(json) = serde_json::to_string_pretty(&self.data) {
            if let Err(e) = fs::write(&self.data_path, json) {
                eprintln!("[Хранилище] Ошибка сохранения {}: {}", self.data_path.display(), e);
            }
        }
    }

    fn is_online(&self, username: &str) -> bool {
        self.online_sessions
            .get(username)
            .map(|set| !set.is_empty())
            .unwrap_or(false)
    }

    fn all_users_info(&self, query: &str) -> Vec<UserInfo> {
        let q = query.trim().to_lowercase();
        let mut list: Vec<UserInfo> = self
            .data
            .users
            .values()
            .filter(|u| q.is_empty() || u.username.to_lowercase().contains(&q))
            .map(|u| UserInfo {
                username: u.username.clone(),
                online: self.is_online(&u.username),
            })
            .collect();

        list.sort_by(|a, b| {
            b.online
                .cmp(&a.online)
                .then_with(|| a.username.to_lowercase().cmp(&b.username.to_lowercase()))
        });
        list
    }

    fn build_chat_summary(&self, chat: &StoredChat, viewer: &str) -> ChatSummary {
        let title = match chat.kind {
            ChatKind::Group => chat.title.clone(),
            ChatKind::Direct => chat
                .members
                .iter()
                .find(|m| m.as_str() != viewer)
                .cloned()
                .unwrap_or_else(|| format!("{} (Избранное)", viewer)),
        };

        let last_msg = self
            .data
            .messages
            .get(&chat.id)
            .and_then(|msgs| msgs.last());

        let (last_message, last_time) = match last_msg {
            Some(m) => {
                let preview = if let Some(ref att) = m.attachment {
                    let tag = match att.kind {
                        MediaKind::Image => "[Фото]",
                        MediaKind::Video => "[Видео]",
                    };
                    if m.text.trim().is_empty() {
                        format!("{}: {} {}", m.sender, tag, att.file_name)
                    } else {
                        format!("{}: {} {}", m.sender, tag, m.text)
                    }
                } else {
                    format!("{}: {}", m.sender, m.text)
                };
                (Some(preview), Some(m.timestamp.clone()))
            }
            None => (None, None),
        };

        ChatSummary {
            id: chat.id.clone(),
            title,
            kind: chat.kind.clone(),
            members: chat.members.clone(),
            last_message,
            last_time,
        }
    }

    fn user_chats(&self, username: &str) -> Vec<ChatSummary> {
        let mut list: Vec<ChatSummary> = self
            .data
            .chats
            .values()
            .filter(|c| c.members.iter().any(|m| m == username))
            .map(|c| self.build_chat_summary(c, username))
            .collect();

        list.sort_by(|a, b| {
            let a_gen = a.id == "general";
            let b_gen = b.id == "general";
            b_gen
                .cmp(&a_gen)
                .then_with(|| a.title.to_lowercase().cmp(&b.title.to_lowercase()))
        });
        list
    }

    fn send_to_session(&self, session_id: usize, event: ServerEvent) {
        if let Some(tx) = self.connections.get(&session_id) {
            let _ = tx.send(event);
        }
    }

    fn send_to_user(&self, username: &str, event: ServerEvent) {
        if let Some(sessions) = self.online_sessions.get(username) {
            for &sid in sessions {
                self.send_to_session(sid, event.clone());
            }
        }
    }

    fn broadcast_all_authenticated(&self, event: ServerEvent) {
        for sessions in self.online_sessions.values() {
            for &sid in sessions {
                self.send_to_session(sid, event.clone());
            }
        }
    }

    fn attach_user_session(&mut self, username: &str, session_id: usize) -> bool {
        let was_online = self.is_online(username);
        self.online_sessions
            .entry(username.to_string())
            .or_default()
            .insert(session_id);
        !was_online
    }

    fn detach_user_session(&mut self, username: &str, session_id: usize) -> bool {
        if let Some(set) = self.online_sessions.get_mut(username) {
            set.remove(&session_id);
            if set.is_empty() {
                self.online_sessions.remove(username);
                return true;
            }
        }
        false
    }
}

fn resolve_data_paths() -> (PathBuf, PathBuf) {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = if manifest_dir.exists() {
        manifest_dir.to_path_buf()
    } else {
        env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
    };
    let data_dir = root.join("data");
    (data_dir.join("chat_data.json"), data_dir.join("media"))
}

fn hash_password(username: &str, password: &str) -> String {
    let salted = format!("ws_chat_salt:{}:{}", username.to_lowercase(), password);
    sha256_hex(salted.as_bytes())
}

fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
        0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
        0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
        0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
        0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
        0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
        0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
    ];

    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];

    let bit_len = (data.len() as u64) * 8;
    let mut padded = data.to_vec();
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = String::with_capacity(64);
    for word in h {
        out.push_str(&format!("{:08x}", word));
    }
    out
}

fn validate_username(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    let count = trimmed.chars().count();
    if count < 2 || count > 24 {
        return Err("Логин должен содержать от 2 до 24 символов.".to_string());
    }
    if trimmed.chars().any(|c| c.is_whitespace()) {
        return Err("Логин не должен содержать пробелы.".to_string());
    }
    Ok(trimmed.to_string())
}

fn handle_request(
    req: ClientRequest,
    session_id: usize,
    current_user: &mut Option<String>,
    pending_uploads: &mut HashMap<String, PendingUpload>,
    state: &Arc<Mutex<ServerState>>,
) {
    let mut st = state.lock().unwrap();

    match req {
        ClientRequest::Register { username, password } => {
            let username = match validate_username(&username) {
                Ok(u) => u,
                Err(msg) => {
                    st.send_to_session(session_id, ServerEvent::AuthError { message: msg });
                    return;
                }
            };
            if password.chars().count() < 3 {
                st.send_to_session(
                    session_id,
                    ServerEvent::AuthError {
                        message: "Пароль должен содержать минимум 3 символа.".to_string(),
                    },
                );
                return;
            }

            let exists = st
                .data
                .users
                .keys()
                .any(|u| u.to_lowercase() == username.to_lowercase());
            if exists {
                st.send_to_session(
                    session_id,
                    ServerEvent::AuthError {
                        message: format!("Пользователь «{}» уже зарегистрирован.", username),
                    },
                );
                return;
            }

            let user = StoredUser {
                username: username.clone(),
                password_hash: hash_password(&username, &password),
            };
            st.data.users.insert(username.clone(), user);

            if let Some(general) = st.data.chats.get_mut("general") {
                if !general.members.iter().any(|m| m == &username) {
                    general.members.push(username.clone());
                }
            }
            st.save();

            let became_online = st.attach_user_session(&username, session_id);
            *current_user = Some(username.clone());

            println!("[Регистрация] Новый пользователь '{}' (сессия #{})", username, session_id);

            let users = st.all_users_info("");
            let chats = st.user_chats(&username);
            st.send_to_session(
                session_id,
                ServerEvent::AuthSuccess {
                    username: username.clone(),
                    users: users.clone(),
                    chats,
                },
            );

            st.broadcast_all_authenticated(ServerEvent::UsersList { users });
            if became_online {
                st.broadcast_all_authenticated(ServerEvent::PresenceUpdate {
                    username: username.clone(),
                    online: true,
                });
            }
            if let Some(general) = st.data.chats.get("general").cloned() {
                let members = general.members.clone();
                for member in members {
                    let summary = st.build_chat_summary(&general, &member);
                    st.send_to_user(&member, ServerEvent::ChatUpdated { chat: summary });
                }
            }
        }

        ClientRequest::Login { username, password } => {
            let trimmed = username.trim();
            let found_key = st
                .data
                .users
                .keys()
                .find(|k| k.to_lowercase() == trimmed.to_lowercase())
                .cloned();

            let canonical_name = match found_key {
                Some(k) => k,
                None => {
                    st.send_to_session(
                        session_id,
                        ServerEvent::AuthError {
                            message: "Пользователь не найден. Сначала зарегистрируйтесь.".to_string(),
                        },
                    );
                    return;
                }
            };

            let stored = st.data.users.get(&canonical_name).unwrap().clone();
            if stored.password_hash != hash_password(&canonical_name, &password) {
                st.send_to_session(
                    session_id,
                    ServerEvent::AuthError {
                        message: "Неверный пароль.".to_string(),
                    },
                );
                return;
            }

            let became_online = st.attach_user_session(&canonical_name, session_id);
            *current_user = Some(canonical_name.clone());

            println!("[Вход] Пользователь '{}' вошёл в сеть (сессия #{})", canonical_name, session_id);

            let users = st.all_users_info("");
            let chats = st.user_chats(&canonical_name);
            st.send_to_session(
                session_id,
                ServerEvent::AuthSuccess {
                    username: canonical_name.clone(),
                    users,
                    chats,
                },
            );

            if became_online {
                st.broadcast_all_authenticated(ServerEvent::PresenceUpdate {
                    username: canonical_name,
                    online: true,
                });
            }
        }

        ClientRequest::Logout => {
            pending_uploads.clear();
            if let Some(user) = current_user.take() {
                let went_offline = st.detach_user_session(&user, session_id);
                println!("[Выход] Пользователь '{}' вышел (сессия #{})", user, session_id);
                if went_offline {
                    st.broadcast_all_authenticated(ServerEvent::PresenceUpdate {
                        username: user,
                        online: false,
                    });
                }
            }
        }

        ClientRequest::SearchUsers { query } => {
            if current_user.is_none() {
                return;
            }
            let users = st.all_users_info(&query);
            st.send_to_session(session_id, ServerEvent::UsersList { users });
        }

        ClientRequest::CreateDirectChat { target_username } => {
            let me = match current_user.clone() {
                Some(u) => u,
                None => return,
            };

            let target = match st
                .data
                .users
                .keys()
                .find(|k| k.to_lowercase() == target_username.trim().to_lowercase())
                .cloned()
            {
                Some(t) => t,
                None => {
                    st.send_to_session(
                        session_id,
                        ServerEvent::Error {
                            message: format!("Пользователь «{}» не найден.", target_username),
                        },
                    );
                    return;
                }
            };

            let existing = st.data.chats.values().find(|c| {
                if c.kind != ChatKind::Direct {
                    return false;
                }
                if me == target {
                    c.members.len() == 1 && c.members[0] == me
                } else {
                    c.members.len() == 2
                        && c.members.iter().any(|m| m == &me)
                        && c.members.iter().any(|m| m == &target)
                }
            });

            if let Some(chat) = existing.cloned() {
                let summary = st.build_chat_summary(&chat, &me);
                st.send_to_session(
                    session_id,
                    ServerEvent::ChatCreated {
                        chat: summary,
                        auto_select: true,
                    },
                );
                let msgs = st.data.messages.get(&chat.id).cloned().unwrap_or_default();
                st.send_to_session(
                    session_id,
                    ServerEvent::ChatHistory {
                        chat_id: chat.id,
                        messages: msgs,
                    },
                );
                return;
            }

            let chat_id = format!("dm_{}", st.data.next_chat_id);
            st.data.next_chat_id += 1;

            let members = if me == target {
                vec![me.clone()]
            } else {
                vec![me.clone(), target.clone()]
            };

            let new_chat = StoredChat {
                id: chat_id.clone(),
                title: String::new(),
                kind: ChatKind::Direct,
                members: members.clone(),
            };
            st.data.chats.insert(chat_id.clone(), new_chat.clone());
            st.data.messages.insert(chat_id.clone(), Vec::new());
            st.save();

            println!("[Личный чат] Создан диалог {} ({} <-> {})", chat_id, me, target);

            let me_summary = st.build_chat_summary(&new_chat, &me);
            st.send_to_user(
                &me,
                ServerEvent::ChatCreated {
                    chat: me_summary,
                    auto_select: true,
                },
            );

            if target != me {
                let target_summary = st.build_chat_summary(&new_chat, &target);
                st.send_to_user(
                    &target,
                    ServerEvent::ChatCreated {
                        chat: target_summary,
                        auto_select: false,
                    },
                );
            }
        }

        ClientRequest::CreateGroupChat { title, members } => {
            let me = match current_user.clone() {
                Some(u) => u,
                None => return,
            };

            let clean_title = title.trim();
            if clean_title.is_empty() {
                st.send_to_session(
                    session_id,
                    ServerEvent::Error {
                        message: "Введите название группового чата.".to_string(),
                    },
                );
                return;
            }

            let mut final_members: Vec<String> = vec![me.clone()];
            for m in members {
                if let Some(real_name) = st
                    .data
                    .users
                    .keys()
                    .find(|k| k.to_lowercase() == m.trim().to_lowercase())
                    .cloned()
                {
                    if !final_members.iter().any(|x| x == &real_name) {
                        final_members.push(real_name);
                    }
                }
            }

            let chat_id = format!("group_{}", st.data.next_chat_id);
            st.data.next_chat_id += 1;

            let new_chat = StoredChat {
                id: chat_id.clone(),
                title: clean_title.to_string(),
                kind: ChatKind::Group,
                members: final_members.clone(),
            };
            st.data.chats.insert(chat_id.clone(), new_chat.clone());
            st.data.messages.insert(chat_id.clone(), Vec::new());
            st.save();

            println!(
                "[Групповой чат] '{}' создал чат '{}' ({}) | участников: {}",
                me,
                clean_title,
                chat_id,
                final_members.len()
            );

            for member in &final_members {
                let summary = st.build_chat_summary(&new_chat, member);
                st.send_to_user(
                    member,
                    ServerEvent::ChatCreated {
                        chat: summary,
                        auto_select: member == &me,
                    },
                );
            }
        }

        ClientRequest::AddMemberToGroup { chat_id, username } => {
            let me = match current_user.clone() {
                Some(u) => u,
                None => return,
            };

            let target = match st
                .data
                .users
                .keys()
                .find(|k| k.to_lowercase() == username.trim().to_lowercase())
                .cloned()
            {
                Some(t) => t,
                None => {
                    st.send_to_session(
                        session_id,
                        ServerEvent::Error {
                            message: format!("Пользователь «{}» не найден.", username),
                        },
                    );
                    return;
                }
            };

            let updated_chat = match st.data.chats.get_mut(&chat_id) {
                Some(chat) if chat.kind == ChatKind::Group && chat.members.iter().any(|m| m == &me) => {
                    if !chat.members.iter().any(|m| m == &target) {
                        chat.members.push(target.clone());
                    }
                    chat.clone()
                }
                _ => {
                    st.send_to_session(
                        session_id,
                        ServerEvent::Error {
                            message: "Не удалось добавить участника в этот чат.".to_string(),
                        },
                    );
                    return;
                }
            };

            st.save();
            println!(
                "[Групповой чат] '{}' добавил '{}' в чат '{}'",
                me, target, updated_chat.title
            );

            for member in &updated_chat.members {
                let summary = st.build_chat_summary(&updated_chat, member);
                if member == &target {
                    st.send_to_user(
                        member,
                        ServerEvent::ChatCreated {
                            chat: summary,
                            auto_select: false,
                        },
                    );
                } else {
                    st.send_to_user(member, ServerEvent::ChatUpdated { chat: summary });
                }
            }
        }

        ClientRequest::GetMessages { chat_id } => {
            let me = match current_user.clone() {
                Some(u) => u,
                None => return,
            };

            let allowed = st
                .data
                .chats
                .get(&chat_id)
                .map(|c| c.members.iter().any(|m| m == &me))
                .unwrap_or(false);

            if !allowed {
                return;
            }

            let messages = st.data.messages.get(&chat_id).cloned().unwrap_or_default();
            st.send_to_session(session_id, ServerEvent::ChatHistory { chat_id, messages });
        }

        ClientRequest::SendMessage { chat_id, text } => {
            let me = match current_user.clone() {
                Some(u) => u,
                None => return,
            };

            let clean_text = text.trim();
            if clean_text.is_empty() {
                return;
            }

            let chat = match st.data.chats.get(&chat_id).cloned() {
                Some(c) if c.members.iter().any(|m| m == &me) => c,
                _ => {
                    st.send_to_session(
                        session_id,
                        ServerEvent::Error {
                            message: "Нет доступа к выбранному чату.".to_string(),
                        },
                    );
                    return;
                }
            };

            let msg_id = st.data.next_message_id;
            st.data.next_message_id += 1;

            let msg = ChatMessage {
                id: msg_id,
                chat_id: chat_id.clone(),
                sender: me.clone(),
                text: clean_text.to_string(),
                timestamp: Local::now().format("%H:%M").to_string(),
                attachment: None,
            };

            st.data
                .messages
                .entry(chat_id.clone())
                .or_default()
                .push(msg.clone());
            st.save();

            println!("[Сообщение | {}] {}: {}", chat_id, me, clean_text);

            for member in &chat.members {
                st.send_to_user(
                    member,
                    ServerEvent::NewMessage {
                        message: msg.clone(),
                    },
                );
            }
        }

        ClientRequest::StartMediaUpload {
            upload_id,
            chat_id,
            text,
            file_name,
            kind,
            total_size,
        } => {
            let me = match current_user.clone() {
                Some(u) => u,
                None => return,
            };

            let allowed = st
                .data
                .chats
                .get(&chat_id)
                .map(|c| c.members.iter().any(|m| m == &me))
                .unwrap_or(false);
            if !allowed {
                st.send_to_session(
                    session_id,
                    ServerEvent::Error {
                        message: "Нет доступа к выбранному чату для отправки файла.".to_string(),
                    },
                );
                return;
            }

            if total_size as usize > MAX_MEDIA_BYTES {
                st.send_to_session(
                    session_id,
                    ServerEvent::Error {
                        message: format!(
                            "Файл слишком большой ({}). Максимум: {}.",
                            format_bytes(total_size),
                            format_bytes(MAX_MEDIA_BYTES as u64)
                        ),
                    },
                );
                return;
            }

            let cap = (total_size as usize).min(MAX_MEDIA_BYTES);
            pending_uploads.insert(
                upload_id,
                PendingUpload {
                    chat_id,
                    text: text.trim().to_string(),
                    file_name,
                    kind,
                    bytes: Vec::with_capacity(cap),
                },
            );
        }

        ClientRequest::MediaUploadChunk { upload_id, data_b64 } => {
            if current_user.is_none() {
                return;
            }
            if let Some(up) = pending_uploads.get_mut(&upload_id) {
                match base64_decode(&data_b64) {
                    Ok(chunk) => {
                        if up.bytes.len() + chunk.len() > MAX_MEDIA_BYTES {
                            pending_uploads.remove(&upload_id);
                            st.send_to_session(
                                session_id,
                                ServerEvent::Error {
                                    message: "Превышен максимальный размер файла (50 МБ)."
                                        .to_string(),
                                },
                            );
                            return;
                        }
                        up.bytes.extend_from_slice(&chunk);
                    }
                    Err(e) => {
                        pending_uploads.remove(&upload_id);
                        st.send_to_session(
                            session_id,
                            ServerEvent::Error {
                                message: format!("Ошибка декодирования файла: {}", e),
                            },
                        );
                    }
                }
            }
        }

        ClientRequest::FinishMediaUpload { upload_id } => {
            let me = match current_user.clone() {
                Some(u) => u,
                None => return,
            };

            let up = match pending_uploads.remove(&upload_id) {
                Some(u) => u,
                None => return,
            };

            if up.bytes.is_empty() {
                st.send_to_session(
                    session_id,
                    ServerEvent::Error {
                        message: "Нельзя отправить пустой файл.".to_string(),
                    },
                );
                return;
            }

            let chat = match st.data.chats.get(&up.chat_id).cloned() {
                Some(c) if c.members.iter().any(|m| m == &me) => c,
                _ => return,
            };

            let media_num = st.data.next_media_id;
            st.data.next_media_id += 1;
            let media_id = format!("media_{}", media_num);
            let safe_name = sanitize_filename(&up.file_name);
            let stored_file = format!("{}_{}", media_id, safe_name);
            let full_path = st.media_dir.join(&stored_file);

            if let Err(e) = fs::create_dir_all(&st.media_dir).and_then(|_| fs::write(&full_path, &up.bytes)) {
                st.send_to_session(
                    session_id,
                    ServerEvent::Error {
                        message: format!("Ошибка сохранения медиа на сервере: {}", e),
                    },
                );
                return;
            }

            let size_bytes = up.bytes.len() as u64;
            st.data.media_files.insert(
                media_id.clone(),
                StoredMedia {
                    media_id: media_id.clone(),
                    file_name: up.file_name.clone(),
                    stored_file,
                    kind: up.kind.clone(),
                    size_bytes,
                },
            );

            let msg_id = st.data.next_message_id;
            st.data.next_message_id += 1;

            let attachment = MediaAttachment {
                media_id: media_id.clone(),
                file_name: up.file_name.clone(),
                kind: up.kind.clone(),
                size_bytes,
            };

            let msg = ChatMessage {
                id: msg_id,
                chat_id: up.chat_id.clone(),
                sender: me.clone(),
                text: up.text.clone(),
                timestamp: Local::now().format("%H:%M").to_string(),
                attachment: Some(attachment),
            };

            st.data
                .messages
                .entry(up.chat_id.clone())
                .or_default()
                .push(msg.clone());
            st.save();

            let kind_str = match up.kind {
                MediaKind::Image => "Фото",
                MediaKind::Video => "Видео",
            };
            println!(
                "[Медиа | {}] '{}' отправил {} '{}' ({}, id={})",
                up.chat_id,
                me,
                kind_str,
                up.file_name,
                format_bytes(size_bytes),
                media_id
            );

            for member in &chat.members {
                st.send_to_user(
                    member,
                    ServerEvent::NewMessage {
                        message: msg.clone(),
                    },
                );
            }
        }

        ClientRequest::DownloadMedia { media_id } => {
            if current_user.is_none() {
                return;
            }
            let meta = match st.data.media_files.get(&media_id).cloned() {
                Some(m) => m,
                None => {
                    st.send_to_session(
                        session_id,
                        ServerEvent::Error {
                            message: format!("Медиафайл '{}' не найден на сервере.", media_id),
                        },
                    );
                    return;
                }
            };

            let path = st.media_dir.join(&meta.stored_file);
            let bytes = match fs::read(&path) {
                Ok(b) => b,
                Err(e) => {
                    st.send_to_session(
                        session_id,
                        ServerEvent::Error {
                            message: format!("Не удалось прочитать медиафайл: {}", e),
                        },
                    );
                    return;
                }
            };

            st.send_to_session(
                session_id,
                ServerEvent::MediaDownloadStart {
                    media_id: meta.media_id.clone(),
                    file_name: meta.file_name,
                    kind: meta.kind,
                    total_size: bytes.len() as u64,
                },
            );

            for chunk in bytes.chunks(MEDIA_CHUNK_BYTES) {
                st.send_to_session(
                    session_id,
                    ServerEvent::MediaDownloadChunk {
                        media_id: meta.media_id.clone(),
                        data_b64: base64_encode(chunk),
                    },
                );
            }

            st.send_to_session(
                session_id,
                ServerEvent::MediaDownloadEnd {
                    media_id: meta.media_id,
                },
            );
        }
    }
}

fn handle_client(stream: TcpStream, state: Arc<Mutex<ServerState>>) {
    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".to_string());

    let mut ws = match accept(stream) {
        Ok(ws) => ws,
        Err(e) => {
            eprintln!("[WebSocket] Ошибка handshake от {}: {}", peer, e);
            return;
        }
    };

    let _ = ws
        .get_ref()
        .set_read_timeout(Some(Duration::from_millis(30)));

    let (tx, rx) = mpsc::channel::<ServerEvent>();
    let session_id = {
        let mut st = state.lock().unwrap();
        let id = st.next_session_id;
        st.next_session_id += 1;
        st.connections.insert(id, tx);
        id
    };

    println!("[Подключение] Сессия #{} открыта ({})", session_id, peer);
    let mut current_user: Option<String> = None;
    let mut pending_uploads: HashMap<String, PendingUpload> = HashMap::new();

    loop {
        let mut write_failed = false;
        while let Ok(event) = rx.try_recv() {
            if let Ok(json) = serde_json::to_string(&event) {
                if ws.send(Message::Text(json)).is_err() {
                    write_failed = true;
                    break;
                }
            }
        }
        if write_failed {
            break;
        }

        match ws.read() {
            Ok(Message::Text(text)) => match serde_json::from_str::<ClientRequest>(&text) {
                Ok(req) => handle_request(
                    req,
                    session_id,
                    &mut current_user,
                    &mut pending_uploads,
                    &state,
                ),
                Err(e) => {
                    eprintln!("[Сессия #{}] Некорректный JSON: {}", session_id, e);
                }
            },
            Ok(Message::Ping(payload)) => {
                let _ = ws.send(Message::Pong(payload));
            }
            Ok(Message::Close(_)) => break,
            Ok(_) => {}
            Err(WsError::Io(ref e))
                if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut =>
            {
                continue;
            }
            Err(WsError::ConnectionClosed) | Err(WsError::AlreadyClosed) => break,
            Err(e) => {
                eprintln!("[Сессия #{}] Разрыв соединения: {}", session_id, e);
                break;
            }
        }
    }

    let mut st = state.lock().unwrap();
    st.connections.remove(&session_id);
    if let Some(user) = current_user {
        let went_offline = st.detach_user_session(&user, session_id);
        println!(
            "[Отключение] Пользователь '{}' отключился (сессия #{})",
            user, session_id
        );
        if went_offline {
            st.broadcast_all_authenticated(ServerEvent::PresenceUpdate {
                username: user,
                online: false,
            });
        }
    } else {
        println!("[Отключение] Сессия #{} закрыта ({})", session_id, peer);
    }
}

fn main() {
    let port = env::args()
        .nth(1)
        .or_else(|| env::var("PORT").ok())
        .unwrap_or_else(|| "9001".to_string());
    let bind_addr = format!("0.0.0.0:{}", port);

    let (data_path, media_dir) = resolve_data_paths();
    let state = Arc::new(Mutex::new(ServerState::load(data_path, media_dir)));

    let listener = match TcpListener::bind(&bind_addr) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Не удалось запустить сервер на {}: {}", bind_addr, e);
            std::process::exit(1);
        }
    };

    println!("======================================================");
    println!("  WebSocket Чат-сервер ZemaMassage v2 (Фото + Видео)");
    println!("  Адрес подключения: ws://127.0.0.1:{}", port);
    println!("  Макс. размер медиа: 50 МБ (чанки по 512 КБ)");
    println!("  Для остановки нажмите Ctrl+C");
    println!("======================================================\n");

    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let st_clone = Arc::clone(&state);
                thread::spawn(move || handle_client(stream, st_clone));
            }
            Err(e) => eprintln!("[Сервер] Ошибка входящего подключения: {}", e),
        }
    }
}
