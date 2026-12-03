use serde::{Deserialize, Serialize};

pub const MAX_MEDIA_BYTES: usize = 50 * 1024 * 1024; // 50 МБ
pub const MEDIA_CHUNK_BYTES: usize = 512 * 1024; // 512 КБ на чанк

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChatKind {
    Direct,
    Group,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MediaKind {
    Image,
    Video,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaAttachment {
    pub media_id: String,
    pub file_name: String,
    pub kind: MediaKind,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserInfo {
    pub username: String,
    pub online: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatSummary {
    pub id: String,
    pub title: String,
    pub kind: ChatKind,
    pub members: Vec<String>,
    pub last_message: Option<String>,
    pub last_time: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub id: u64,
    pub chat_id: String,
    pub sender: String,
    pub text: String,
    pub timestamp: String,
    #[serde(default)]
    pub attachment: Option<MediaAttachment>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ClientRequest {
    Register {
        username: String,
        password: String,
    },
    Login {
        username: String,
        password: String,
    },
    SearchUsers {
        query: String,
    },
    CreateDirectChat {
        target_username: String,
    },
    CreateGroupChat {
        title: String,
        members: Vec<String>,
    },
    AddMemberToGroup {
        chat_id: String,
        username: String,
    },
    GetMessages {
        chat_id: String,
    },
    SendMessage {
        chat_id: String,
        text: String,
    },
    StartMediaUpload {
        upload_id: String,
        chat_id: String,
        text: String,
        file_name: String,
        kind: MediaKind,
        total_size: u64,
    },
    MediaUploadChunk {
        upload_id: String,
        data_b64: String,
    },
    FinishMediaUpload {
        upload_id: String,
    },
    DownloadMedia {
        media_id: String,
    },
    Logout,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ServerEvent {
    AuthSuccess {
        username: String,
        users: Vec<UserInfo>,
        chats: Vec<ChatSummary>,
    },
    AuthError {
        message: String,
    },
    Error {
        message: String,
    },
    UsersList {
        users: Vec<UserInfo>,
    },
    PresenceUpdate {
        username: String,
        online: bool,
    },
    ChatCreated {
        chat: ChatSummary,
        auto_select: bool,
    },
    ChatUpdated {
        chat: ChatSummary,
    },
    ChatHistory {
        chat_id: String,
        messages: Vec<ChatMessage>,
    },
    NewMessage {
        message: ChatMessage,
    },
    MediaDownloadStart {
        media_id: String,
        file_name: String,
        kind: MediaKind,
        total_size: u64,
    },
    MediaDownloadChunk {
        media_id: String,
        data_b64: String,
    },
    MediaDownloadEnd {
        media_id: String,
    },
}

const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn base64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(((data.len() + 2) / 3) * 4);
    let mut i = 0;
    while i < data.len() {
        let b0 = data[i] as u32;
        let b1 = if i + 1 < data.len() { data[i + 1] as u32 } else { 0 };
        let b2 = if i + 2 < data.len() { data[i + 2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;

        out.push(B64_TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(B64_TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if i + 1 < data.len() {
            out.push(B64_TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if i + 2 < data.len() {
            out.push(B64_TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        i += 3;
    }
    out
}

pub fn base64_decode(input: &str) -> Result<Vec<u8>, String> {
    let mut table = [-1i8; 256];
    for (idx, &ch) in B64_TABLE.iter().enumerate() {
        table[ch as usize] = idx as i8;
    }

    let mut out = Vec::with_capacity((input.len() * 3) / 4);
    let mut buf: u32 = 0;
    let mut bits: u32 = 0;

    for &b in input.as_bytes() {
        if b == b'=' || b == b'\r' || b == b'\n' || b == b' ' || b == b'\t' {
            continue;
        }
        let val = table[b as usize];
        if val < 0 {
            return Err(format!("Некорректный символ Base64: {}", b));
        }
        buf = (buf << 6) | (val as u32);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }

    Ok(out)
}

pub fn sanitize_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| {
            if c.is_alphanumeric() || c == '.' || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('.');
    if trimmed.is_empty() {
        "file.bin".to_string()
    } else {
        trimmed.chars().take(80).collect()
    }
}

pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= MB {
        format!("{:.1} МБ", b / MB)
    } else if b >= KB {
        format!("{:.0} КБ", b / KB)
    } else {
        format!("{} Б", bytes)
    }
}
