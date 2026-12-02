use std::collections::HashMap;
use std::env;
use std::error::Error;
use std::fs;
use std::path::Path;

use lettre::message::header::ContentType;
use lettre::message::{Attachment, MultiPart, SinglePart};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{Message, SmtpTransport, Transport};

fn main() {
    if let Err(e) = run() {
        eprintln!("\n[ОШИБКА] {}", e);
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn Error>> {
    let env_map = load_env_file(".env");

    let smtp_host = get_required(&env_map, "SMTP_HOST")?;
    let smtp_port: u16 = get_optional(&env_map, "SMTP_PORT", "587").parse()?;
    let smtp_user = get_required(&env_map, "SMTP_USER")?;
    let smtp_pass = get_required(&env_map, "SMTP_PASS")?;

    let mail_from = get_optional(&env_map, "MAIL_FROM", &smtp_user);
    let mail_to = get_optional(&env_map, "MAIL_TO", &smtp_user);
    let mail_subject = get_optional(
        &env_map,
        "MAIL_SUBJECT",
        "Практическое задание №7: Работа с SMTP (Rust)",
    );
    let attachment_path = get_optional(&env_map, "ATTACHMENT_PATH", "attachment.txt");

    println!("=== SMTP-клиент на Rust ===");
    println!("SMTP-сервер: {}:{}", smtp_host, smtp_port);
    println!("От кого:     {}", mail_from);
    println!("Кому:        {}", mail_to);
    println!("Тема:        {}", mail_subject);
    println!("Вложение:    {}", attachment_path);

    // 1. Чтение файла вложения
    let path = Path::new(&attachment_path);
    let file_bytes = fs::read(path).map_err(|e| {
        format!("Не удалось прочитать файл вложения '{}': {}", attachment_path, e)
    })?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("attachment.bin")
        .to_string();
    let content_type = guess_content_type(path);

    // 2. Текстовая (plain text) и HTML-версия письма
    let plain_body = "\
Здравствуйте!

Это тестовое письмо отправлено в рамках практического задания №7 (Работа с SMTP) на языке Rust.
Письмо содержит текстовую часть, HTML-разметку и прикреплённый файл.
"
    .to_string();

    let html_body = format!(
        "<!DOCTYPE html>
<html lang=\"ru\">
<head>
    <meta charset=\"UTF-8\">
</head>
<body style=\"font-family: Arial, sans-serif; color: #222222; line-height: 1.5;\">
    <h2 style=\"color: #1f4e79;\">Практическое задание №7: Работа с SMTP</h2>
    <p>Это письмо отправлено скриптом на языке <b>Rust</b> через SMTP-сервер <code>{host}:{port}</code>.</p>
    <ul>
        <li>Текстовая часть: <b>text/plain</b></li>
        <li>HTML-разметка: <b>text/html</b></li>
        <li>Вложение: <b>{fname}</b> ({size} байт)</li>
    </ul>
    <p style=\"color: #555555;\">Отправлено автоматически для проверки работы протокола SMTP и MIME-сообщений.</p>
</body>
</html>",
        host = smtp_host,
        port = smtp_port,
        fname = file_name,
        size = file_bytes.len()
    );

    // 3. Сборка составного MIME-письма (multipart/mixed -> multipart/alternative + attachment)
    let attachment = Attachment::new(file_name.clone()).body(file_bytes.clone(), content_type);

    let email = Message::builder()
        .from(mail_from.parse()?)
        .to(mail_to.parse()?)
        .subject(mail_subject)
        .multipart(
            MultiPart::mixed()
                .multipart(
                    MultiPart::alternative()
                        .singlepart(SinglePart::plain(plain_body))
                        .singlepart(SinglePart::html(html_body)),
                )
                .singlepart(attachment),
        )?;

    println!(
        "\nMIME-письмо собрано (plain text + HTML + вложение '{}' размером {} байт).",
        file_name,
        file_bytes.len()
    );

    // 4. Подключение к SMTP-серверу (порт 465 -> implicit TLS, остальные -> STARTTLS)
    let tls_mode = if smtp_port == 465 {
        "Implicit TLS (SMTPS)"
    } else {
        "STARTTLS"
    };
    println!("Подключение к {}:{} ({})...", smtp_host, smtp_port, tls_mode);

    let builder = if smtp_port == 465 {
        SmtpTransport::relay(&smtp_host)?
    } else {
        SmtpTransport::starttls_relay(&smtp_host)?
    };

    let mailer = builder
        .port(smtp_port)
        .credentials(Credentials::new(smtp_user, smtp_pass))
        .build();

    // 5. Отправка письма
    println!("Отправка письма...");
    let response = mailer.send(&email)?;
    let server_msg = response.message().collect::<Vec<_>>().join(" | ");

    println!("\n=== ПИСЬМО УСПЕШНО ОТПРАВЛЕНО ===");
    println!("Код ответа SMTP: {}", response.code());
    println!("Ответ сервера:   {}", server_msg);

    Ok(())
}

fn load_env_file(path: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    if let Ok(content) = fs::read_to_string(path) {
        for raw_line in content.lines() {
            let line = raw_line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some((k, v)) = line.split_once('=') {
                let key = k.trim().to_string();
                let val = v.trim().trim_matches('"').trim_matches('\'').to_string();
                map.insert(key, val);
            }
        }
    }
    map
}

fn get_required(env_map: &HashMap<String, String>, key: &str) -> Result<String, Box<dyn Error>> {
    if let Ok(val) = env::var(key) {
        if !val.trim().is_empty() {
            return Ok(val);
        }
    }
    if let Some(val) = env_map.get(key) {
        if !val.trim().is_empty() {
            return Ok(val.clone());
        }
    }
    Err(format!(
        "Не задан параметр '{}'. Скопируйте .env.example в .env и заполните настройки SMTP.",
        key
    )
    .into())
}

fn get_optional(env_map: &HashMap<String, String>, key: &str, default: &str) -> String {
    if let Ok(val) = env::var(key) {
        if !val.trim().is_empty() {
            return val;
        }
    }
    if let Some(val) = env_map.get(key) {
        if !val.trim().is_empty() {
            return val.clone();
        }
    }
    default.to_string()
}

fn guess_content_type(path: &Path) -> ContentType {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_lowercase();

    let mime = match ext.as_str() {
        "txt" => "text/plain; charset=utf-8",
        "html" | "htm" => "text/html; charset=utf-8",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "zip" => "application/zip",
        "json" => "application/json",
        _ => "application/octet-stream",
    };

    ContentType::parse(mime).expect("valid static MIME type")
}
