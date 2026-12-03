use std::env;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

struct FtpClient {
    reader: BufReader<TcpStream>,
}

impl FtpClient {
    fn connect(addr: &str) -> io::Result<Self> {
        println!("Подключение к FTP-серверу {}...", addr);
        let stream = TcpStream::connect(addr)?;
        stream.set_read_timeout(Some(Duration::from_secs(15)))?;
        stream.set_write_timeout(Some(Duration::from_secs(15)))?;

        let mut client = Self {
            reader: BufReader::new(stream),
        };

        let (code, msg) = client.read_response()?;
        println!("[Сервер] {}", msg);
        if code != 220 {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("Неожиданный код приветствия FTP: {}", code),
            ));
        }

        Ok(client)
    }

    fn read_response(&mut self) -> io::Result<(u16, String)> {
        let mut full_response = String::new();
        let mut expected_end_prefix: Option<String> = None;
        let mut status_code: u16 = 0;

        loop {
            let mut line = String::new();
            let bytes = self.reader.read_line(&mut line)?;
            if bytes == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Сервер закрыл управляющее соединение",
                ));
            }

            let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
            if !full_response.is_empty() {
                full_response.push('\n');
            }
            full_response.push_str(trimmed);

            if let Some(ref end_prefix) = expected_end_prefix {
                if trimmed.starts_with(end_prefix) {
                    break;
                }
            } else {
                let b = trimmed.as_bytes();
                if b.len() >= 3 && b[0..3].iter().all(|c| c.is_ascii_digit()) {
                    status_code = trimmed[0..3].parse().unwrap_or(0);
                    if b.len() >= 4 && b[3] == b'-' {
                        expected_end_prefix = Some(format!("{} ", &trimmed[0..3]));
                    } else {
                        break;
                    }
                }
            }
        }

        Ok((status_code, full_response))
    }

    fn send_command(&mut self, cmd: &str, hide_arg: bool) -> io::Result<(u16, String)> {
        if hide_arg {
            let verb = cmd.split_whitespace().next().unwrap_or(cmd);
            println!("[Клиент] {} ********", verb);
        } else {
            println!("[Клиент] {}", cmd);
        }

        let wire = format!("{}\r\n", cmd);
        self.reader.get_mut().write_all(wire.as_bytes())?;
        self.reader.get_mut().flush()?;

        let (code, msg) = self.read_response()?;
        println!("[Сервер] {}", msg);
        Ok((code, msg))
    }

    fn login(&mut self, user: &str, pass: &str) -> io::Result<()> {
        let (code, _) = self.send_command(&format!("USER {}", user), false)?;
        if code == 230 {
            return Ok(());
        }
        if code != 331 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("Ошибка на этапе USER (код {})", code),
            ));
        }

        let (code, _) = self.send_command(&format!("PASS {}", pass), true)?;
        if code != 230 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("Ошибка авторизации PASS (код {})", code),
            ));
        }

        Ok(())
    }

    fn enter_passive_mode(&mut self) -> io::Result<TcpStream> {
        let (code, msg) = self.send_command("PASV", false)?;
        if code != 227 {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("Не удалось перейти в пассивный режим PASV (код {})", code),
            ));
        }

        let data_addr = parse_pasv_address(&msg)?;
        let data_stream = TcpStream::connect(&data_addr)?;
        data_stream.set_read_timeout(Some(Duration::from_secs(15)))?;
        Ok(data_stream)
    }

    fn list_files(&mut self) -> io::Result<String> {
        let mut data_stream = self.enter_passive_mode()?;

        let (code, _) = self.send_command("LIST", false)?;
        if code != 150 && code != 125 {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("Ошибка получения списка файлов LIST (код {})", code),
            ));
        }

        let mut buf = Vec::new();
        data_stream.read_to_end(&mut buf)?;
        drop(data_stream);

        let (done_code, _) = self.read_response()?;
        if done_code != 226 && done_code != 250 {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("Неожиданный код завершения LIST: {}", done_code),
            ));
        }

        Ok(String::from_utf8_lossy(&buf).into_owned())
    }

    fn download_file(&mut self, remote_path: &str) -> io::Result<Vec<u8>> {
        let (code, _) = self.send_command("TYPE I", false)?;
        if code != 200 {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("Не удалось установить бинарный режим TYPE I (код {})", code),
            ));
        }

        let mut data_stream = self.enter_passive_mode()?;

        let (code, _) = self.send_command(&format!("RETR {}", remote_path), false)?;
        if code != 150 && code != 125 {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "Не удалось начать загрузку файла '{}' (код {})",
                    remote_path, code
                ),
            ));
        }

        let mut file_bytes = Vec::new();
        data_stream.read_to_end(&mut file_bytes)?;
        drop(data_stream);

        let (done_code, done_msg) = self.read_response()?;
        println!("[Сервер] {}", done_msg);
        if done_code != 226 && done_code != 250 {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("Ошибка завершения передачи файла (код {})", done_code),
            ));
        }

        Ok(file_bytes)
    }

    fn quit(&mut self) {
        let _ = self.send_command("QUIT", false);
    }
}

fn parse_pasv_address(response: &str) -> io::Result<String> {
    let start = response.find('(').ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "В ответе PASV нет '('")
    })?;
    let end = response[start..].find(')').ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "В ответе PASV нет ')'")
    })?;

    let parts: Vec<u16> = response[start + 1..start + end]
        .split(',')
        .filter_map(|s| s.trim().parse::<u16>().ok())
        .collect();

    if parts.len() != 6 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Некорректный формат адреса PASV: {}", response),
        ));
    }

    let port = parts[4] * 256 + parts[5];
    Ok(format!(
        "{}.{}.{}.{}:{}",
        parts[0], parts[1], parts[2], parts[3], port
    ))
}

fn resolve_save_path(remote_file: &str, custom_local: Option<&str>) -> io::Result<PathBuf> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let project_root = if manifest_dir.exists() {
        manifest_dir.to_path_buf()
    } else {
        env::current_dir()?
    };

    let target_path = match custom_local {
        Some(custom) => {
            let p = Path::new(custom);
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                project_root.join(p)
            }
        }
        None => {
            let file_name = Path::new(remote_file)
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("file.txt");
            project_root.join("downloads").join(file_name)
        }
    };

    if let Some(parent) = target_path.parent() {
        fs::create_dir_all(parent)?;
    }

    Ok(target_path)
}

fn main() {
    if let Err(e) = run() {
        eprintln!("\n[ОШИБКА] {}", e);
        std::process::exit(1);
    }
}

fn run() -> io::Result<()> {
    let args: Vec<String> = env::args().collect();

    // По умолчанию подключаемся к публичному тестовому FTP-серверу test.rebex.net
    let host = args.get(1).map(String::as_str).unwrap_or("test.rebex.net");
    let port = args.get(2).map(String::as_str).unwrap_or("21");
    let user = args.get(3).map(String::as_str).unwrap_or("demo");
    let pass = args.get(4).map(String::as_str).unwrap_or("password");
    let remote_file = args.get(5).map(String::as_str).unwrap_or("readme.txt");
    let custom_local = args.get(6).map(String::as_str);

    let local_path = resolve_save_path(remote_file, custom_local)?;

    println!("=== FTP-клиент на Rust (TCP-сокеты) ===");
    println!("Сервер:           {}:{}", host, port);
    println!("Пользователь:     {}", user);
    println!("Удалённый файл:   {}", remote_file);
    println!("Сохранить в:      {}\n", local_path.display());

    let mut ftp = FtpClient::connect(&format!("{}:{}", host, port))?;
    ftp.login(user, pass)?;
    let _ = ftp.send_command("PWD", false);

    println!("\n=== СПИСОК ФАЙЛОВ НА СЕРВЕРЕ ===");
    match ftp.list_files() {
        Ok(listing) => println!("{}", listing.trim_end()),
        Err(e) => println!("(Не удалось получить список файлов: {})", e),
    }

    println!("\n=== СКАЧИВАНИЕ ФАЙЛА '{}' ===", remote_file);
    let bytes = ftp.download_file(remote_file)?;
    fs::write(&local_path, &bytes)?;

    println!(
        "\nФайл успешно скачан и сохранён в проекте:\n  {} ({} байт)",
        local_path.display(),
        bytes.len()
    );
    println!("\n=== СОДЕРЖИМОЕ СКАЧАННОГО ФАЙЛА ===");
    let text = String::from_utf8_lossy(&bytes);
    println!("{}", text.trim_end());

    println!("\n=== ЗАВЕРШЕНИЕ СЕССИИ ===");
    ftp.quit();

    Ok(())
}
