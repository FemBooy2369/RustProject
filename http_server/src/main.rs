use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

fn main() {
    if let Err(e) = run_server("127.0.0.1:8080") {
        eprintln!("Ошибка сервера: {}", e);
    }
}

fn run_server(addr: &str) -> io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    let active_clients = Arc::new(AtomicUsize::new(0));
    let mut next_id: usize = 0;

    println!("Многопоточный HTTP-сервер запущен: http://{}", addr);
    println!("Обычная страница: http://{}/", addr);
    println!("Тест параллельности (задержка 3 сек): http://{}/slow", addr);
    println!("Для остановки нажмите Ctrl+C\n");

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                next_id += 1;
                let client_id = next_id;
                let active = Arc::clone(&active_clients);

                thread::spawn(move || {
                    let current_active = active.fetch_add(1, Ordering::SeqCst) + 1;
                    println!(
                        "[Клиент #{}] Подключен (активных соединений: {})",
                        client_id, current_active
                    );

                    if let Err(e) = handle_connection(stream, client_id) {
                        eprintln!("[Клиент #{}] Ошибка обработки: {}", client_id, e);
                    }

                    let remaining = active.fetch_sub(1, Ordering::SeqCst) - 1;
                    println!(
                        "[Клиент #{}] Отключен (активных соединений: {})",
                        client_id, remaining
                    );
                });
            }
            Err(e) => eprintln!("Ошибка входящего соединения: {}", e),
        }
    }

    Ok(())
}

fn handle_connection(mut stream: TcpStream, client_id: usize) -> io::Result<()> {
    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".to_string());
    let thread_id = thread::current().id();

    let mut buffer = [0u8; 4096];
    let bytes_read = stream.read(&mut buffer)?;

    if bytes_read == 0 {
        return Ok(());
    }

    let request = String::from_utf8_lossy(&buffer[..bytes_read]);
    let first_line = request.lines().next().unwrap_or("");
    println!(
        "[Клиент #{} | {:?} | {}] {}",
        client_id, thread_id, peer, first_line
    );

    let (status_line, body) = if first_line.starts_with("GET /slow ") {
        println!("[Клиент #{}] Имитация долгого запроса (3 сек)...", client_id);
        thread::sleep(Duration::from_secs(3));
        (
            "HTTP/1.1 200 OK",
            format!(
                "<!DOCTYPE html>\n\
                <html lang=\"ru\">\n\
                <head>\n\
                    <meta charset=\"UTF-8\">\n\
                    <title>Медленный ответ</title>\n\
                </head>\n\
                <body>\n\
                    <h1>Медленный запрос завершён!</h1>\n\
                    <p>Подключение #{id} обработано в отдельном потоке ({tid:?}) без блокировки других клиентов.</p>\n\
                </body>\n\
                </html>",
                id = client_id,
                tid = thread_id
            ),
        )
    } else {
        (
            "HTTP/1.1 200 OK",
            format!(
                "<!DOCTYPE html>\n\
                <html lang=\"ru\">\n\
                <head>\n\
                    <meta charset=\"UTF-8\">\n\
                    <title>HTTP-сервер на Rust</title>\n\
                </head>\n\
                <body>\n\
                    <h1>Привет, мир!</h1>\n\
                    <p>Страница отдана многопоточным HTTP-сервером на TCP-сокетах (Rust).</p>\n\
                    <p>Номер подключения: #{id} (поток {tid:?})</p>\n\
                </body>\n\
                </html>",
                id = client_id,
                tid = thread_id
            ),
        )
    };

    let response = format!(
        "{}\r\n\
         Content-Type: text/html; charset=utf-8\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {}",
        status_line,
        body.len(),
        body
    );

    stream.write_all(response.as_bytes())?;
    stream.flush()?;
    Ok(())
}
