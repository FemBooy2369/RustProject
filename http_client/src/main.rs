use std::env;
use std::io::{self, Read, Write};
use std::net::TcpStream;

fn main() {
    let args: Vec<String> = env::args().collect();

    let host = args.get(1).map(String::as_str).unwrap_or("example.com");
    let port: u16 = args
        .get(2)
        .and_then(|p| p.parse().ok())
        .unwrap_or(80);
    let path = args.get(3).map(String::as_str).unwrap_or("/");

    if let Err(e) = run_client(host, port, path) {
        eprintln!("Ошибка клиента: {}", e);
    }
}

fn run_client(host: &str, port: u16, path: &str) -> io::Result<()> {
    let address = format!("{}:{}", host, port);
    println!("Подключение к {}...", address);

    let mut stream = TcpStream::connect(&address)?;

    let request = format!(
        "GET {} HTTP/1.1\r\n\
         Host: {}\r\n\
         User-Agent: RustSocketClient/1.0\r\n\
         Connection: close\r\n\
         \r\n",
        path, host
    );

    stream.write_all(request.as_bytes())?;
    stream.flush()?;

    let mut response_bytes = Vec::new();
    stream.read_to_end(&mut response_bytes)?;

    let response = String::from_utf8_lossy(&response_bytes);

    if let Some((headers, body)) = response
        .split_once("\r\n\r\n")
        .or_else(|| response.split_once("\n\n"))
    {
        println!("\n=== ЗАГОЛОВКИ ОТВЕТА ===\n{}", headers);
        println!("\n=== ТЕЛО ОТВЕТА (HTML) ===\n{}", body);
    } else {
        println!("\n=== ПОЛНЫЙ ОТВЕТ ===\n{}", response);
    }

    Ok(())
}
