# HTTP-клиент на сокетах (Rust)

Простейший HTTP-клиент, реализованный исключительно на стандартных TCP-сокетах (`std::net::TcpStream`) без сторонних библиотек.

## Запуск

Запрос по умолчанию к `example.com:80/`:
```bash
cargo run
```

Запрос к внешнему сайту:
```bash
cargo run -- example.com 80 /
cargo run -- httpforever.com 80 /
```

Запрос к локальному многопоточному серверу (`http_server`):
```bash
cargo run -- 127.0.0.1 8080 /
cargo run -- 127.0.0.1 8080 /slow
```
