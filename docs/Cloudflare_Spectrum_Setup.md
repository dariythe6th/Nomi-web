# Настройка Cloudflare для Nomi

## Почему Spectrum заменён на Workers

Задание изначально описывает UDP-игру на порту 9000 и приложение Cloudflare Spectrum. Nomi — браузерное приложение с WebSocket, поэтому для него подходит HTTP(S)-прокси с поддержкой WebSocket. Spectrum для текущего транспорта не требуется.

У Cloudflare-аккаунта нет DNS-зоны, поэтому настроить собственную DNS-запись, зонные настройки Network/WAF и Spectrum-приложение нельзя. Вместо фиктивных настроек Nomi развёрнут на Cloudflare Workers с HTTPS/WSS на управляемом поддомене `workers.dev`.

## Развёрнутая конфигурация

- Публичный URL: <https://nomi-practice6.dunya-rodionova.workers.dev/>.
- `nomi-practice6` обслуживает статику и HTTP-маршруты.
- Durable Object `NomiRoom` держит демонстрационную комнату и WebSocket-соединения.
- Worker отвечает на запрос WebSocket upgrade и передаёт его Durable Object. Клиент подключается по WSS, потому что страница открывается по HTTPS.
- Прямой VM-origin отсутствует: не требуется открывать порты 80/443/3000 или поддерживать allowlist адресов Cloudflare на VM.
- Cloudflare edge DDoS protection применяется к запросам, поступающим на Worker. Для `/upload` добавлены ограничение тела 8 MB и учебный лимит 20 запросов на IP за минуту; 21-й тестовый запрос получил HTTP 429.

### Топология

```text
Браузер -- HTTPS/WSS :443 --> Cloudflare edge --> Worker nomi-practice6
                                                  |
                                                  +-- Durable Object NomiRoom
                                                  +-- статические файлы
```

### Что здесь сделано вместо настроек исходного задания

| Пункт исходного задания | Реализация для Nomi |
|---|---|
| UDP/Spectrum на игровом порту | WebSocket через Cloudflare Worker и Durable Object |
| DNS-запись с оранжевым облаком | Поддомен `workers.dev`, управляемый Cloudflare |
| WAF rate limit для домена `/upload` | Лимит Worker: 20 запросов на IP за минуту, максимум 8 MB на тело |
| Ограничение origin по IP Cloudflare | Отдельного публичного origin нет |
| Проверка клиентского IP | В Worker доступен `CF-Connecting-IP` |

`workers.dev` не позволяет настраивать zonal WAF/Spectrum-параметры собственного домена. Лимит `/upload` — демонстрационная защита уровня приложения, не эквивалент управляемому WAF-правилу. Для production на собственном домене нужно подключить DNS-зону и настроить WAF rate limit. Счётчики демонстрационного лимита находятся в памяти Durable Object и могут сброситься при его замене/перезапуске.

## Проверка

Развёртывание сделано командой `npm run deploy`; сборка прошла, Durable Object namespace `NomiRoom` создан. Проверки публичного Worker:

| Проверка | Результат |
|---|---|
| `GET /` | HTTP 200, заголовок страницы Nomi |
| `GET /shared/crypto.mjs` | HTTP 200, `text/javascript` |
| `GET /stats` | HTTP 200 |
| WSS handshake и валидный зашифрованный PING/PONG | Успешно |
| Подмена байта ciphertext | Пакет отвергнут; `authFail` вырос на 1 |
| 21 последовательный `POST /upload` | 20 приняты, последний получил HTTP 429 |
| Локальный Npcap Loopback | 48 пакетов, 0 dropped; HTTP 101 и бинарные WebSocket-кадры |

Снимки аккаунта Cloudflare и захват сетевого трафика не включены в публичный репозиторий, поскольку раскрывают сведения о развёртывании и сетевом окружении. Проверки можно повторить по шагам выше.

## Для собственного домена и настоящего Spectrum

Если транспорт Nomi будет заменён на UDP, а собственный домен и UDP-origin появятся, потребуется отдельная схема:

1. Добавить домен в Cloudflare и настроить DNS/NS.
2. Проверить, что план поддерживает Spectrum и нужный UDP-порт.
3. Создать Spectrum-приложение и DNS-маршрут к VM.
4. Закрыть UDP-порт origin от прямых клиентов согласно актуальной схеме Cloudflare и настроить передачу IP клиента, если она нужна для политики приложения.
5. Проверить подключение и адрес источника на origin; сохранить снимки панели и firewall.

Эти действия не относятся к текущему WebSocket Worker и не отмечены как выполненные.

## Официальные источники

- [Cloudflare WebSockets](https://developers.cloudflare.com/network/websockets/)
- [Workers Static Assets](https://developers.cloudflare.com/workers/static-assets/)
- [Durable Objects WebSockets](https://developers.cloudflare.com/durable-objects/best-practices/websockets/)
- [Cloudflare Spectrum](https://developers.cloudflare.com/spectrum/)
- [Cloudflare DDoS protection](https://developers.cloudflare.com/ddos-protection/)
