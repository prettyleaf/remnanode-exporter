# Установка

Короткая версия — в [README](../README.md#быстрый-старт). Здесь — всё, что
может пойти не так, и все настройки.

- [Панель: включить экспорт в стримы](#панель-включить-экспорт-в-стримы)
- [Экспортер](#экспортер)
- [API-токен](#api-токен)
- [GeoIP](#geoip)
- [Куда публиковать ClickHouse](#куда-публиковать-clickhouse)
- [Метрики самого экспортера](#метрики-самого-экспортера)
- [Обновление](#обновление)
- [Если не работает](#если-не-работает)

## Требования

- Remnawave **3.1.0+** (проверено на 3.4.5). Ниже 3.1.0 ноды останутся
  безымянными, а в запросах подписки не будет полей Subscription Response Rules.
- Docker Compose **2.23.1+**: конфиг ClickHouse лежит прямо в
  `docker-compose.yml` (`configs.content`).
- Экспортер ставится **на сервер панели**: ему нужен unix-сокет Valkey.
- Своя Grafana 10+ где угодно — ей нужен только доступ к порту 9000 ClickHouse.

## Панель: включить экспорт в стримы

В `.env` Remnawave:

```env
EXPORT_TO_STREAM_ENABLED=true
EXPORT_TO_STREAM_MAXLEN=100000
```

`EXPORT_TO_STREAM_MAXLEN` — это `MAXLEN ~` стрима: сколько сообщений хранится,
пока экспортер отстаёт. Дефолтных 3000 хватает на минуты; если экспортер
пролежит ночь, всё, что не влезло, пропадёт. 100 000 места почти не занимают.

Перезапустить панель: `docker compose down && docker compose up -d`.

### Проверить, что данные льются

Если в ClickHouse пусто, сначала стоит убедиться, что панель вообще пишет в
стримы. Для этого у Remnawave есть дебаггер:

```bash
cd /opt/remnawave
curl -o stream-debugger.yml https://raw.githubusercontent.com/prettyleaf/remnanode-exporter/main/deploy/remnawave/stream-debugger.yml
docker compose -f docker-compose.yml -f stream-debugger.yml up -d rw-stream-debugger
docker logs -f rw-stream-debugger
```

Пусто в логах — дело в панели, а не в экспортере. Дебаггер выключить сразу
после первых сообщений: он читает те же стримы.

## Экспортер

```bash
mkdir -p /opt/remnanode-exporter && cd /opt/remnanode-exporter
curl -o docker-compose.yml https://raw.githubusercontent.com/prettyleaf/remnanode-exporter/main/docker-compose.yml
curl -o .env https://raw.githubusercontent.com/prettyleaf/remnanode-exporter/main/.env.example
```

В `.env` обязательно поменять четыре вещи:

| Переменная | Что это |
| --- | --- |
| `CLICKHOUSE_PASSWORD` | любой длинный пароль, `openssl rand -hex 32` |
| `CLICKHOUSE_BIND` | адрес, на котором Grafana увидит ClickHouse — [ниже](#куда-публиковать-clickhouse) |
| `MAXMIND_ACCOUNT_ID`, `MAXMIND_LICENSE_KEY` | бесплатный ключ GeoLite2 — [ниже](#geoip) |
| `REMNAWAVE_API_TOKEN` | токен панели только на чтение — [ниже](#api-токен) |

```bash
docker compose up -d
docker compose logs -f exporter
```

В первых строках лога — версия панели (`panel_version`) и предупреждение, если
в панели не включён экспорт в стримы.

### Тома и сеть панели

Экспортер цепляется к тому `valkey-socket` и сети `remnawave-network`. Штатный
`docker-compose-prod.yml` панели объявляет оба с явным `name:`, так что префикса
compose-проекта на них нет и дефолты подходят. Если стек переименован:

```bash
docker volume ls  | grep valkey     # -> VALKEY_SOCKET_VOLUME в .env
docker network ls | grep remnawave  # -> REMNAWAVE_NETWORK в .env
```

### Valkey по TCP

Valkey в панели стартует с `--port 0`: TCP выключен, сокет — единственный вход.
Если у вас она всё-таки слушает порт:

```env
REDIS_URL=redis://:password@host:6379/1        # только пароль
REDIS_URL=redis://user:password@host:6379/1    # ACL, REDIS_USERNAME панели 3.3.0+
```

### Номер базы Valkey

Панель пишет стримы в базу `REDIS_DB` из своего `.env`, по умолчанию `1`. В
`REDIS_URL` должна стоять та же: `?db=1` у сокета, `/1` у TCP. Если номер
другой, ошибок не будет — экспортер молча ждёт на пустых стримах, а в ClickHouse
есть только ноды, юзеры и устройства. До v0.4.5 включительно `.env.example`
указывал базу `0`; в старом `.env` строку нужно поправить руками:

```env
REDIS_URL=unix:///var/run/valkey/valkey.sock?db=1
```

Проверить, что данные пошли:

```bash
curl -s http://127.0.0.1:9102/metrics | grep 'rows_inserted_total{table="user_usage"}'
```

## API-токен

Панель → Settings → API tokens. Все вызовы — чтение. Самый узкий токен,
который покрывает всё:

| Скоуп | Зачем | Без него |
| --- | --- | --- |
| `users:stream` | имена юзеров и их поля | `user-42` в дашбордах |
| `nodes:list` | имена нод и адреса для детекта каскадов | `node-1`, каскады в абузерах |
| `hwid-user-devices:list` | число HWID-устройств | колонка «Devices» пустая |
| `node-plugins:torrent-blocker-reports` | отчёты Torrent Blocker | торренты не видны |
| `system:metadata`, `system:configuration` | проверки на старте | проверки молча пропускаются |

Широкие `users:read`, `nodes:read` и т.п. тоже подходят. Без какого-то скоупа
соответствующая часть остаётся пустой, экспортер один раз пишет об этом в `INFO`.
Без токена вообще всё работает, но вместо имён будут `user-42` и `node-1`.

Секреты подписки (`shortUuid`, `subscriptionUrl`, ключи протоколов) экспортер не
читает и не хранит.

## GeoIP

Нужен бесплатный аккаунт [GeoLite2](https://www.maxmind.com/en/geolite2/signup):
`Account ID` и `License key` (Manage License Keys → Generate). Контейнер
`geoipupdate` качает `GeoLite2-City` и `GeoLite2-ASN` и обновляет раз в сутки,
экспортер подхватывает новые файлы сам (`GEOIP_RELOAD_INTERVAL`, по умолчанию 6h).

Без GeoIP пропадают страна, город, ASN и вместе с ними детект хостингов —
половина сигналов Abuse Radar. Поэтому в compose ключи обязательны.

## Куда публиковать ClickHouse

`CLICKHOUSE_BIND` — адрес хоста, на котором публикуется порт 9000. **Никогда
не `0.0.0.0`**: это нативный протокол без TLS, а docker-порты обходят UFW.

| Где Grafana | `CLICKHOUSE_BIND` | Host в датасорсе |
| --- | --- | --- |
| на этом же хосте, вне docker | `127.0.0.1` | `127.0.0.1` |
| на этом же хосте, в docker | `172.17.0.1` | `172.17.0.1` |
| на другом сервере, через NetBird / Tailscale / WireGuard | адрес этого хоста в VPN, `100.x.x.x` | тот же `100.x.x.x` |

Адрес порта меняется только при пересоздании контейнера: после правки —
`docker compose up -d`.

### VPN-адрес и перезагрузка

Если ClickHouse опубликован на адресе VPN-интерфейса (`wt0` у NetBird), после
ребута docker может стартовать раньше, чем у интерфейса появится адрес, — и
контейнер ClickHouse не поднимется (`cannot assign requested address`). Панель
это не задевает. Страховка:

```bash
( crontab -l 2>/dev/null; echo '@reboot sleep 90 && cd /opt/remnanode-exporter && docker compose up -d' ) | crontab -
```

## Метрики самого экспортера

`http://127.0.0.1:9102/metrics` — прочитано и провалено сообщений по стримам,
вставлено строк, латентность вставки, размеры справочников и
`remnanode_exporter_stream_pending` — отставание от стрима: если растёт, панель
скоро начнёт обрезать стрим по `EXPORT_TO_STREAM_MAXLEN`, на это есть
[готовый алерт](alerts.md). `remnanode_exporter_node_disabled` отличает ноду,
отключённую в панели, от упавшей.
`/healthz` пингует Redis.

Scrape-конфиг для vmagent/Prometheus —
[`deploy/vmagent/remnanode-exporter.yml`](../deploy/vmagent/remnanode-exporter.yml).
Порт 9102, потому что 9101 обычно занят cAdvisor'ом.

## Обновление

```bash
cd /opt/remnanode-exporter
curl -o docker-compose.yml https://raw.githubusercontent.com/prettyleaf/remnanode-exporter/main/docker-compose.yml
docker compose pull && docker compose up -d
```

Схема ClickHouse вшита в бинарь и обновляется на старте, руками ничего делать
не нужно. Дашборды — заново импортировать с галочкой «Overwrite» или, при
provisioning, просто заменить файлы.

## Если не работает

| Симптом | Причина | Что делать |
| --- | --- | --- |
| `set MAXMIND_ACCOUNT_ID in .env` при `up` | не заполнены ключи GeoLite2 | [GeoIP](#geoip) |
| `network remnawave-network not found` / `volume valkey-socket not found` | стек панели переименован | [Тома и сеть панели](#тома-и-сеть-панели) |
| `WARN` про `EXPORT_TO_STREAM_ENABLED` в логе | панель не пишет в стримы | [включить экспорт](#панель-включить-экспорт-в-стримы), перезапустить панель |
| Дашборды пустые, ошибок нет | стримы пусты | [дебаггер](#проверить-что-данные-льются) |
| `user-42`, `node-1` вместо имён | нет токена или скоупов | [API-токен](#api-токен) |
| Пустые страна, ASN, «Hosting» | GeoIP ещё не скачан или ключ неверный | `docker logs remnanode-geoipupdate` |
| ClickHouse не стартует после ребута | VPN-адрес появился позже docker | [cron-страховка](#vpn-адрес-и-перезагрузка) |
| Grafana: `connection refused` | см. [Grafana → Если не подключается](grafana.md#если-не-подключается) | |
