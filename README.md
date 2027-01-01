<div align="center">

# remnanode-exporter

**Кто грузит ноды [Remnawave](https://github.com/remnawave) — и кто раздаёт подписку**<br>
Стримы панели → ClickHouse → дашборды в вашей Grafana и алерты в Telegram.

[![Release](https://img.shields.io/github/v/release/prettyleaf/remnanode-exporter?label=release)](https://github.com/prettyleaf/remnanode-exporter/releases/latest)
[![Docker](https://img.shields.io/badge/ghcr.io-amd64%20%7C%20arm64-blue?logo=docker&logoColor=white)](https://github.com/prettyleaf/remnanode-exporter/pkgs/container/remnanode-exporter)
[![Remnawave](https://img.shields.io/badge/Remnawave-3.1%20–%203.x-8b5cf6)](https://github.com/remnawave)

[Быстрый старт](#быстрый-старт) · [Установка](docs/install.md) · [Grafana](docs/grafana.md) · [Алерты](docs/alerts.md) · [Как это устроено](docs/how-it-works.md)

<br>

<img alt="Abuse Radar: таблица score, сети аккаунтов, общие адреса, дата-центры и Torrent Blocker" src="docs/screenshots/abuse-radar.png">

</div>

## Что умеет

- **Показывает, кто ест канал**: трафик по нодам и аккаунтам, пиковые Мбит/с за 5 минут, доля аккаунта от ноды.
- **Ловит раздачу и перепродажу подписки**: много сетей, стран и ASN у одного аккаунта, один адрес на нескольких аккаунтах, подключения из дата-центров.
- **Сводит всё в один `score`**: таблица абузеров, отсортированная по убыванию, — [формула](docs/how-it-works.md#score) правится под себя.
- **Видит скрипты и парсеры**: частота запросов подписки, `curl` / `python` / боты в User-Agent, срабатывания правил SRR.
- **Подтягивает из API панели** то, чего нет в стримах: Torrent Blocker, HWID-устройства, имена юзеров и нод.
- **Показывает все ноды одной таблицей** в стиле [Beszel](https://beszel.dev): CPU, память, диск, сеть, онлайн — и страница каждой ноды.
- **Пишет в Telegram**, в чат или отдельную тему: нода упала, онлайн обвалился, пинг вырос и держится, появился абузер — [16 правил](docs/alerts.md).
- **Не путает каскады с абузерами**: адреса собственных нод исключаются из подсчёта.
- **Один Go-бинарь**, образ для `amd64` и `arm64`. Схема ClickHouse вшита и обновляется сама.

## Быстрый старт

**1. Включить экспорт в панели.** В `.env` Remnawave, затем перезапустить панель:

```env
EXPORT_TO_STREAM_ENABLED=true
EXPORT_TO_STREAM_MAXLEN=100000
```

**2. Поставить экспортер рядом с панелью** — ему нужен сокет Valkey:

```bash
mkdir -p /opt/remnanode-exporter && cd /opt/remnanode-exporter
curl -o docker-compose.yml https://raw.githubusercontent.com/prettyleaf/remnanode-exporter/main/docker-compose.yml
curl -o .env https://raw.githubusercontent.com/prettyleaf/remnanode-exporter/main/.env.example
nano .env    # CLICKHOUSE_PASSWORD, CLICKHOUSE_BIND, MAXMIND_*, REMNAWAVE_API_TOKEN
docker compose up -d
```

- `MAXMIND_ACCOUNT_ID` / `MAXMIND_LICENSE_KEY` — бесплатный ключ [GeoLite2](https://www.maxmind.com/en/geolite2/signup).
- `REMNAWAVE_API_TOKEN` — токен панели только на чтение, [список скоупов](docs/install.md#api-токен).
- `CLICKHOUSE_BIND` — адрес, по которому Grafana достучится до ClickHouse: `127.0.0.1`, `172.17.0.1` для Grafana в docker или адрес в VPN. [Подробнее](docs/install.md#куда-публиковать-clickhouse).

**3. Подключить Grafana**: плагин `grafana-clickhouse-datasource`, датасорс ClickHouse
(порт `9000`, протокол Native, база `remnawave`) и импорт JSON из
[`dashboards/`](dashboards). По шагам и через provisioning — [docs/grafana.md](docs/grafana.md).

**4. По желанию**: [метрики панели](docs/grafana.md#метрики-панели-и-нод) для
дашбордов Nodes и Node, [алерты в Telegram](docs/alerts.md),
[пинги через xray-checker](docs/pings.md).

Не появились данные — таблица [«Если не работает»](docs/install.md#если-не-работает).

## Дашборды

- **Nodes** — все ноды одной таблицей, клик открывает ноду.
- **Node** — одна нода: железо, сеть, инбаунды Xray и аккаунты, которые её грузят.
- **Pings** — доступность и отклик каждой локации глазами пользователя.
- **Abuse Radar** (сверху) — таблица `score`, сети и страны аккаунтов, общие адреса, дата-центры, Torrent Blocker.
- **Node Load** — кто грузит ноды прямо сейчас: трафик по нодам, топ аккаунтов, пики за 5 минут, топ-5 на каждой ноде.
- **Subscription Requests** — кто и чем тянет подписку: клиенты, скрипты, правила SRR, страны и сети.

<img alt="Nodes: таблица нод со статусом, CPU, памятью, диском, сетью и онлайном" src="docs/screenshots/nodes.png">

<table>
  <tr>
    <td width="50%"><img alt="Node: графики одной ноды" src="docs/screenshots/node.png"></td>
    <td width="50%"><img alt="Pings: отклик и доступность локаций" src="docs/screenshots/pings.png"></td>
  </tr>
  <tr>
    <td align="center"><sub>Node</sub></td>
    <td align="center"><sub>Pings</sub></td>
  </tr>
  <tr>
    <td width="50%"><img alt="Node Load: трафик по нодам, топ аккаунтов и топ-талкеры" src="docs/screenshots/node-load.png"></td>
    <td width="50%"><img alt="Subscription Requests: типы клиентов, нарушители, правила SRR" src="docs/screenshots/subscription-requests.png"></td>
  </tr>
  <tr>
    <td align="center"><sub>Node Load</sub></td>
    <td align="center"><sub>Subscription Requests</sub></td>
  </tr>
</table>

<sub>Скриншоты сняты на демо-данных.</sub>

Nodes и Node — переделанный [дашборд 25064](https://grafana.com/grafana/dashboards/25064-remnawave-monitoring-dashboard/)
на тех же метриках панели; если он уже стоит, конфликтовать они не будут.

## Документация

- [Установка](docs/install.md): требования, токен и скоупы, GeoIP, ClickHouse за VPN, обновление, если не работает
- [Grafana](docs/grafana.md): через интерфейс или provisioning, метрики панели и нод, описание дашбордов
- [Алерты в Telegram](docs/alerts.md): бот, чат и тема, список правил, пороги
- [Пинги](docs/pings.md): xray-checker на отдельном сервере
- [Как это устроено](docs/how-it-works.md): сигналы и `score`, стримы и API панели, каскадные ноды, внутренности, разработка

## Лицензия

MIT.
