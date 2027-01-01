# Grafana

Своя Grafana в комплект не входит — подключается та, что уже есть (10+).

Источника два. Поведение аккаунтов (Node Load, Abuse Radar, Subscription
Requests) — из ClickHouse экспортера. Ноды и пинги (Nodes, Node, Pings) — из
Prometheus или VictoriaMetrics, куда собираются метрики панели. Нет
Prometheus — первые три дашборда работают и без него.

- [Через интерфейс](#через-интерфейс) — три шага руками
- [Через provisioning](#через-provisioning) — файлами, для docker / Ansible
- [Метрики панели и нод](#метрики-панели-и-нод) — для Nodes и Node
- [Дашборды](#дашборды)
- [Алерты в Telegram](alerts.md)
- [Если не подключается](#если-не-подключается)

## Через интерфейс

1. **Плагин.** В окружение контейнера Grafana —
   `GF_INSTALL_PLUGINS=grafana-clickhouse-datasource`, перезапустить. На Grafana
   12+ правильнее `GF_PLUGINS_PREINSTALL_SYNC=grafana-clickhouse-datasource`.
2. **Датасорс.** Connections → Add new connection → ClickHouse:
   - Server address — значение `CLICKHOUSE_BIND` из `.env` экспортера, port `9000`,
     protocol **Native**;
   - Default database `remnawave`, username и password — из `.env`.
   Для Nodes, Node и Pings — ещё датасорс Prometheus (или VictoriaMetrics, тип
   тот же), [что в него собирать](#метрики-панели-и-нод).
3. **Дашборды.** Скачать JSON и загрузить через Dashboards → New → Import:

   ```bash
   for d in nodes node pings node-load abuse-radar subscription-requests; do
     curl -O https://raw.githubusercontent.com/prettyleaf/remnanode-exporter/main/dashboards/$d.json
   done
   ```

   Датасорс в них — переменная, Grafana сама выберет подходящий.

## Через provisioning

`/etc/grafana/provisioning/datasources/clickhouse.yml`:

```yaml
apiVersion: 1
datasources:
  - name: ClickHouse
    uid: clickhouse
    type: grafana-clickhouse-datasource
    jsonData:
      host: 100.64.0.10          # CLICKHOUSE_BIND экспортера
      port: 9000
      protocol: native
      secure: false
      username: default
      defaultDatabase: remnawave
    secureJsonData:
      password: ${CLICKHOUSE_PASSWORD}

  # Prometheus или VictoriaMetrics с метриками панели
  - name: Prometheus
    uid: prometheus
    type: prometheus
    access: proxy
    url: http://127.0.0.1:8428
```

На uid `clickhouse` и `prometheus` ссылаются [правила алертов](alerts.md).

`/etc/grafana/provisioning/dashboards/remnawave.yml`:

```yaml
apiVersion: 1
providers:
  - name: remnawave
    folder: Remnawave
    type: file
    allowUiUpdates: true
    options:
      path: /var/lib/grafana/dashboards/remnawave
```

JSON из [`dashboards/`](../dashboards) — в
`/var/lib/grafana/dashboards/remnawave`. Обновить дашборды — заменить файлы,
Grafana перечитает их сама.

Плагин при provisioning обязателен до старта: без него датасорс не создастся
(`GF_PLUGINS_PREINSTALL_SYNC` / `GF_INSTALL_PLUGINS`, см. выше).

## Метрики панели и нод

Nodes и Node построены на `/metrics` самой панели: статус, онлайн, память, load
average, сеть и трафик по инбаундам. Панель отдаёт их на `127.0.0.1:3001` под
`METRICS_USER` / `METRICS_PASS` из своего `.env`. Конфиги для vmagent или
Prometheus:

| Что | Конфиг | Без него |
| --- | --- | --- |
| Панель | [`remnawave.yml`](../deploy/vmagent/remnawave.yml) | Nodes и Node пустые |
| Экспортер | [`remnanode-exporter.yml`](../deploy/vmagent/remnanode-exporter.yml) | отключённые в панели ноды выглядят упавшими |
| node_exporter на нодах | [`node-exporter.yml`](../deploy/vmagent/node-exporter.yml) | нет CPU, диска и TCP-соединений |
| xray-checker | [`xray-checker.yml`](../deploy/vmagent/xray-checker.yml) | Pings пустой, [установка](pings.md) |

У node_exporter лейбл `instance` должен совпадать с **именем ноды в панели**:
по нему дашборд понимает, чей это процессор и диск.

## Дашборды

Все связаны ссылками в шапке (время переносится), у всех одна раскладка:
сверху цифры, потом графики, потом главная таблица, ниже — детали по секциям.
Цвет появляется только там, где что-то не так.

**Nodes** (`rw-nodes`) — главная: все ноды одной таблицей, как в
[Beszel](https://beszel.dev). Точка статуса, CPU, память и диск полосками
(жёлтый с 65%, красный с 90%), load average в долях от ядер, сеть, онлайн,
аптайм. Клик по имени открывает ноду. Ниже онлайн и трафик по нодам, активные
алерты, пользователи; свёрнуто — процессы панели. Заменяет
[дашборд 25064](https://grafana.com/grafana/dashboards/25064-remnawave-monitoring-dashboard/):
метрики те же, плюс процессор и диск.

**Node** (`rw-node`) — одна нода подробно: статус, железо и графики парами — CPU
и load average, память и онлайн, диск и ввод-вывод, сеть и инбаунды Xray, разбивка
CPU (виден steal — соседи по хосту) и TCP-соединения. Внизу аккаунты, которые
грузят именно её, — из ClickHouse.

**Pings** (`rw-pings`) — локации глазами пользователя: отвечает ли, за сколько,
насколько хуже обычного, доступность за период. Нужен
[xray-checker](pings.md).

**Node Load** (`rw-node-load`) — кто грузит ноды прямо сейчас. Трафик по нодам,
топ-10 аккаунтов, таблица топ-талкеров с пиковыми Мбит/с за 5-минутку (короткий
всплеск не размазывается по часу) и долей от общего трафика, топ-5 аккаунтов
на каждой ноде. Сверху фильтр по нодам.

**Abuse Radar** (`rw-abuse-radar`) — главная таблица со `score`
([как считается](how-it-works.md#score)), торрентами, HWID-устройствами и
сквадами. Ниже: сколько сетей у аккаунта во времени, адреса с несколькими
аккаунтами, подключения из дата-центров (без собственных нод), страны и
Torrent Blocker. Свёрнуто: география каждого аккаунта.

**Subscription Requests** (`rw-sub-requests`) — запросы подписки по типу клиента,
самые активные аккаунты, таблица нарушителей, срабатывания правил SRR, клиенты,
страны и сети. Свёрнуто: сырой лог последних запросов.

## Если не подключается

`dial tcp 127.0.0.1:9000: connect: connection refused` — Grafana крутится в
docker, а `127.0.0.1` внутри её контейнера — это сам контейнер, не хост.
Поставить `CLICKHOUSE_BIND=172.17.0.1` в `.env` экспортера, `docker compose up -d`
и тот же адрес в датасорсе.

Проверить, что порт виден из контейнера Grafana (имя — из `docker ps`):

```bash
docker exec grafana wget -T3 -O- http://172.17.0.1:9000
# HTTP/1.0 400 Bad Request — достучались: ClickHouse не говорит HTTP на 9000
# Connection refused       — на этом адресе порт не опубликован
```

Grafana на другом сервере через VPN — то же самое с VPN-адресом; если
отвечает `timeout`, а не `refused`, смотреть ACL / политики VPN (нужен TCP 9000
от Grafana к серверу панели).
