# Grafana

Своя Grafana в комплект не входит — подключается та, что уже есть (10+).
Дашборды живут рядом с
[дашбордом 25064](https://grafana.com/grafana/dashboards/25064-remnawave-monitoring-dashboard/)
и не конфликтуют с ним: там Prometheus-метрики железа и панели, здесь —
поведение аккаунтов из ClickHouse.

- [Через интерфейс](#через-интерфейс) — три шага руками
- [Через provisioning](#через-provisioning) — файлами, для docker / Ansible
- [Дашборды](#дашборды)
- [Если не подключается](#если-не-подключается)

## Через интерфейс

1. **Плагин.** В окружение контейнера Grafana —
   `GF_INSTALL_PLUGINS=grafana-clickhouse-datasource`, перезапустить. На Grafana
   12+ правильнее `GF_PLUGINS_PREINSTALL_SYNC=grafana-clickhouse-datasource`.
2. **Датасорс.** Connections → Add new connection → ClickHouse:
   - Server address — значение `CLICKHOUSE_BIND` из `.env` экспортера, port `9000`,
     protocol **Native**;
   - Default database `remnawave`, username и password — из `.env`.
3. **Дашборды.** Скачать три JSON и загрузить через Dashboards → New → Import:

   ```bash
   for d in node-load abuse-radar subscription-requests; do
     curl -O https://raw.githubusercontent.com/prettyleaf/remnanode-exporter/main/dashboards/$d.json
   done
   ```

   Датасорс в них — переменная, Grafana сама выберет ClickHouse.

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
```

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

Три JSON из [`dashboards/`](../dashboards) — в
`/var/lib/grafana/dashboards/remnawave`. Обновить дашборды — заменить файлы,
Grafana перечитает их сама.

Плагин при provisioning обязателен до старта: без него датасорс не создастся
(`GF_PLUGINS_PREINSTALL_SYNC` / `GF_INSTALL_PLUGINS`, см. выше).

## Дашборды

Все три связаны ссылками в шапке (время переносится), у всех одна раскладка:
сверху цифры, потом графики, потом главная таблица, ниже — детали по секциям.
Цвет появляется только там, где что-то не так.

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
