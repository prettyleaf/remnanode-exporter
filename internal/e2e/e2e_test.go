// Package e2e verifies the ClickHouse schema and every dashboard query against
// a real ClickHouse server.
//
// The test is opt-in:
//
//	CLICKHOUSE_TEST_ADDR=127.0.0.1:9000 go test ./internal/e2e/...
//
// It creates (and reuses) the database named by CLICKHOUSE_TEST_DB, default
// remnawave_e2e, so it never touches a production database unless you point it
// at one on purpose.
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"remnanode-exporter/internal/consumer"
	"remnanode-exporter/internal/dict"
	"remnanode-exporter/internal/geoip"
	"remnanode-exporter/internal/model"
	"remnanode-exporter/internal/schema"
	"remnanode-exporter/internal/sink"
)

const dashboardDir = "../../dashboards"

func testDB() string {
	if v := os.Getenv("CLICKHOUSE_TEST_DB"); v != "" {
		return v
	}
	return "remnawave_e2e"
}

func connect(t *testing.T) (*sink.Writer, *slog.Logger) {
	t.Helper()
	addr := os.Getenv("CLICKHOUSE_TEST_ADDR")
	if addr == "" {
		t.Skip("set CLICKHOUSE_TEST_ADDR to run the ClickHouse end-to-end test")
	}
	opts := sink.Options{
		Addrs:    []string{addr},
		Database: testDB(),
		Username: envOr("CLICKHOUSE_TEST_USER", "default"),
		Password: os.Getenv("CLICKHOUSE_TEST_PASSWORD"),
	}
	ctx := context.Background()
	if err := sink.EnsureDatabase(ctx, opts); err != nil {
		t.Fatalf("ensure database: %v", err)
	}
	w, err := sink.Connect(ctx, opts)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if err := schema.Apply(ctx, w, log); err != nil {
		t.Fatalf("apply schema: %v", err)
	}
	return w, log
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// TestSchemaAndPipeline pushes rows through the real decoders and checks that
// the rollup materialised views fill in.
func TestSchemaAndPipeline(t *testing.T) {
	w, log := connect(t)
	ctx := context.Background()
	seed(ctx, t, w, log)

	var usage uint64
	if err := w.Conn().QueryRow(ctx,
		fmt.Sprintf("SELECT sum(bytes) FROM %s.usage_5m", testDB())).Scan(&usage); err != nil {
		t.Fatalf("read usage_5m: %v", err)
	}
	if usage == 0 {
		t.Error("usage_5m rollup is empty; the materialised view did not fire")
	}

	var networks uint64
	if err := w.Conn().QueryRow(ctx, fmt.Sprintf(
		"SELECT uniqMerge(prefixes) FROM %s.user_conn_5m WHERE user_id = 1001", testDB())).Scan(&networks); err != nil {
		t.Fatalf("read user_conn_5m: %v", err)
	}
	if networks < 2 {
		t.Errorf("user 1001 should show at least 2 distinct networks, got %d", networks)
	}

	var scripted uint64
	if err := w.Conn().QueryRow(ctx, fmt.Sprintf(
		"SELECT sum(scripted) FROM %s.sub_req_5m", testDB())).Scan(&scripted); err != nil {
		t.Fatalf("read sub_req_5m: %v", err)
	}
	if scripted == 0 {
		t.Error("expected the curl subscription fetch to be counted as scripted")
	}

	var blocked uint64
	if err := w.Conn().QueryRow(ctx, fmt.Sprintf(
		"SELECT sum(blocked) FROM %s.sub_req_5m WHERE user_id = 1001", testDB())).Scan(&blocked); err != nil {
		t.Fatalf("read sub_req_5m: %v", err)
	}
	if blocked == 0 {
		t.Error("expected the fetches a response rule refused to be counted as blocked")
	}
}

// TestSchemaUpgradesExistingTables covers the path a released exporter takes on
// an existing ClickHouse volume: the CREATE statements are no-ops there, so the
// columns added for Remnawave 3.1 only appear if the ALTERs run.
func TestSchemaUpgradesExistingTables(t *testing.T) {
	w, log := connect(t)
	ctx := context.Background()

	// The materialised view reads all three columns, so it goes back to its
	// pre-3.1 shape first.
	if err := w.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s.sub_req_5m_mv MODIFY QUERY
SELECT
    toStartOfFiveMinute(ts) AS ts5,
    user_id,
    count() AS requests,
    uniqState(ip) AS ips,
    uniqState(ip_prefix) AS prefixes,
    uniqState(asn) AS asns,
    uniqStateIf(country, country != '') AS countries,
    uniqState(user_agent) AS uas,
    countIf(ua_kind IN ('script', 'bot')) AS scripted
FROM %s.sub_requests
GROUP BY ts5, user_id`, testDB(), testDB())); err != nil {
		t.Fatalf("revert sub_req_5m_mv: %v", err)
	}
	// Same for the connection rollup, which learned about own-node addresses.
	if err := w.Exec(ctx, fmt.Sprintf(`ALTER TABLE %s.user_conn_5m_mv MODIFY QUERY
SELECT
    toStartOfFiveMinute(ts) AS ts5,
    user_id,
    uniqState(ip) AS ips,
    uniqState(ip_prefix) AS prefixes,
    uniqState(asn) AS asns,
    uniqStateIf(country, country != '') AS countries,
    uniqState(node_id) AS nodes,
    uniqStateIf(ip, is_hosting = 1) AS hosting_ips
FROM %s.node_connections
GROUP BY ts5, user_id`, testDB(), testDB())); err != nil {
		t.Fatalf("revert user_conn_5m_mv: %v", err)
	}

	dropped := []struct{ table, column string }{
		{"sub_requests", "srr_response_type"},
		{"sub_requests", "srr_rule_name"},
		{"sub_req_5m", "blocked"},
		{"node_connections", "is_infra"},
		{"user_conn_5m", "infra_ips"},
		{"dim_users", "traffic_limit_strategy"},
		{"dim_users", "used_traffic_bytes"},
		{"dim_users", "lifetime_used_traffic_bytes"},
		{"dim_users", "telegram_id"},
		{"dim_users", "internal_squads"},
		{"dim_users", "created_at"},
		{"dim_users", "online_at"},
		{"dim_users", "first_connected_at"},
		{"dim_users", "sub_revoked_at"},
		{"dim_users", "last_connected_node_uuid"},
		{"dim_nodes", "address"},
		{"dim_nodes", "provider"},
		{"dim_nodes", "tags"},
	}
	for _, d := range dropped {
		if err := w.Exec(ctx, fmt.Sprintf("ALTER TABLE %s.%s DROP COLUMN IF EXISTS %s",
			testDB(), d.table, d.column)); err != nil {
			t.Fatalf("drop %s.%s: %v", d.table, d.column, err)
		}
	}

	if err := schema.Apply(ctx, w, log); err != nil {
		t.Fatalf("re-apply schema: %v", err)
	}

	for _, d := range dropped {
		var n uint64
		if err := w.Conn().QueryRow(ctx,
			"SELECT count() FROM system.columns WHERE database = ? AND table = ? AND name = ?",
			testDB(), d.table, d.column).Scan(&n); err != nil {
			t.Fatalf("read system.columns: %v", err)
		}
		if n != 1 {
			t.Errorf("%s.%s was not restored by the schema upgrade", d.table, d.column)
		}
	}

	// The rollups have to be recording refused fetches and own-node
	// addresses again.
	seed(ctx, t, w, log)
	var blocked uint64
	if err := w.Conn().QueryRow(ctx, fmt.Sprintf(
		"SELECT sum(blocked) FROM %s.sub_req_5m", testDB())).Scan(&blocked); err != nil {
		t.Fatalf("read sub_req_5m: %v", err)
	}
	if blocked == 0 {
		t.Error("the upgraded materialised view is not counting blocked fetches")
	}
	var infra uint64
	if err := w.Conn().QueryRow(ctx, fmt.Sprintf(
		"SELECT uniqMerge(infra_ips) FROM %s.user_conn_5m WHERE user_id = 1003", testDB())).Scan(&infra); err != nil {
		t.Fatalf("read user_conn_5m: %v", err)
	}
	if infra == 0 {
		t.Error("the upgraded materialised view is not counting own-node addresses")
	}
}

// TestAbuseViewRanksTheSharedAccountFirst checks the scoring actually works.
func TestAbuseViewRanksTheSharedAccountFirst(t *testing.T) {
	w, log := connect(t)
	ctx := context.Background()
	seed(ctx, t, w, log)

	rows, err := w.Conn().Query(ctx, fmt.Sprintf(`
SELECT user_id, score, countries, prefixes, hosting_ips
FROM %s.v_user_abuse(from = toDateTime(now() - 7200), to = toDateTime(now() + 600))
ORDER BY score DESC`, testDB()))
	if err != nil {
		t.Fatalf("query v_user_abuse: %v", err)
	}
	defer rows.Close()

	type row struct {
		userID                       uint64
		score                        float64
		countries, prefixes, hosting uint64
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.userID, &r.score, &r.countries, &r.prefixes, &r.hosting); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	if len(got) == 0 {
		t.Fatal("v_user_abuse returned nothing")
	}
	if got[0].userID != 1001 {
		t.Errorf("top scorer = %d, want 1001 (the shared account): %+v", got[0].userID, got)
	}
	if got[0].score <= 0 {
		t.Errorf("top score = %v, want > 0", got[0].score)
	}

	byUser := func(id uint64) (torrents, devices uint64, score float64) {
		t.Helper()
		if err := w.Conn().QueryRow(ctx, fmt.Sprintf(`
SELECT torrent_reports, hwid_devices, score
FROM %s.v_user_abuse(from = toDateTime(now() - 7200), to = toDateTime(now() + 600))
WHERE user_id = ?`, testDB()), id).Scan(&torrents, &devices, &score); err != nil {
			t.Fatalf("read v_user_abuse for %d: %v", id, err)
		}
		return torrents, devices, score
	}

	// Every seed adds three distinct reports, each written twice; FINAL keeps
	// the second copy from counting, so the count is a multiple of three.
	if torrents, _, score := byUser(1002); torrents == 0 || torrents%3 != 0 || score < 30 {
		t.Errorf("user 1002: torrent_reports = %d, score = %v; want a multiple of 3 and score >= 30", torrents, score)
	}
	// Only the newest HWID sync counts: the device deleted since is gone.
	if _, devices, _ := byUser(1001); devices != 2 {
		t.Errorf("user 1001: hwid_devices = %d, want 2", devices)
	}
	// A chained node's service account: lots of traffic from a datacenter,
	// but every address is one of the panel's own nodes.
	if _, _, score := byUser(1003); score != 0 {
		t.Errorf("user 1003 (own-node account): score = %v, want 0", score)
	}
}

// TestDashboardQueries executes every rawSql found in the provisioned
// dashboards, so a typo in a panel fails the build rather than the dashboard.
func TestDashboardQueries(t *testing.T) {
	w, log := connect(t)
	ctx := context.Background()
	seed(ctx, t, w, log)

	files, err := filepath.Glob(filepath.Join(dashboardDir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatalf("no dashboards found in %s", dashboardDir)
	}

	total := 0
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var dash struct {
			Title      string      `json:"title"`
			Panels     []dashPanel `json:"panels"`
			Templating struct {
				List []struct {
					Name     string `json:"name"`
					AllValue string `json:"allValue"`
					// Query is an object for SQL-backed variables and a plain
					// string for the datasource picker, hence the deferred decode.
					Query json.RawMessage `json:"query"`
				} `json:"list"`
			} `json:"templating"`
		}
		if err := json.Unmarshal(raw, &dash); err != nil {
			t.Fatalf("%s: %v", file, err)
		}

		// Every query runs once per way Grafana can expand $node: a picked
		// list, the custom All value (inserted verbatim, unescaped), and an
		// empty list, which is what All becomes on an empty database when no
		// custom All value is set.
		nodeValues := []string{"'node-1', 'node-2'", ""}
		for _, v := range dash.Templating.List {
			if v.Name == "node" && v.AllValue != "" {
				nodeValues = append(nodeValues, v.AllValue)
			}
		}

		for _, v := range dash.Templating.List {
			var q struct {
				RawSQL string `json:"rawSql"`
			}
			if json.Unmarshal(v.Query, &q) != nil || q.RawSQL == "" {
				continue
			}
			total++
			runQuery(ctx, t, w, dash.Title+" / $"+v.Name, q.RawSQL, nodeValues)
		}
		for _, p := range flattenPanels(dash.Panels) {
			for _, tg := range p.Targets {
				if tg.RawSQL == "" {
					continue
				}
				total++
				runQuery(ctx, t, w, dash.Title+" / "+p.Title, tg.RawSQL, nodeValues)
			}
		}
	}
	t.Logf("executed %d dashboard queries", total)
}

// dashPanel is the part of a Grafana panel the query test needs. A collapsed
// row keeps its panels nested inside itself rather than at the top level.
type dashPanel struct {
	Title   string `json:"title"`
	Targets []struct {
		RawSQL string `json:"rawSql"`
	} `json:"targets"`
	Panels []dashPanel `json:"panels"`
}

func flattenPanels(ps []dashPanel) []dashPanel {
	var out []dashPanel
	for _, p := range ps {
		out = append(out, p)
		out = append(out, flattenPanels(p.Panels)...)
	}
	return out
}

func runQuery(ctx context.Context, t *testing.T, w *sink.Writer, name, rawSQL string, nodeValues []string) {
	t.Helper()
	if !strings.Contains(rawSQL, "${node:sqlstring}") {
		nodeValues = nodeValues[:1]
	}
	for _, node := range nodeValues {
		query := expandMacros(rawSQL, node)
		rows, err := w.Conn().Query(ctx, query)
		if err != nil {
			t.Errorf("%s ($node = %q): %v\n--- query ---\n%s", name, node, err, query)
			continue
		}
		for rows.Next() {
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Errorf("%s ($node = %q): %v\n--- query ---\n%s", name, node, err, query)
		}
	}
}

var (
	reTimeFilter   = regexp.MustCompile(`\$__timeFilter\(([^)]*)\)`)
	reTimeInterval = regexp.MustCompile(`\$__timeInterval\(([^)]*)\)`)
)

// expandMacros substitutes the Grafana ClickHouse datasource macros the same
// way the plugin does, so the queries can run outside Grafana. node is what
// ${node:sqlstring} expands to.
func expandMacros(q, node string) string {
	const from = "toDateTime(now() - 86400)"
	const to = "toDateTime(now() + 600)"

	q = strings.ReplaceAll(q, "remnawave.", testDB()+".")
	q = reTimeInterval.ReplaceAllString(q, "toStartOfInterval(toDateTime($1), INTERVAL 300 SECOND)")
	q = reTimeFilter.ReplaceAllString(q, "$1 >= "+from+" AND $1 <= "+to)
	q = strings.ReplaceAll(q, "$__interval_s", "300")
	q = strings.ReplaceAll(q, "$__fromTime", from)
	q = strings.ReplaceAll(q, "$__toTime", to)
	q = strings.ReplaceAll(q, "${node:sqlstring}", node)
	return q
}

// ownNodes stands in for the panel's own node addresses.
type ownNodes map[string]bool

func (o ownNodes) Contains(ip string) bool { return o[ip] }

// seed writes a small, deliberately shaped dataset:
//
//	user 1001 — one subscription, four networks in three countries, one of them
//	            a hosting ASN, plus scripted subscription fetches (the abuser);
//	            two HWID devices, a third deleted in the panel since
//	user 1002 — a single network, one client (the normal subscriber), but
//	            caught by the Torrent Blocker three times
//	user 1003 — a chained node's service account: heavy traffic, connecting
//	            only from one of the panel's own node addresses
func seed(ctx context.Context, t *testing.T, w *sink.Writer, log *slog.Logger) {
	t.Helper()
	geo := geoip.New(os.Getenv("GEOIP_CITY_DB"), os.Getenv("GEOIP_ASN_DB"), nil, log)
	t.Cleanup(geo.Close)

	now := time.Now().UTC().Truncate(5 * time.Minute)
	stamp := func(offset time.Duration) string {
		return now.Add(offset).Format(time.RFC3339Nano)
	}

	usage := consumer.UserUsageDecoder{}
	conns := consumer.NodeConnectionsDecoder{Geo: geo, Infra: ownNodes{"203.0.113.7": true}}
	subs := consumer.SubRequestDecoder{Geo: geo}

	insert := func(dec consumer.Decoder, fields model.Fields) {
		t.Helper()
		rows, err := dec.Decode(fields)
		if err != nil {
			t.Fatalf("decode %s: %v", dec.Stream(), err)
		}
		if err := w.Insert(ctx, dec.Table(), dec.Columns(), rows); err != nil {
			t.Fatalf("insert %s: %v", dec.Table(), err)
		}
	}

	for i := 0; i < 3; i++ {
		off := time.Duration(-i*5) * time.Minute
		insert(usage, model.Fields{
			"v": "1", "nodeId": "1", "ts": stamp(off),
			"records": "1001:53687091200;1002:1073741824",
		})
		insert(usage, model.Fields{
			"v": "1", "nodeId": "2", "ts": stamp(off),
			"records": "1001:10737418240;1003:107374182400",
		})

		insert(conns, model.Fields{
			"v": "1", "nodeId": "1", "ts": stamp(off),
			"users": fmt.Sprintf(`[
              {"userId":"1001","ips":[
                {"ip":"77.88.55.60","lastSeen":%q},
                {"ip":"8.8.8.8","lastSeen":%q},
                {"ip":"1.1.1.1","lastSeen":%q},
                {"ip":"2a02:6ea0:c700::1","lastSeen":%q}]},
              {"userId":"1002","ips":[{"ip":"77.88.55.70","lastSeen":%q}]}]`,
				stamp(off), stamp(off), stamp(off), stamp(off), stamp(off)),
		})
		insert(conns, model.Fields{
			"v": "1", "nodeId": "2", "ts": stamp(off),
			"users": fmt.Sprintf(`[{"userId":"1001","ips":[{"ip":"77.88.55.60","lastSeen":%q}]},
              {"userId":"1003","ips":[{"ip":"203.0.113.7","lastSeen":%q}]}]`, stamp(off), stamp(off)),
		})

		insert(subs, model.Fields{
			"v": "1", "userId": "1001", "requestAt": stamp(off),
			"requestIp": "8.8.8.8", "userAgent": "curl/8.5.0",
			// Panels before 3.4.4 wrote the transposed spelling; see
			// model.ParseSubRequest.
			"ssrResponseType": "BLOCK", "srrRuleName": "block-legacy-clients",
		})
		insert(subs, model.Fields{
			"v": "1", "userId": "1001", "requestAt": stamp(off + time.Minute),
			"requestIp": "1.1.1.1", "userAgent": "python-requests/2.31.0",
			"ssrResponseType": "SOCKET_DROP", "srrRuleName": "block-legacy-clients",
		})
		insert(subs, model.Fields{
			"v": "1", "userId": "1002", "requestAt": stamp(off),
			"requestIp": "77.88.55.70", "userAgent": "Happ/1.24.0",
			"srrResponseType": "XRAY_JSON",
		})
	}

	// The normal subscriber turns out to torrent: three reports, each written
	// twice the way the poller's overlap re-reads them.
	reportID := uint64(now.UnixNano())
	var torrents [][]any
	for i := 0; i < 3; i++ {
		row := []any{
			now.Add(time.Duration(-i) * time.Minute), reportID + uint64(i), uint64(1), uint64(1002),
			"77.88.55.70", "77.88.55.0/24", "RU", "", uint32(13238), "YANDEX LLC", uint8(0),
			uint8(1), uint32(3600), "tcp:198.51.100.20:6881", "tcp", "bittorrent", "VLESS_REALITY", "BLOCK",
		}
		torrents = append(torrents, row, row)
	}
	if err := w.Insert(ctx, "torrent_reports",
		[]string{"ts", "report_id", "node_id", "user_id", "ip", "ip_prefix", "country", "city", "asn",
			"as_org", "is_hosting", "blocked", "block_seconds", "destination", "network", "protocol",
			"inbound_tag", "outbound_tag"},
		torrents); err != nil {
		t.Fatalf("insert torrent_reports: %v", err)
	}

	// Two HWID syncs: the older one still lists a device deleted since.
	hwidCols := []string{"user_id", "hwid", "platform", "os_version", "device_model", "user_agent",
		"request_ip", "created_at", "updated_at", "synced_at"}
	device := func(hwid string, synced time.Time) []any {
		return []any{uint64(1001), hwid, "iOS", "18.0", "iPhone", "Happ/1.24.0", "8.8.8.8", now, now, synced}
	}
	older, newest := time.Now().UTC().Add(-time.Minute), time.Now().UTC()
	if err := w.Insert(ctx, "dim_hwid_devices", hwidCols, [][]any{
		device("hw-a", older), device("hw-b", older), device("hw-deleted", older),
	}); err != nil {
		t.Fatalf("insert dim_hwid_devices: %v", err)
	}
	if err := w.Insert(ctx, "dim_hwid_devices", hwidCols, [][]any{
		device("hw-a", newest), device("hw-b", newest),
	}); err != nil {
		t.Fatalf("insert dim_hwid_devices: %v", err)
	}

	// Dimensions, so the name-resolving views return something readable.
	if err := w.Insert(ctx, "dim_users",
		[]string{"user_id", "username", "status", "tag", "traffic_limit_bytes", "hwid_device_limit", "expire_at", "updated_at"},
		[][]any{
			{uint64(1001), "sharer", "ACTIVE", "VIP", uint64(0), int64(2), now.Add(720 * time.Hour), now},
			{uint64(1002), "normal", "ACTIVE", "", uint64(0), int64(3), now.Add(720 * time.Hour), now},
		}); err != nil {
		t.Fatalf("insert dim_users: %v", err)
	}
	if err := w.Insert(ctx, "dim_nodes",
		[]string{"node_id", "uuid", "name", "country_code", "updated_at"},
		[][]any{
			{uint64(1), "11111111-1111-4111-8111-111111111111", "node-1", "DE", now},
			{uint64(2), "22222222-2222-4222-8222-222222222222", "node-2", "NL", now},
		}); err != nil {
		t.Fatalf("insert dim_nodes: %v", err)
	}
}

// fakePanel answers every endpoint the dictionary syncer calls, the way
// Remnawave 3.4.5 shapes them. Ids start at 2001 so nothing here collides
// with the seed; the two torrent reports are reportID and reportID+1.
func fakePanel(t *testing.T, reportsAt time.Time, reportID int64) *httptest.Server {
	t.Helper()
	ts := func(d time.Duration) string { return reportsAt.Add(d).Format(time.RFC3339Nano) }
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/system/metadata":
			fmt.Fprint(w, `{"response":{"version":"3.4.5"}}`)
		case "/api/system/configuration":
			fmt.Fprint(w, `{"response":{"service":{"exportToRedisStream":true},"misc":{"userUsageIgnoreBelowBytes":0}}}`)
		case "/api/users/stream":
			fmt.Fprint(w, `{"response":{"hasMore":false,"nextCursor":null,"users":[
				{"id":2001,"username":"torrenter","status":"ACTIVE","trafficLimitBytes":0,
				 "trafficLimitStrategy":"NO_RESET","expireAt":"2027-01-01T00:00:00.000Z","telegramId":555,
				 "tag":null,"hwidDeviceLimit":2,"subRevokedAt":null,"createdAt":"2026-10-01T00:00:00.000Z",
				 "activeInternalSquads":[{"uuid":"a","name":"Default"}],
				 "userTraffic":{"usedTrafficBytes":1024,"lifetimeUsedTrafficBytes":2048,
				  "onlineAt":null,"firstConnectedAt":null,"lastConnectedNodeUuid":null}}]}}`)
		case "/api/nodes":
			fmt.Fprint(w, `{"response":[{"id":2001,"uuid":"33333333-3333-4333-8333-333333333333","name":"bridge-1",
				"countryCode":"FI","address":"198.51.100.77","tags":["BRIDGE"],"provider":{"name":"Hetzner"},
				"ips":[{"ip":"203.0.113.77","status":"OUTBOUND"}]}]}`)
		case "/api/hwid/devices":
			fmt.Fprint(w, `{"response":{"total":1,"devices":[{"hwid":"hw-2001","userId":2001,"platform":"Android",
				"osVersion":"15","deviceModel":"Pixel","userAgent":"v2rayNG/1.9","requestIp":"77.88.55.80",
				"createdAt":"2026-10-01T00:00:00.000Z","updatedAt":"2026-10-02T00:00:00.000Z"}]}}`)
		case "/api/node-plugins/torrent-blocker":
			if r.URL.Query().Get("start") != "0" {
				fmt.Fprint(w, `{"response":{"total":2,"records":[]}}`)
				return
			}
			report := func(id int64, at string) string {
				return fmt.Sprintf(`{"id":%d,"userId":2001,"nodeId":2001,"createdAt":%q,
					"report":{"actionReport":{"blocked":true,"ip":"77.88.55.80","blockDuration":600},
					"xrayReport":{"protocol":"bittorrent","network":"udp","destination":"udp:198.51.100.30:6881",
					"inboundTag":"VLESS","outboundTag":"BLOCK"}}}`, id, at)
			}
			fmt.Fprintf(w, `{"response":{"total":2,"records":[%s,%s]}}`,
				report(reportID+1, ts(0)), report(reportID, ts(-time.Minute)))
		default:
			http.NotFound(w, r)
		}
	}))
}

// TestPanelSync runs the dictionary syncer against a fake panel and a real
// ClickHouse: dimensions, HWID devices, own-node addresses and torrent reports
// all have to land, and repeated torrent polls must not double-count.
func TestPanelSync(t *testing.T) {
	w, log := connect(t)
	// The syncer runs on its own context, cancelled midway; the assertions
	// keep querying after that.
	ctx := context.Background()
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Newer than anything the seed wrote, so the poll cursor (the newest
	// stored report) cannot hide these.
	// The database outlives the test, so the reports are unique to this run.
	reportID := time.Now().UnixNano()
	srv := fakePanel(t, time.Now().UTC().Add(time.Hour), reportID)
	defer srv.Close()
	ours := fmt.Sprintf("user_id = 2001 AND report_id IN (%d, %d)", reportID, reportID+1)

	syncer := dict.New(dict.Options{
		APIURL:          srv.URL,
		APIToken:        "token",
		Interval:        time.Hour,
		TorrentInterval: 100 * time.Millisecond,
		Geo:             geoip.New("", "", nil, log),
	}, w, log)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = syncer.Run(runCtx)
	}()

	count := func(query string) uint64 {
		t.Helper()
		var n uint64
		query = strings.ReplaceAll(query, "{ours}", ours)
		if err := w.Conn().QueryRow(ctx, fmt.Sprintf(query, testDB())).Scan(&n); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		return n
	}
	deadline := time.Now().Add(15 * time.Second)
	for count("SELECT count() FROM %s.v_torrent_reports WHERE {ours}") < 2 {
		if time.Now().After(deadline) {
			t.Fatal("torrent reports never arrived")
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Let a few more polls re-read the same two reports.
	time.Sleep(500 * time.Millisecond)
	cancel()
	<-done

	if n := count("SELECT count() FROM %s.v_torrent_reports WHERE {ours}"); n != 2 {
		t.Errorf("v_torrent_reports holds %d rows for the two reports, want 2", n)
	}
	if n := count("SELECT count() FROM %s.v_torrent_reports WHERE {ours} AND username = 'torrenter' AND node_name = 'bridge-1'"); n != 2 {
		t.Errorf("torrent reports did not resolve user and node names (%d rows)", n)
	}
	if n := count("SELECT count() FROM %s.v_users WHERE user_id = 2001 AND telegram_id = 555 AND has(internal_squads, 'Default') AND traffic_limit_strategy = 'NO_RESET'"); n != 1 {
		t.Error("dim_users is missing the enriched user fields")
	}
	if n := count("SELECT count() FROM %s.v_nodes WHERE node_id = 2001 AND provider = 'Hetzner' AND has(tags, 'BRIDGE')"); n != 1 {
		t.Error("dim_nodes is missing the provider or the tags")
	}
	if n := count("SELECT count() FROM %s.v_hwid_devices WHERE user_id = 2001 AND hwid = 'hw-2001' AND platform = 'Android'"); n != 1 {
		t.Error("the HWID device did not land in v_hwid_devices")
	}
	for _, ip := range []string{"198.51.100.77", "203.0.113.77"} {
		if !syncer.Infra().Contains(ip) {
			t.Errorf("own-node address %s is missing from the infra set", ip)
		}
	}
}
