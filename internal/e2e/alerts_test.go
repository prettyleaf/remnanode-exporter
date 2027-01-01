package e2e

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

const alertDir = "../../alerting"

// alertFile is the part of a Grafana alerting provisioning file the tests
// read.
type alertFile struct {
	ContactPoints []struct {
		Name string `yaml:"name"`
	} `yaml:"contactPoints"`
	Groups []struct {
		Name  string      `yaml:"name"`
		Rules []alertRule `yaml:"rules"`
	} `yaml:"groups"`
}

type alertRule struct {
	UID                  string            `yaml:"uid"`
	Title                string            `yaml:"title"`
	Condition            string            `yaml:"condition"`
	DashboardUID         string            `yaml:"dashboardUid"`
	PanelID              int               `yaml:"panelId"`
	Annotations          map[string]string `yaml:"annotations"`
	Labels               map[string]string `yaml:"labels"`
	NotificationSettings struct {
		Receiver string `yaml:"receiver"`
	} `yaml:"notification_settings"`
	Data []struct {
		RefID         string `yaml:"refId"`
		DatasourceUID string `yaml:"datasourceUid"`
		Model         struct {
			RefID  string `yaml:"refId"`
			Expr   string `yaml:"expr"`
			RawSQL string `yaml:"rawSql"`
		} `yaml:"model"`
	} `yaml:"data"`
}

func loadAlerts(t *testing.T) (rules []alertRule, contactPoints []string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(alertDir, "*.yml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var f alertFile
		if err := yaml.Unmarshal(raw, &f); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		for _, cp := range f.ContactPoints {
			contactPoints = append(contactPoints, cp.Name)
		}
		for _, g := range f.Groups {
			rules = append(rules, g.Rules...)
		}
	}
	if len(rules) == 0 {
		t.Fatalf("no alert rules found in %s", alertDir)
	}
	return rules, contactPoints
}

// TestAlertRules catches what Grafana only reports at startup, by refusing to
// start, or never reports at all: a rule that points at a contact point, a
// panel or a query that is not there.
func TestAlertRules(t *testing.T) {
	rules, contactPoints := loadAlerts(t)

	panels := map[string][]int{}
	dashboards, err := filepath.Glob(filepath.Join(dashboardDir, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	type panel struct {
		ID     int `json:"id"`
		Panels []struct {
			ID int `json:"id"`
		} `json:"panels"`
	}
	for _, file := range dashboards {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var d struct {
			UID    string  `json:"uid"`
			Panels []panel `json:"panels"`
		}
		if err := json.Unmarshal(raw, &d); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		for _, p := range d.Panels {
			panels[d.UID] = append(panels[d.UID], p.ID)
			for _, nested := range p.Panels {
				panels[d.UID] = append(panels[d.UID], nested.ID)
			}
		}
	}

	seen := map[string]bool{}
	for _, r := range rules {
		if r.UID == "" || len(r.UID) > 40 || seen[r.UID] {
			t.Errorf("%q: uid %q is empty, over 40 characters or taken", r.Title, r.UID)
		}
		seen[r.UID] = true
		if !slices.Contains(contactPoints, r.NotificationSettings.Receiver) {
			t.Errorf("%s: unknown contact point %q", r.UID, r.NotificationSettings.Receiver)
		}
		if !slices.Contains(panels[r.DashboardUID], r.PanelID) {
			t.Errorf("%s: dashboard %q has no panel %d", r.UID, r.DashboardUID, r.PanelID)
		}
		// The message link is built from the annotations, the rule's own link
		// from the fields; they have to agree.
		if r.Annotations["__dashboardUid__"] != r.DashboardUID {
			t.Errorf("%s: __dashboardUid__ does not match dashboardUid", r.UID)
		}
		for _, key := range []string{"summary", "object"} {
			if r.Annotations[key] == "" {
				t.Errorf("%s: annotation %q is empty, the message would have a blank line", r.UID, key)
			}
		}
		if r.Labels["source"] != "remnanode-exporter" {
			t.Errorf("%s: without the source label the Nodes dashboard does not list the alert", r.UID)
		}
		var refs []string
		for _, q := range r.Data {
			refs = append(refs, q.RefID)
			if q.RefID != q.Model.RefID {
				t.Errorf("%s: refId %q and model.refId %q differ", r.UID, q.RefID, q.Model.RefID)
			}
			switch q.DatasourceUID {
			case "prometheus":
				if strings.TrimSpace(q.Model.Expr) == "" {
					t.Errorf("%s/%s: empty expr", r.UID, q.RefID)
				}
			case "clickhouse":
				if strings.TrimSpace(q.Model.RawSQL) == "" {
					t.Errorf("%s/%s: empty rawSql", r.UID, q.RefID)
				}
			case "__expr__":
			default:
				t.Errorf("%s/%s: unexpected datasource %q", r.UID, q.RefID, q.DatasourceUID)
			}
		}
		if !slices.Contains(refs, r.Condition) {
			t.Errorf("%s: condition %q is not one of its queries %v", r.UID, r.Condition, refs)
		}
	}
}

// TestAlertQueries runs the SQL of every rule against a real ClickHouse.
func TestAlertQueries(t *testing.T) {
	w, log := connect(t)
	ctx := context.Background()
	seed(ctx, t, w, log)

	rules, _ := loadAlerts(t)
	total := 0
	for _, r := range rules {
		for _, q := range r.Data {
			if q.Model.RawSQL != "" {
				total++
				runQuery(ctx, t, w, r.UID, q.Model.RawSQL, []string{""})
			}
		}
	}
	if total == 0 {
		t.Error("no ClickHouse rules were checked")
	}
}
