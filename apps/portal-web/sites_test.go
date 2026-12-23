package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadAssetSites(t *testing.T) {
	if sites, err := loadAssetSites(t.Context(), ""); sites != nil || err != nil {
		t.Fatalf("unset: %v %v", sites, err)
	}
	dir := t.TempDir()
	for _, tc := range []struct {
		body string
		ok   bool
	}{
		{`{"plant-a":{"name":"전남 해남","lat":34.57,"lon":126.6}}`, true},
		{`{"plant-a":{"name":"도쿄","lat":35.68,"lon":139.7}}`, false},
		{`{"plant-a":`, false},
	} {
		path := filepath.Join(dir, "sites.json")
		if err := os.WriteFile(path, []byte(tc.body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadAssetSites(t.Context(), path); (err == nil) != tc.ok {
			t.Fatalf("%s: err=%v", tc.body, err)
		}
	}
}

func TestSiteMapPlacesOnlyRegisteredAssets(t *testing.T) {
	var v statusView
	if err := json.Unmarshal([]byte(`{"tenant_id":"tenant-a","minute":"2026-12-06T12:00:00Z","assets":[{"asset_id":"plant-a","avg_kw":400},{"asset_id":"ess-c","avg_kw":-100},{"asset_id":"plant-z","avg_kw":10}]}`), &v); err != nil {
		t.Fatal(err)
	}
	if v.SiteMap() != nil {
		t.Fatal("map without sites")
	}
	v.Sites = map[string]assetSite{"plant-a": {"전남 해남", 34.57, 126.6}, "ess-c": {"경북 포항", 36.02, 129.34}, "other-tenant": {"서울", 37.56, 126.97}}
	m := v.SiteMap()
	if m == nil || len(m.Points) != 2 || strings.Join(m.Unplaced, ",") != "plant-z" {
		t.Fatalf("map: %+v", m)
	}
	if m.Points[0].R <= m.Points[1].R || m.Points[0].Charging || !m.Points[1].Charging || !m.Points[1].LabelOnLeft {
		t.Fatalf("points: %+v", m.Points)
	}
	var b strings.Builder
	if err := page.ExecuteTemplate(&b, "metering", v); err != nil {
		t.Fatal(err)
	}
	html := b.String()
	for _, want := range []string{"등록된 발전소 위치", "전남 해남", "plant-z</b> 위치 미등록", "최근 1분 평균 출력", "음수 출력(충전 방향)"} {
		if !strings.Contains(html, want) {
			t.Fatalf("missing %q", want)
		}
	}
	// The status probe reads the page title from every <title> element.
	if strings.Contains(html, "<title") || strings.Contains(html, "서울") || strings.Count(html, "<p ")+strings.Count(html, "<p>") != 1 {
		t.Fatalf("other tenant's site or extra paragraph: %s", html)
	}
}
