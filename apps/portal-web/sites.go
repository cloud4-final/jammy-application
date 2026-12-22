package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/cloud4-final/jammy-application/libs/go/awsinput"
)

// assetSite is the registered location of one asset. Operators supply it in
// PORTAL_ASSET_SITES_FILE because jammy.assets has no location column.
type assetSite struct {
	Name string  `json:"name"`
	Lat  float64 `json:"lat"`
	Lon  float64 `json:"lon"`
}

// The map covers mainland South Korea and Jeju. One degree of latitude is drawn
// 1.24 times as tall as one degree of longitude, close to cos(36°).
const (
	mapWest, mapEast   = 125.6, 129.8
	mapSouth, mapNorth = 33.0, 38.7
	mapScale           = 60.0
	mapLatStretch      = 1.24
)

func mapX(lon float64) float64 { return (lon - mapWest) * mapScale }
func mapY(lat float64) float64 { return (mapNorth - lat) * mapScale * mapLatStretch }

// Approximate coastline: mainland from the western end of the border clockwise, and Jeju.
var mapLand = []string{
	mapPath([][2]float64{{126.6, 37.78}, {127.0, 38.0}, {127.5, 38.3}, {128.0, 38.35}, {128.35, 38.6},
		{128.6, 38.2}, {128.9, 37.75}, {129.2, 37.35}, {129.4, 37.0}, {129.45, 36.6}, {129.55, 36.0},
		{129.45, 35.6}, {129.3, 35.3}, {129.05, 35.05}, {128.6, 34.9}, {128.4, 34.8}, {128.0, 34.85},
		{127.7, 34.7}, {127.3, 34.5}, {127.0, 34.5}, {126.5, 34.3}, {126.35, 34.8}, {126.4, 35.5},
		{126.6, 35.95}, {126.5, 36.3}, {126.15, 36.85}, {126.3, 36.98}, {126.45, 37.0}, {126.6, 37.45}}),
	mapPath([][2]float64{{126.15, 33.3}, {126.5, 33.2}, {126.95, 33.35}, {126.8, 33.55}, {126.3, 33.5}}),
}

func mapPath(points [][2]float64) string {
	var b strings.Builder
	for i, p := range points {
		cmd := "L"
		if i == 0 {
			cmd = "M"
		}
		fmt.Fprintf(&b, "%s%.1f %.1f ", cmd, mapX(p[0]), mapY(p[1]))
	}
	b.WriteString("Z")
	return b.String()
}

func loadAssetSites(ctx context.Context, path string) (map[string]assetSite, error) {
	if path == "" {
		return nil, nil
	}
	data, err := awsinput.ReadFile(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("read asset sites: %w", err)
	}
	var sites map[string]assetSite
	if err := json.Unmarshal(data, &sites); err != nil {
		return nil, fmt.Errorf("parse asset sites: %w", err)
	}
	for id, s := range sites {
		if id == "" || s.Lat < mapSouth || s.Lat > mapNorth || s.Lon < mapWest || s.Lon > mapEast {
			return nil, errors.New("asset site outside the map: " + id)
		}
	}
	return sites, nil
}

type mapPoint struct {
	ID, Name    string
	X, Y, R     float64
	Charging    bool
	LabelOnLeft bool
}

type siteMap struct {
	Width, Height float64
	Land          []string
	Points        []mapPoint
	Unplaced      []string
}

// SiteMap places the tenant's assets that have a registered location. The
// circle area grows with the absolute average output. It is nil without sites.
func (v statusView) SiteMap() *siteMap {
	if len(v.Sites) == 0 || len(v.Assets) == 0 {
		return nil
	}
	m := &siteMap{Width: mapX(mapEast), Height: mapY(mapSouth), Land: mapLand}
	largest := v.MaxKW()
	for _, a := range v.Assets {
		s, ok := v.Sites[a.ID]
		if !ok {
			m.Unplaced = append(m.Unplaced, a.ID)
			continue
		}
		r := 5.0
		if largest > 0 {
			r += 13 * math.Sqrt(math.Abs(a.Avg)/largest)
		}
		x := mapX(s.Lon)
		m.Points = append(m.Points, mapPoint{ID: a.ID, Name: s.Name, X: x, Y: mapY(s.Lat), R: r, Charging: a.Avg < 0, LabelOnLeft: x > m.Width*0.6})
	}
	if len(m.Points) == 0 {
		return nil
	}
	return m
}
