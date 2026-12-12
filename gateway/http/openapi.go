package httpgateway

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
)

// openAPI is the OpenAPI 3.1 description of every operation a
// gateway may serve, tagged with the capability that serves it.
//
//go:embed openapi.json
var openAPI []byte

// OpenAPI returns the OpenAPI 3.1 description of every operation
// any gateway may serve; a Gateway serves its own, trimmed to its
// capabilities, at GET /v1/openapi.json.
func OpenAPI() []byte { return slices.Clone(openAPI) }

var operationMethods = []string{"get", "put", "post", "delete", "patch"}

// spec trims the description to what g serves: the operations
// of its capabilities and its groups' paths, with its base path
// as server.
func (g *Gateway) spec() ([]byte, error) {
	var doc map[string]any
	if err := json.Unmarshal(openAPI, &doc); err != nil {
		return nil, fmt.Errorf("httpgateway: openapi.json: %w", err)
	}

	served := append([]string{"gateway"}, g.caps...)
	groups := ""
	if gr, ok := g.backend.(Groups); ok {
		groups = "global"
		if gr.GroupsPerQueue() {
			groups = "queue"
		}
	}

	paths, _ := doc["paths"].(map[string]any)
	for path, v := range paths {
		item, _ := v.(map[string]any)
		if scope, ok := item["x-hydra-groups"]; ok && scope != groups {
			delete(paths, path)
			continue
		}
		left := 0
		for _, m := range operationMethods {
			op, ok := item[m].(map[string]any)
			if !ok {
				continue
			}
			tags, _ := op["tags"].([]any)
			if len(tags) == 0 || !slices.Contains(served, fmt.Sprint(tags[0])) {
				delete(item, m)
				continue
			}
			left++
		}
		if left == 0 {
			delete(paths, path)
		}
	}

	base := g.base
	if base == "" {
		base = "/"
	}

	doc["servers"] = []any{map[string]any{"url": base}}
	return json.Marshal(doc)
}

func (g *Gateway) openAPIRoute() error {
	spec, err := g.spec()
	if err != nil {
		return err
	}

	g.handle("GET /v1/openapi.json", func(c *call) error {
		c.w.Header().Set("Content-Type", "application/json")
		_, _ = c.w.Write(spec)
		return nil
	})
	return nil
}
