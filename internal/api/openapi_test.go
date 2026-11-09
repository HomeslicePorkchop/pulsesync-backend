package api

import (
	"bufio"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// TestOpenAPISpecMatchesRoutes checks that api/openapi.yaml documents exactly
// the routes the API serves.
func TestOpenAPISpecMatchesRoutes(t *testing.T) {
	f, err := os.Open("../../api/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	pathLine := regexp.MustCompile(`^  (/\S+):$`)
	refPattern := regexp.MustCompile(`\$ref: "#/components/(\w+)/(\w+)"`)
	defined := map[string]bool{}
	var refs []string
	section := ""
	methodLine := regexp.MustCompile(`^    (get|put|post|patch|delete):$`)
	var spec []string
	inPaths, path := false, ""
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		for _, m := range refPattern.FindAllStringSubmatch(line, -1) {
			refs = append(refs, m[1]+"/"+m[2])
		}
		if len(line) > 4 && strings.HasPrefix(line, "  ") && !strings.HasPrefix(line, "   ") && strings.HasSuffix(line, ":") {
			section = strings.TrimSuffix(strings.TrimSpace(line), ":")
		}
		if strings.HasPrefix(line, "    ") && !strings.HasPrefix(line, "     ") && strings.HasSuffix(line, ":") {
			defined[section+"/"+strings.TrimSuffix(strings.TrimSpace(line), ":")] = true
		}
		switch {
		case line == "paths:":
			inPaths = true
		case inPaths && line != "" && !strings.HasPrefix(line, " "):
			inPaths = false
		case inPaths && pathLine.MatchString(line):
			path = pathLine.FindStringSubmatch(line)[1]
		case inPaths && methodLine.MatchString(line):
			spec = append(spec, strings.ToUpper(methodLine.FindStringSubmatch(line)[1])+" "+path)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	_, served := routes(&handlers{}, testAuth(nil), &live{}, newMetrics())
	for _, r := range refs {
		if !defined[r] {
			t.Errorf("api/openapi.yaml refers to #/components/%s, which isn't defined", r)
		}
	}
	slices.Sort(spec)
	slices.Sort(served)
	if !slices.Equal(spec, served) {
		t.Errorf("api/openapi.yaml documents\n  %s\nbut the API serves\n  %s", strings.Join(spec, "\n  "), strings.Join(served, "\n  "))
	}
}
