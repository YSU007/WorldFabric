package gateway

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestScopeRequiresTheExactJoinToken(t *testing.T) {
	scope := MeshScope{World: "acceptance-world", Space: "overworld/一区"}
	g := setupGateway(t, &fakeGame{}, Config{MeshScope: scope})
	for _, header := range []string{"", "Basic " + joinSecret, "bearer " + joinSecret, "Bearer wrong", "Bearer " + joinSecret + " "} {
		response := scopeRequest(g, http.MethodGet, "/v1/scope", header)
		assertStatus(t, response, http.StatusUnauthorized)
		if strings.Contains(response.Body.String(), string(scope.World)) || strings.Contains(response.Body.String(), string(scope.Space)) {
			t.Fatal("scope leaked before authentication")
		}
	}
	response := scopeRequest(g, http.MethodGet, "/v1/scope", "Bearer "+joinSecret)
	assertStatus(t, response, http.StatusOK)
	got := decodeResponse[map[string]string](t, response)
	if !maps.Equal(got, map[string]string{"world": string(scope.World), "space": string(scope.Space)}) {
		t.Fatalf("unexpected world and space response: %v", got)
	}
	assertStatus(t, scopeRequest(g, http.MethodPost, "/v1/scope", "Bearer "+joinSecret), http.StatusMethodNotAllowed)
	assertStatus(t, scopeRequest(g, http.MethodGet, "/healthz", ""), http.StatusOK)
}

func TestLocalGatewayHasNoMeshScope(t *testing.T) {
	g := setupGateway(t, &fakeGame{}, Config{})
	assertStatus(t, scopeRequest(g, http.MethodGet, "/v1/scope", "Bearer "+joinSecret), http.StatusNotFound)
	assertStatus(t, scopeRequest(g, http.MethodGet, "/healthz", ""), http.StatusOK)
	for _, scope := range []MeshScope{{World: "world"}, {Space: "overworld"}} {
		if _, err := New(&fakeGame{}, Config{JoinToken: joinSecret, MeshScope: scope}); err == nil {
			t.Fatalf("incomplete gateway scope accepted: %v", scope)
		}
	}
}

func scopeRequest(g *Gateway, method, path, authorization string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, nil)
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	response := httptest.NewRecorder()
	g.ServeHTTP(response, request)
	return response
}
