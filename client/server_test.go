package client

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
)

// ServerWithoutStorage serves handler, and answers a client's question for the
// namespace's payload storage: there is none.
func ServerWithoutStorage(handler http.Handler) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/api/cluster/info") {
			_, _ = io.WriteString(w, `{}`)
			return
		}
		handler.ServeHTTP(w, r)
	}))
}
