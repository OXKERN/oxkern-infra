package health

import (
	"encoding/json"
	"net/http"
	"time"
)

type response struct {
	Status string    `json:"status"`
	Time   time.Time `json:"time"`
}

// Handler returns a handler that always responds 200 with {"status":"ok"}.
// Mount it on every service: mux.HandleFunc("GET /healthz", health.Handler())
func Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(response{
			Status: "ok",
			Time:   time.Now().UTC(),
		})
	}
}
