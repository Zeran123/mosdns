package coremain

import (
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/go-chi/chi/v5"
	"go.uber.org/zap"
)

// LoadRules publishes a complete snapshot at startup and after each successful reload.
// Standalone constructors pass nil for bp to skip HTTP registration.
func LoadRules[T any](bp *BP, files []string, dst *atomic.Pointer[T], build func() (*T, int, error)) error {
	rules, _, err := build()
	if err != nil {
		return err
	}
	dst.Store(rules)
	if bp == nil || len(files) == 0 {
		return nil
	}

	var mu sync.Mutex
	mux := chi.NewRouter()
	mux.Post("/reload", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		next, n, err := build()
		if err != nil {
			bp.L().Error("failed to reload rules", zap.Error(err))
			http.Error(w, "failed to reload rules", http.StatusInternalServerError)
			return
		}
		dst.Store(next)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"entries":%d}`, n)
	})
	bp.RegAPI(mux)
	return nil
}
