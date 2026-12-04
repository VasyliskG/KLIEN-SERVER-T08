// Server — HTTP-сервер роздачі HLS-потоку (каталог hls/) та демонстраційної
// вебсторінки (каталог static/).
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	addr := flag.String("addr", envOr("HTTP_ADDR", ":8080"), "адреса HTTP-сервера")
	hlsDir := flag.String("hls", "hls", "каталог з HLS-маніфестом і сегментами")
	staticDir := flag.String("static", "static", "каталог зі статичною вебсторінкою")
	flag.Parse()

	srv := &http.Server{
		Addr:              *addr,
		Handler:           newRouter(*hlsDir, *staticDir),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Printf("[SERVER] Media streaming server started on http://localhost%s", displayAddr(*addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[SERVER] %v", err)
		}
	}()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)
	s := <-sigs
	log.Printf("[SERVER] Received signal %v, shutting down...", s)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("[SERVER] shutdown: %v", err)
	}
	log.Printf("[SERVER] Stopped.")
}

func newRouter(hlsDir, staticDir string) http.Handler {
	mux := http.NewServeMux()
	hls := http.StripPrefix("/hls/", noDirListing(http.FileServer(http.Dir(hlsDir))))
	mux.Handle("/hls/", mediaHeaders(hls))
	mux.Handle("/", http.FileServer(http.Dir(staticDir)))
	return logRequests(mux)
}

// mediaHeaders гарантовано встановлює MIME-тип, політику кешування та CORS
// для HLS-файлів. http.ServeContent не перезаписує вже встановлений Content-Type.
func mediaHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Access-Control-Allow-Origin", "*")
		h.Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
		h.Set("Access-Control-Allow-Headers", "Range")
		h.Set("Access-Control-Expose-Headers", "Content-Length, Content-Range")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		switch strings.ToLower(path.Ext(r.URL.Path)) {
		case ".m3u8":
			h.Set("Content-Type", "application/vnd.apple.mpegurl")
			h.Set("Cache-Control", "no-cache")
		case ".ts":
			h.Set("Content-Type", "video/MP2T")
			h.Set("Cache-Control", "max-age=3600")
		}
		next.ServeHTTP(w, r)
	})
}

// noDirListing забороняє перегляд вмісту каталогу hls/.
func noDirListing(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "" || strings.HasSuffix(r.URL.Path, "/") {
			http.NotFound(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// statusRecorder запам'ятовує код відповіді та кількість відданих байтів.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	n, err := s.ResponseWriter.Write(b)
	s.bytes += n
	return n, err
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r)
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
		ct := rec.Header().Get("Content-Type")
		line := r.Method + " " + r.URL.Path + " " + strconv.Itoa(rec.status) + " " + http.StatusText(rec.status)
		if ct != "" {
			line += " Content-Type: " + ct
		}
		if strings.HasSuffix(r.URL.Path, ".ts") {
			line += " [Bytes: " + strconv.Itoa(rec.bytes) + "]"
		}
		log.Printf("[HTTP] %s", line)
	})
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func displayAddr(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return addr
	}
	if i := strings.LastIndex(addr, ":"); i >= 0 {
		return addr[i:]
	}
	return addr
}
