package server

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"server/internal/server/controller"
	"strings"
)

func (app *ServerApp) RunHTTPServer(ctx context.Context, port string) error {
	mux := http.NewServeMux()

	// Add logging middleware
	loggedMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		app.logger.Infof("%s %s from %s", r.Method, r.URL.Path, r.RemoteAddr)
		mux.ServeHTTP(w, r)
	})

	//add prefix to all routes
	prefix := "/analysis"
	prefixedHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, prefix) {
			r.URL.Path = r.URL.Path[len(prefix):]
			loggedMux.ServeHTTP(w, r)
		} else {
			http.NotFound(w, r)
		}
	})

	// Recovery middleware to handle panics, wraps the logging middleware
	recoveryMux := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				app.logger.Errorf("panic recovered: %v", rec)
				w.WriteHeader(http.StatusInternalServerError)
				w.Write([]byte("Internal Server Error"))
			}
		}()
		prefixedHandler.ServeHTTP(w, r)
	})

	server := &http.Server{
		Addr:    ":" + port,
		Handler: recoveryMux, // Use the recovery middleware as the top layer
	}

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt)
	go func() {
		for range c {
			if err := server.Shutdown(ctx); err != nil {
				log.Fatalf("error shutdown gateway server: %v", err)
			}
			<-ctx.Done()
		}
	}()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		buildInfo := map[string]string{"version": os.Getenv("SERVICE_VERSION")}
		encodedBuildInfo, _ := json.Marshal(buildInfo)
		w.Header().Set("Content-Type", "application/json")
		w.Write(encodedBuildInfo)
	})

	app.RegisterControllers(mux)
	// Start the server
	app.logger.Infof("Starting HTTP server on port %s", port)
	return server.ListenAndServe()
}

func (app *ServerApp) RegisterControllers(mux *http.ServeMux) {
	testController := controller.NewTestController(app)
	testController.RegisterRoutes(mux)

	actionController := controller.NewActionController(app)
	actionController.RegisterRoutes(mux)
}
