package main

import (
        "encoding/json"
        "log"
        "net/http"
        "os"
        "time"

        "github.com/torchlabs/intern-assessment/request-service/internal/handler"
)

type workRequest struct {
        ID      string `json:"id"`
        Payload string `json:"payload"`
}

type workResponse struct {
        ID     string `json:"id"`
        Result string `json:"result"`
}

func main() {
        cfg := handler.Config{
                SlotCap:       16,
                Lanes:         1,
                Reuse:         false,
                ReuseCap:      32,
                Attempts:      50,
                Cooldown:      0,
                StrictRelease: false,
                Deadline:      5000 * time.Millisecond,
        }
        log.Printf("request-service starting")

        svc := handler.New(cfg)
        defer svc.Close()

        mux := http.NewServeMux()
        mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
                if r.Method != http.MethodPost {
                        http.Error(w, "POST only", http.StatusMethodNotAllowed)
                        return
                }
                var req workRequest
                if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID == "" {
                        http.Error(w, "invalid request body", http.StatusBadRequest)
                        return
                }
                out, dropped, err := svc.Submit(r.Context(), req.ID, req.Payload)
                if dropped {
                        http.Error(w, "queue full", http.StatusServiceUnavailable)
                        return
                }
                if err != nil {
                        if r.Context().Err() != nil {
                                http.Error(w, "timeout", http.StatusGatewayTimeout)
                                return
                        }
                        http.Error(w, "upstream error: "+err.Error(), http.StatusBadGateway)
                        return
                }
                w.Header().Set("Content-Type", "application/json")
                _ = json.NewEncoder(w).Encode(workResponse{ID: req.ID, Result: out})
        })
        mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
                w.Header().Set("Content-Type", "application/json")
                _ = json.NewEncoder(w).Encode(svc.Metrics())
        })
        mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
                w.Write([]byte("ok\n"))
        })

        addr := os.Getenv("LISTEN_ADDR")
        if addr == "" {
                addr = ":9000"
        }
        log.Printf("request-service listening on %s", addr)
        log.Fatal(http.ListenAndServe(addr, mux))
}