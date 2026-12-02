# `main.go` — A Beginner’s Guide

> **What this file does:** it sets up the service, connects URL paths to handler functions, and starts the HTTP server.

## The big picture

When a client sends a request to this server, the flow is:

```mermaid
flowchart LR
    A[Client sends HTTP request] --> B[ServeMux matches URL path]
    B --> C{Which path?}
    C -->|POST /work| D[Validate JSON and ID]
    D --> E[Submit job to service]
    E --> F[Return result or error]
    C -->|/metrics| G[Return service statistics]
    C -->|/healthz| H[Return ok]
```

## 1. Request and response shapes

```go
type workRequest struct {
    ID      string `json:"id"`
    Payload string `json:"payload"`
}

type workResponse struct {
    ID     string `json:"id"`
    Result string `json:"result"`
}
```

These `struct` types describe the data that `/work` reads and writes. A struct groups related values into one named type.

The text in backticks is a **JSON tag**. It tells Go which JSON key belongs to each field. For example, `json:"id"` connects the JSON key `id` to the Go field `ID`.

Example request:

```json
{"id":"demo","payload":"hello"}
```

Example successful response:

```json
{"id":"demo","result":"processed:demo:hello"}
```

## 2. Configure the service

```go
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
```

`cfg` is a value of type `handler.Config`. It collects the settings that `handler.New` needs.

| Setting | Meaning in this project |
| --- | --- |
| `SlotCap: 16` | The queue can hold up to 16 waiting jobs. |
| `Lanes: 1` | Start one worker to process jobs. |
| `Reuse: false` | Do not use the connection pool. |
| `ReuseCap: 32` | Pool size if reuse is enabled; currently unused because `Reuse` is false. |
| `Attempts: 50` | Up to 50 retries after the first attempt, for up to 51 attempts total. |
| `Cooldown: 0` | Wait zero milliseconds between retries. |
| `StrictRelease: false` | A retryable failed attempt may leave its connection unreleased. |
| `Deadline: 5000 * time.Millisecond` | Give a job’s processing up to 5 seconds. |

These are the project’s current settings. They are useful for learning, but they are not automatically good production settings. For example, one worker can create a backlog, and many retries can waste time and resources.

## 3. Create the service and router

```go
svc := handler.New(cfg)
defer svc.Close()

mux := http.NewServeMux()
```

- `handler.New(cfg)` creates the service and starts its worker goroutine(s). A **goroutine** is a lightweight unit of work managed by Go.
- `defer svc.Close()` schedules `svc.Close()` to run when `main` exits.
- `http.NewServeMux()` creates a **router**. It matches URL paths to the functions that handle them.

## 4. The `/work` route

```go
mux.HandleFunc("/work", func(w http.ResponseWriter, r *http.Request) {
    // Handle one request here.
})
```

`HandleFunc` registers a function for the `/work` path. Go calls that function for each request that matches it.

The function receives two important values:

- `r` (`*http.Request`) contains information from the client, including the HTTP method and request body.
- `w` (`http.ResponseWriter`) is used to build the response sent back to the client.

The handler performs these steps:

1. **Check the HTTP method.** This endpoint accepts `POST`; other methods receive `405 Method Not Allowed`.
2. **Decode the JSON.** `json.NewDecoder(r.Body).Decode(&req)` reads the body into a `workRequest`. The `&` gives the decoder the address of `req`, so it can fill it in.
3. **Validate the input.** Invalid JSON or an empty ID receives `400 Bad Request`.
4. **Submit the job.** `svc.Submit(r.Context(), req.ID, req.Payload)` gives the service the ID and payload. It returns `out`, `dropped`, and `err`:
   - `out` is the processed result.
   - `dropped` says the queue could not accept the job because it was full.
   - `err` describes a processing error, if one happened. In Go, `nil` means there is no error.
5. **Handle failures.** A full queue gets `503 Service Unavailable`. A request context that has ended is reported as `504 Gateway Timeout`. Other processing errors get `502 Bad Gateway`.
6. **Send a success response.** The handler encodes a `workResponse` as JSON and writes it to `w`.

`return` exits the handler function. After writing an error response, the handler uses `return` so it does not continue and also try to write a success response.

## 5. The `/metrics` route

```go
mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
    w.Header().Set("Content-Type", "application/json")
    _ = json.NewEncoder(w).Encode(svc.Metrics())
})
```

This asks the service for a statistics snapshot and sends it as JSON. `Header().Set` labels the response content as JSON. `_ =` means the code intentionally ignores the error returned by `Encode`.

## 6. The `/healthz` route

```go
mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
    w.Write([]byte("ok\n"))
})
```

This writes `ok` followed by a newline. `Write` accepts bytes, so `[]byte("ok\n")` converts the text into bytes. A health check can call this route to see whether the server responds.

## 7. Pick an address and start listening

```go
addr := os.Getenv("LISTEN_ADDR")
if addr == "" {
    addr = ":9000"
}
log.Printf("request-service listening on %s", addr)
log.Fatal(http.ListenAndServe(addr, mux))
```

- `os.Getenv("LISTEN_ADDR")` reads an environment variable.
- If it is empty, the server uses `:9000`.
- `http.ListenAndServe(addr, mux)` starts the HTTP server and sends incoming requests through `mux`.
- `log.Fatal` prints an error and exits if `ListenAndServe` returns an error. Normally, `ListenAndServe` keeps the program running while it serves requests.

The address `:9000` listens on port 9000 on all network interfaces. Since this example has no authentication, avoid exposing it to the public internet or sending it sensitive data.

## Useful terms

| Term | Plain-language meaning |
| --- | --- |
| HTTP method | The kind of request, such as `GET` (read) or `POST` (send data). |
| Handler | A function that responds to a particular HTTP request. |
| Router / mux | The part that directs a URL path to its handler. |
| JSON | A text format for sending structured data. |
| `nil` error | No error occurred. |
| Goroutine | A lightweight task that Go can run concurrently with other tasks. |

## Try it

Start the server in one terminal:

```powershell
go run ./cmd
```

In another PowerShell window, check health:

```powershell
Invoke-RestMethod http://localhost:9000/healthz
```

Submit a job:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:9000/work `
  -ContentType "application/json" `
  -Body '{"id":"demo","payload":"hello"}'
```

You should see an ID of `demo` and a result of `processed:demo:hello`.
