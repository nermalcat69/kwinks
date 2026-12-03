// Command server runs kwinks rooms: it relays chat messages and WebRTC
// signaling between the clients connected over WebSocket at /rooms/{room}/ws.
// The Worker starts one container per room.
package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// historyLimit is how many chat messages a newcomer receives.
// ponytail: in-memory history dies with the container; add D1/R2 if it must persist.
const historyLimit = 200

// Message is every frame on the wire. Clients send "chat" and "signal";
// the server sends all types.
type Message struct {
	Type  string          `json:"type"`
	From  int             `json:"from,omitempty"`
	To    int             `json:"to,omitempty"`
	Name  string          `json:"name,omitempty"`
	Text  string          `json:"text,omitempty"`
	TS    int64           `json:"ts,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
	ID    int             `json:"id,omitempty"`
	Peers []Peer          `json:"peers,omitempty"`
	Chat  []Message       `json:"history,omitempty"`
}

type Peer struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

type client struct {
	Peer
	out  chan Message
	dead bool
}

type room struct {
	mu      sync.Mutex
	nextID  int
	clients map[int]*client
	history []Message
}

func (r *room) join(name string) (*client, Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	c := &client{Peer: Peer{r.nextID, name}, out: make(chan Message, 64)}
	hello := Message{Type: "hello", ID: c.ID, Chat: append([]Message(nil), r.history...)}
	for _, other := range r.clients {
		hello.Peers = append(hello.Peers, other.Peer)
	}
	r.broadcastLocked(Message{Type: "join", From: c.ID, Name: name})
	r.clients[c.ID] = c
	return c, hello
}

func (r *room) leave(c *client) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.clients, c.ID)
	if !c.dead {
		c.dead = true
		close(c.out)
	}
	r.broadcastLocked(Message{Type: "leave", From: c.ID})
}

// handle routes one frame a client sent. Senders cannot spoof From.
func (r *room) handle(c *client, m Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch m.Type {
	case "chat":
		if m.Text == "" || len(m.Text) > 8000 {
			return
		}
		m = Message{Type: "chat", From: c.ID, Name: c.Name, Text: m.Text, TS: time.Now().UnixMilli()}
		r.history = append(r.history, m)
		if len(r.history) > historyLimit {
			r.history = r.history[len(r.history)-historyLimit:]
		}
		r.broadcastLocked(m)
	case "signal":
		if to, ok := r.clients[m.To]; ok {
			send(to, Message{Type: "signal", From: c.ID, Data: m.Data})
		}
	}
}

func (r *room) broadcastLocked(m Message) {
	for _, c := range r.clients {
		send(c, m)
	}
}

// send never blocks the room: a client that cannot keep up is dropped.
// Called with the room lock held.
func send(c *client, m Message) {
	if c.dead {
		return
	}
	select {
	case c.out <- m:
	default:
		c.dead = true
		close(c.out)
	}
}

func (r *room) serveWS(w http.ResponseWriter, req *http.Request) {
	name := req.URL.Query().Get("name")
	if name == "" || len(name) > 64 {
		http.Error(w, "name query parameter (1-64 chars) is required", http.StatusBadRequest)
		return
	}
	conn, err := websocket.Accept(w, req, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	conn.SetReadLimit(1 << 20) // SDP offers can be large
	ctx, cancel := context.WithCancel(req.Context())
	defer cancel()

	c, hello := r.join(name)
	defer r.leave(c)

	go func() {
		defer cancel()
		if wsjson.Write(ctx, conn, hello) != nil {
			return
		}
		for m := range c.out {
			if wsjson.Write(ctx, conn, m) != nil {
				return
			}
		}
	}()

	for {
		var m Message
		if err := wsjson.Read(ctx, conn, &m); err != nil {
			conn.CloseNow()
			return
		}
		r.handle(c, m)
	}
}

// rooms holds every room this process serves. On Cloudflare each room gets
// its own container, so there is one entry; locally one process serves all.
type rooms struct {
	mu    sync.Mutex
	byKey map[string]*room
}

func (rs *rooms) get(name string) *room {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	r, ok := rs.byKey[name]
	if !ok {
		r = &room{clients: map[int]*client{}}
		rs.byKey[name] = r
	}
	return r
}

func httpHandler(rs *rooms) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /rooms/{room}/ws", func(w http.ResponseWriter, req *http.Request) {
		rs.get(req.PathValue("room")).serveWS(w, req)
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		rs.mu.Lock()
		n := len(rs.byKey)
		rs.mu.Unlock()
		w.Write([]byte(strconv.Itoa(n)))
	})
	return mux
}

func main() {
	r := &rooms{byKey: map[string]*room{}}
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Printf("kwinks room listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, httpHandler(r)))
}
