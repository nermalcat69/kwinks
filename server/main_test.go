package main

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestChatAndSignal(t *testing.T) {
	srv := httptest.NewServer(httpHandler(&rooms{byKey: map[string]*room{}}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dial := func(name string) (*websocket.Conn, Message) {
		url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/rooms/lobby/ws?name=" + name
		c, _, err := websocket.Dial(ctx, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		var hello Message
		if err := wsjson.Read(ctx, c, &hello); err != nil || hello.Type != "hello" {
			t.Fatalf("hello: %v %+v", err, hello)
		}
		return c, hello
	}
	read := func(c *websocket.Conn, typ string) Message {
		for {
			var m Message
			if err := wsjson.Read(ctx, c, &m); err != nil {
				t.Fatal(err)
			}
			if m.Type == typ {
				return m
			}
		}
	}

	a, _ := dial("ann")
	b, hb := dial("bob")
	if len(hb.Peers) != 1 || hb.Peers[0].Name != "ann" {
		t.Fatalf("bob should see ann: %+v", hb.Peers)
	}
	if j := read(a, "join"); j.Name != "bob" {
		t.Fatalf("join: %+v", j)
	}

	wsjson.Write(ctx, a, Message{Type: "chat", Text: "hi", From: 999})
	if m := read(b, "chat"); m.Text != "hi" || m.Name != "ann" || m.From == 999 {
		t.Fatalf("chat: %+v", m)
	}

	wsjson.Write(ctx, b, Message{Type: "signal", To: hb.Peers[0].ID, Data: []byte(`{"sdp":"x"}`)})
	if m := read(a, "signal"); m.From != hb.ID || string(m.Data) != `{"sdp":"x"}` {
		t.Fatalf("signal: %+v", m)
	}

	_, hc := dial("cat")
	if len(hc.Chat) != 1 || hc.Chat[0].Text != "hi" {
		t.Fatalf("history: %+v", hc.Chat)
	}

	b.CloseNow()
	if m := read(a, "leave"); m.From != hb.ID {
		t.Fatalf("leave: %+v", m)
	}

	other, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/rooms/other/ws?name=dan", nil)
	if err != nil {
		t.Fatal(err)
	}
	var ho Message
	if wsjson.Read(ctx, other, &ho); len(ho.Peers) != 0 || len(ho.Chat) != 0 {
		t.Fatalf("rooms must be separate: %+v", ho)
	}
}
