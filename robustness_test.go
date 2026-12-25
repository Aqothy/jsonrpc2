package jsonrpc2_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Aqothy/jsonrpc2"
)

// rawPeer drives one end of a newline-delimited connection by hand.
type rawPeer struct {
	conn net.Conn
	in   *bufio.Reader
}

func newRawPeer(t *testing.T, handler jsonrpc2.Handler) (*rawPeer, *jsonrpc2.Connection) {
	t.Helper()
	a, b := net.Pipe()
	conn := jsonrpc2.NewStreamConnection(context.Background(), a, jsonrpc2.ConnectionOptions{
		Framer:          jsonrpc2.NewNdFramer(),
		Handler:         handler,
		OnInternalError: func(error) {},
	})
	t.Cleanup(func() {
		_ = b.Close()
		_ = conn.Close()
	})
	return &rawPeer{conn: b, in: bufio.NewReader(b)}, conn
}

func (p *rawPeer) send(t *testing.T, line string) {
	t.Helper()
	if _, err := io.WriteString(p.conn, line+"\n"); err != nil {
		t.Fatal(err)
	}
}

func (p *rawPeer) receive(t *testing.T) map[string]any {
	t.Helper()
	_ = p.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := p.in.ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var msg map[string]any
	if err := json.Unmarshal(line, &msg); err != nil {
		t.Fatalf("peer received invalid JSON %q: %v", line, err)
	}
	return msg
}

func errorCode(t *testing.T, msg map[string]any) float64 {
	t.Helper()
	e, ok := msg["error"].(map[string]any)
	if !ok {
		t.Fatalf("message %v has no error", msg)
	}
	return e["code"].(float64)
}

func TestMalformedInputIsAnsweredAndConnectionSurvives(t *testing.T) {
	peer, _ := newRawPeer(t, jsonrpc2.HandlerFunc(func(context.Context, *jsonrpc2.Request) (any, error) {
		return "ok", nil
	}))

	peer.send(t, "")
	peer.send(t, "{not json")
	if msg := peer.receive(t); errorCode(t, msg) != -32700 || msg["id"] != nil {
		t.Fatalf("parse error response = %v, want code -32700 with id null", msg)
	}
	peer.send(t, `[{"jsonrpc":"2.0","method":"a"}]`)
	if msg := peer.receive(t); errorCode(t, msg) != -32600 || msg["id"] != nil {
		t.Fatalf("batch response = %v, want code -32600 with id null", msg)
	}
	peer.send(t, `{"jsonrpc":"2.0"}`)
	if msg := peer.receive(t); errorCode(t, msg) != -32600 {
		t.Fatalf("empty message response = %v, want code -32600", msg)
	}
	// A response with a null id is never answered (that could loop between
	// peers); the next reply must be for the following request.
	peer.send(t, `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"bad"}}`)
	peer.send(t, `{"id":7,"method":"still_alive"}`)
	if msg := peer.receive(t); msg["id"] != float64(7) || msg["result"] != "ok" {
		t.Fatalf("response = %v, want result for id 7", msg)
	}
}

func TestMalformedResponseFailsPendingCall(t *testing.T) {
	peer, conn := newRawPeer(t, nil)
	result := make(chan error, 1)
	go func() { result <- conn.Call(context.Background(), "x", nil).Await(context.Background(), nil) }()
	if req := peer.receive(t); req["id"] != float64(1) {
		t.Fatalf("call = %v, want id 1", req)
	}
	peer.send(t, `{"jsonrpc":"2.0","id":1}`)
	if err := <-result; !errors.Is(err, jsonrpc2.ErrInvalidRequest) {
		t.Fatalf("Await() = %v, want ErrInvalidRequest", err)
	}
}

func TestHandlersRunInOrderUntilAsync(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondDone := make(chan struct{})
	peer, _ := newRawPeer(t, jsonrpc2.HandlerFunc(func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
		switch req.Method {
		case "first":
			close(firstStarted)
			<-releaseFirst
			jsonrpc2.Async(ctx)
			<-secondDone
			return "first", nil
		case "second":
			close(secondDone)
			return "second", nil
		}
		return nil, jsonrpc2.ErrNotHandled
	}))

	peer.send(t, `{"jsonrpc":"2.0","id":1,"method":"first"}`)
	peer.send(t, `{"jsonrpc":"2.0","id":2,"method":"second"}`)
	<-firstStarted
	select {
	case <-secondDone:
		t.Fatal("second handler ran before first called Async")
	case <-time.After(50 * time.Millisecond):
	}
	close(releaseFirst)
	// The first returned only because the second ran meanwhile. Which of them answers first is open.
	got := map[any]any{}
	for range 2 {
		msg := peer.receive(t)
		got[msg["id"]] = msg["result"]
	}
	if got[float64(1)] != "first" || got[float64(2)] != "second" {
		t.Fatalf("responses = %v", got)
	}
}

func TestPeerDisconnectCancelsParkedHandler(t *testing.T) {
	started := make(chan struct{})
	cancelled := make(chan error, 1)
	peer, conn := newRawPeer(t, jsonrpc2.HandlerFunc(func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
		jsonrpc2.Async(ctx)
		close(started)
		<-ctx.Done()
		cancelled <- context.Cause(ctx)
		return nil, ctx.Err()
	}))
	peer.send(t, `{"jsonrpc":"2.0","id":1,"method":"park"}`)
	<-started
	_ = peer.conn.Close()

	select {
	case cause := <-cancelled:
		if !errors.Is(cause, jsonrpc2.ErrServerClosing) {
			t.Fatalf("cause = %v, want ErrServerClosing", cause)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler was not cancelled when the peer went away")
	}
	assertCompletes(t, func() error { _ = conn.Wait(); return nil })
}

func TestCloseCancelsHandlersAndFailsPendingCalls(t *testing.T) {
	started := make(chan struct{})
	peer, conn := newRawPeer(t, jsonrpc2.HandlerFunc(func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
		jsonrpc2.Async(ctx)
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	go func() { _, _ = io.Copy(io.Discard, peer.in) }()
	peer.send(t, `{"jsonrpc":"2.0","id":1,"method":"park"}`)
	<-started
	call := conn.Call(context.Background(), "never_answered", nil)

	assertCompletes(t, conn.Close)
	if err := call.Await(context.Background(), nil); !errors.Is(err, jsonrpc2.ErrClientClosing) {
		t.Fatalf("Await() = %v, want ErrClientClosing", err)
	}
}

func TestFramersEnforceMessageSizeLimit(t *testing.T) {
	big := `{"jsonrpc":"2.0","method":"` + strings.Repeat("x", 64) + `"}`
	tests := []struct {
		name   string
		framer jsonrpc2.Framer
		data   string
	}{
		{"nd", jsonrpc2.NdFramer{MaxMessageBytes: 32}, big + "\n"},
		{"header", jsonrpc2.HeaderFramer{MaxMessageBytes: 32}, "Content-Length: 90\r\n\r\n" + big},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r, _ := test.framer.Frame(rwc{Reader: strings.NewReader(test.data)})
			if _, err := r.Read(context.Background()); !errors.Is(err, jsonrpc2.ErrMessageTooLarge) {
				t.Fatalf("Read() = %v, want ErrMessageTooLarge", err)
			}
		})
	}

	r, _ := jsonrpc2.NdFramer{MaxMessageBytes: len(big)}.Frame(rwc{Reader: strings.NewReader(big + "\r\n")})
	if _, err := r.Read(context.Background()); err != nil {
		t.Fatalf("message at the limit: %v", err)
	}
}

type rwc struct{ io.Reader }

func (rwc) Write(p []byte) (int, error) { return len(p), nil }
func (rwc) Close() error                { return nil }

// A call's then runs as its response is read, before the message after it is
// handled, however the goroutine awaiting the call is scheduled.
func TestCallThenRunsBeforeTheNextMessage(t *testing.T) {
	a, b := net.Pipe()
	events := make(chan string, 2)
	conn := jsonrpc2.NewStreamConnection(context.Background(), a, jsonrpc2.ConnectionOptions{
		Framer: jsonrpc2.NewNdFramer(),
		Preempter: jsonrpc2.PreempterFunc(func(_ context.Context, req *jsonrpc2.Request) (any, error) {
			events <- req.Method
			return nil, nil
		}),
		OnInternalError: func(error) {},
	})
	t.Cleanup(func() {
		_ = b.Close()
		_ = conn.Close()
	})
	peer := &rawPeer{conn: b, in: bufio.NewReader(b)}

	awaited := make(chan error, 1)
	go func() {
		call := conn.CallThen(context.Background(), "start", nil, func(response *jsonrpc2.Response) {
			events <- "then " + string(response.Result)
		})
		awaited <- call.Await(context.Background(), nil)
	}()
	if req := peer.receive(t); req["method"] != "start" {
		t.Fatalf("call = %v", req)
	}
	// The response and the notification it makes possible arrive together.
	peer.send(t, `{"jsonrpc":"2.0","id":1,"result":"ok"}`+"\n"+`{"jsonrpc":"2.0","method":"started"}`)
	for _, want := range []string{`then "ok"`, "started"} {
		select {
		case got := <-events:
			if got != want {
				t.Fatalf("event = %q, want %q: then runs before the next message", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("no event, want %q", want)
		}
	}
	if err := <-awaited; err != nil {
		t.Fatal(err)
	}
}

func TestDuplicateInFlightRequestID(t *testing.T) {
	for _, cancelOrig := range []bool{false, true} {
		name := "complete"
		if cancelOrig {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			reads := make(chan streamReadResult, 8)
			writer := newCaptureTestWriter()
			started, release := make(chan struct{}), make(chan struct{})
			var calls, unexpected int

			conn := jsonrpc2.NewConnection(context.Background(), jsonrpc2.ConnectionConfig{
				Reader:              &streamChannelReader{ch: reads},
				Writer:              writer,
				Closer:              noopCloser{},
				OnInternalError:     func(error) { unexpected++ },
				OnNotificationError: func(error) { unexpected++ },
				Bind: func(*jsonrpc2.Connection) jsonrpc2.Handler {
					return jsonrpc2.HandlerFunc(func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
						jsonrpc2.Async(ctx)
						if req.Method != "slow" {
							return "ok", nil
						}
						calls++
						if calls == 1 {
							close(started)
						}
						select {
						case <-release:
							return "done", nil
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					})
				},
			})

			reads <- streamReadResult{msg: &jsonrpc2.Request{ID: jsonrpc2.Int64ID(5), Method: "slow"}}
			<-started
			reads <- streamReadResult{msg: &jsonrpc2.Request{ID: jsonrpc2.Int64ID(5), Method: "slow"}}

			dup := (<-writer.ch).(*jsonrpc2.Response)
			if dup.ID.IsValid() || !errors.Is(dup.Error, jsonrpc2.ErrInvalidRequest) {
				t.Fatalf("duplicate-ID response = %+v, want null ID and ErrInvalidRequest", dup)
			}

			if cancelOrig {
				conn.Cancel(jsonrpc2.Int64ID(5))
			} else {
				close(release)
			}
			orig := (<-writer.ch).(*jsonrpc2.Response)
			if orig.ID != jsonrpc2.Int64ID(5) || (cancelOrig && !errors.Is(orig.Error, context.Canceled)) || (!cancelOrig && orig.Error != nil) {
				t.Fatalf("original response = %+v", orig)
			}

			// Reusing ID 5 after the original finishes succeeds.
			reads <- streamReadResult{msg: &jsonrpc2.Request{ID: jsonrpc2.Int64ID(5), Method: "fast"}}
			if reuse := (<-writer.ch).(*jsonrpc2.Response); reuse.ID != jsonrpc2.Int64ID(5) || reuse.Error != nil {
				t.Fatalf("reuse response = %+v", reuse)
			}

			reads <- streamReadResult{err: io.EOF}
			if err := conn.Wait(); err != nil {
				t.Fatal(err)
			}
			if calls != 1 || unexpected != 0 {
				t.Fatalf("calls=%d unexpected=%d, want 1 and 0", calls, unexpected)
			}
		})
	}
}

func TestNotificationHandlerCancelledOnShutdown(t *testing.T) {
	writeErr := errors.New("broken pipe")
	for _, mode := range []string{"eof", "close", "writeErr"} {
		t.Run(mode, func(t *testing.T) {
			reads := make(chan streamReadResult, 4)
			closed := make(chan struct{})
			started := make(chan struct{})
			delivered := make(chan struct{})
			cause := make(chan error, 1)

			var writer jsonrpc2.Writer = discardWriter{}
			if mode == "writeErr" {
				writer = writerFunc(func(context.Context, jsonrpc2.Message) error { return writeErr })
			}

			conn := jsonrpc2.NewConnection(context.Background(), jsonrpc2.ConnectionConfig{
				Reader: readerFunc(func(context.Context) (jsonrpc2.Message, error) {
					select {
					case v := <-reads:
						return v.msg, v.err
					case <-closed:
						return nil, io.EOF
					}
				}),
				Writer: writer,
				Closer: closeFunc(func() error { close(closed); return nil }),
				Bind: func(*jsonrpc2.Connection) jsonrpc2.Handler {
					return jsonrpc2.HandlerFunc(func(ctx context.Context, req *jsonrpc2.Request) (any, error) {
						if req.Method == "queued" {
							close(delivered)
							return nil, nil
						}
						if mode == "writeErr" {
							jsonrpc2.Async(ctx)
						}
						close(started)
						<-ctx.Done()
						cause <- context.Cause(ctx)
						return nil, nil
					})
				},
			})

			reads <- streamReadResult{msg: &jsonrpc2.Request{Method: "park"}}
			<-started
			switch mode {
			case "eof":
				reads <- streamReadResult{msg: &jsonrpc2.Request{Method: "queued"}}
				reads <- streamReadResult{err: io.EOF}
				assertCompletes(t, conn.Wait)
				select {
				case <-delivered:
				default:
					t.Fatal("notification read before EOF was not delivered")
				}
			case "close":
				assertCompletes(t, conn.Close)
			case "writeErr":
				_ = conn.Notify(context.Background(), "trigger", nil)
				assertCompletes(t, conn.Close)
			}

			got := <-cause
			if !errors.Is(got, jsonrpc2.ErrServerClosing) {
				t.Fatalf("cause = %v, want ErrServerClosing", got)
			}
			if mode == "eof" && !errors.Is(got, io.EOF) {
				t.Fatalf("cause = %v, want io.EOF", got)
			}
			if mode == "writeErr" && !errors.Is(got, writeErr) {
				t.Fatalf("cause = %v, want %v", got, writeErr)
			}
		})
	}
}

func TestLateResponseToCallRetiredByCloseIsDropped(t *testing.T) {
	reported := make(chan error, 4)
	reads := make(chan streamReadResult, 4)
	started, release := make(chan struct{}), make(chan struct{})

	conn := jsonrpc2.NewConnection(context.Background(), jsonrpc2.ConnectionConfig{
		Reader:          &streamChannelReader{ch: reads},
		Writer:          discardWriter{},
		Closer:          noopCloser{},
		OnInternalError: func(err error) { reported <- err },
		Bind: func(*jsonrpc2.Connection) jsonrpc2.Handler {
			return jsonrpc2.HandlerFunc(func(context.Context, *jsonrpc2.Request) (any, error) {
				close(started)
				<-release
				return "ok", nil
			})
		},
	})

	reads <- streamReadResult{msg: &jsonrpc2.Request{ID: jsonrpc2.Int64ID(100), Method: "hold"}}
	<-started
	call := conn.Call(context.Background(), "slow", nil)
	closeDone := make(chan error, 1)
	go func() { closeDone <- conn.Close() }()

	if err := call.Await(context.Background(), nil); !errors.Is(err, jsonrpc2.ErrClientClosing) {
		t.Fatalf("Await() = %v, want ErrClientClosing", err)
	}
	reads <- streamReadResult{msg: &jsonrpc2.Response{ID: call.ID(), Result: json.RawMessage(`"late"`)}}
	close(release)
	reads <- streamReadResult{err: io.EOF}

	if err := <-closeDone; err != nil {
		t.Fatal(err)
	}
	close(reported)
	for err := range reported {
		t.Fatalf("unexpected internal error: %v", err)
	}
}

func TestConcurrentRespondOnlyAnswersOnce(t *testing.T) {
	reads := make(chan streamReadResult, 2)
	writer := newCaptureTestWriter()
	started := make(chan struct{})

	conn := jsonrpc2.NewConnection(context.Background(), jsonrpc2.ConnectionConfig{
		Reader:          &streamChannelReader{ch: reads},
		Writer:          writer,
		Closer:          noopCloser{},
		OnInternalError: func(error) {},
		Bind: func(*jsonrpc2.Connection) jsonrpc2.Handler {
			return jsonrpc2.HandlerFunc(func(context.Context, *jsonrpc2.Request) (any, error) {
				close(started)
				return nil, jsonrpc2.ErrAsyncResponse
			})
		},
	})

	reads <- streamReadResult{msg: &jsonrpc2.Request{ID: jsonrpc2.Int64ID(1), Method: "async"}}
	<-started

	start := make(chan struct{})
	errs := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			errs <- conn.Respond(jsonrpc2.Int64ID(1), "ok", nil)
		}()
	}
	close(start)

	var okCount int
	for range 2 {
		if <-errs == nil {
			okCount++
		}
	}
	if okCount != 1 {
		t.Fatalf("Respond succeeded %d times, want 1", okCount)
	}
	reads <- streamReadResult{err: io.EOF}
	if err := conn.Wait(); err != nil {
		t.Fatal(err)
	}
	if len(writer.ch) != 1 {
		t.Fatalf("wrote %d responses, want 1", len(writer.ch))
	}
}

func TestDecodeEdgeCasesAndCodec(t *testing.T) {
	for _, raw := range []string{
		`null`,
		`{"jsonrpc":null,"id":1,"method":"x"}`,
		`{"jsonrpc":123,"id":1,"method":"x"}`,
		`{"jsonrpc":"1.0","id":1,"method":"x"}`,
		`{"jsonrpc":"2.0","id":1,"method":null}`,
		`{"jsonrpc":"2.0","id":1,"method":123}`,
	} {
		if msg, err := jsonrpc2.DecodeMessage([]byte(raw)); !errors.Is(err, jsonrpc2.ErrInvalidRequest) {
			t.Errorf("DecodeMessage(%s) = (%#v, %v), want ErrInvalidRequest", raw, msg, err)
		}
	}

	// Empty method is still a request; large int64 IDs (> 2^53) round-trip exactly.
	call, err := jsonrpc2.NewCall(jsonrpc2.Int64ID(9007199254740993), "", map[string]string{"k": "v"})
	if err != nil {
		t.Fatal(err)
	}
	wire, err := jsonrpc2.EncodeMessage(call)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := jsonrpc2.DecodeMessage(wire)
	if err != nil {
		t.Fatal(err)
	}
	if req, ok := decoded.(*jsonrpc2.Request); !ok || req.ID != call.ID || req.Method != "" {
		t.Fatalf("decoded = %#v, want exact round-trip", decoded)
	}

	// Wrapped WireError preserves Code and Data; WireError.Is is nil-safe.
	base := &jsonrpc2.WireError{Code: -32042, Message: "base", Data: json.RawMessage(`{"k":"v"}`)}
	resp, _ := jsonrpc2.NewResponse(jsonrpc2.Int64ID(1), nil, errors.Join(errors.New("outer"), base))
	wire, _ = jsonrpc2.EncodeMessage(resp)
	gotResp := mustDecode(t, wire).(*jsonrpc2.Response)
	var gotWire *jsonrpc2.WireError
	if !errors.As(gotResp.Error, &gotWire) || gotWire.Code != -32042 || string(gotWire.Data) != `{"k":"v"}` {
		t.Fatalf("decoded error = %#v, want code -32042 with data", gotResp.Error)
	}
	var nilWire *jsonrpc2.WireError
	if nilWire.Is(jsonrpc2.ErrParse) || errors.Is(jsonrpc2.ErrParse, nilWire) {
		t.Fatal("nil WireError matched ErrParse")
	}
}

func mustDecode(t *testing.T, data []byte) jsonrpc2.Message {
	t.Helper()
	msg, err := jsonrpc2.DecodeMessage(data)
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

type readerFunc func(context.Context) (jsonrpc2.Message, error)

func (f readerFunc) Read(ctx context.Context) (jsonrpc2.Message, error) { return f(ctx) }

type writerFunc func(context.Context, jsonrpc2.Message) error

func (f writerFunc) Write(ctx context.Context, msg jsonrpc2.Message) error { return f(ctx, msg) }
