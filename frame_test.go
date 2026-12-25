package jsonrpc2

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
)

type mockRWC struct {
	io.Reader
	io.Writer
}

func (m *mockRWC) Close() error { return nil }

func TestNdFramer(t *testing.T) {
	ctx := context.Background()
	framer := NewNdFramer()
	buf := &bytes.Buffer{}
	rwc := &mockRWC{Reader: buf, Writer: buf}
	r, w := framer.Frame(rwc)

	msg, _ := NewNotification("test", nil)
	if err := w.Write(ctx, msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	if got := buf.String(); got == "" || got[len(got)-1] != '\n' {
		t.Fatalf("ND write = %q, want trailing newline", got)
	}

	readMsg, err := r.Read(ctx)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if !reflect.DeepEqual(msg, readMsg) {
		t.Errorf("expected %+v, got %+v", msg, readMsg)
	}
}

func TestNdFramerRejectsMultilineMessage(t *testing.T) {
	ctx := context.Background()
	framer := NewNdFramer()
	buf := bytes.NewBufferString(`{
		"jsonrpc": "2.0",
		"method": "test"
	}` + "\n")
	r, _ := framer.Frame(&mockRWC{Reader: buf, Writer: io.Discard})

	_, err := r.Read(ctx)
	if err == nil {
		t.Fatal("expected multiline message to be rejected")
	}
}

func TestNdFramerRequiresNewline(t *testing.T) {
	ctx := context.Background()
	framer := NewNdFramer()
	buf := bytes.NewBufferString(`{"jsonrpc":"2.0","method":"test"}`)
	r, _ := framer.Frame(&mockRWC{Reader: buf, Writer: io.Discard})

	_, err := r.Read(ctx)
	if err != io.ErrUnexpectedEOF {
		t.Fatalf("Read error = %v, want %v", err, io.ErrUnexpectedEOF)
	}
}

func TestHeaderFramer(t *testing.T) {
	ctx := context.Background()
	framer := NewHeaderFramer()
	buf := &bytes.Buffer{}
	rwc := &mockRWC{Reader: buf, Writer: buf}
	r, w := framer.Frame(rwc)

	msg, _ := NewNotification("test", nil)
	data, _ := EncodeMessage(msg)
	if err := w.Write(ctx, msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	// Verify header format in buffer
	expectedHeader := fmt.Sprintf("Content-Length: %v\r\n\r\n", len(data))
	if !bytes.HasPrefix(buf.Bytes(), []byte(expectedHeader)) {
		t.Errorf("buffer does not start with expected header, got: %q", buf.String())
	}

	readMsg, err := r.Read(ctx)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	if !reflect.DeepEqual(msg, readMsg) {
		t.Errorf("expected %+v, got %+v", msg, readMsg)
	}
}

func TestHeaderFramerInvalidContentLength(t *testing.T) {
	ctx := context.Background()
	framer := NewHeaderFramer()
	invalidHeader := "Content-Length: abc\r\n\r\n{}"
	buf := bytes.NewBufferString(invalidHeader)
	rwc := &mockRWC{Reader: buf, Writer: io.Discard}
	r, _ := framer.Frame(rwc)

	_, err := r.Read(ctx)
	if err == nil {
		t.Error("expected error for invalid Content-Length, got nil")
	}
}

func TestHeaderFramerMultiple(t *testing.T) {
	ctx := context.Background()
	framer := NewHeaderFramer()
	buf := &bytes.Buffer{}
	rwc := &mockRWC{Reader: buf, Writer: buf}
	r, w := framer.Frame(rwc)

	msg1, _ := NewNotification("test1", nil)
	msg2, _ := NewNotification("test2", nil)

	if err := w.Write(ctx, msg1); err != nil {
		t.Fatalf("Write1 failed: %v", err)
	}
	if err := w.Write(ctx, msg2); err != nil {
		t.Fatalf("Write2 failed: %v", err)
	}

	read1, err := r.Read(ctx)
	if err != nil {
		t.Fatalf("Read1 failed: %v", err)
	}
	if !reflect.DeepEqual(msg1, read1) {
		t.Errorf("expected msg1 %+v, got %+v", msg1, read1)
	}

	read2, err := r.Read(ctx)
	if err != nil {
		t.Fatalf("Read2 failed: %v", err)
	}
	if !reflect.DeepEqual(msg2, read2) {
		t.Errorf("expected msg2 %+v, got %+v", msg2, read2)
	}
}

func TestHeaderReaderEOF(t *testing.T) {
	ctx := context.Background()
	framer := NewHeaderFramer()
	buf := &bytes.Buffer{}
	rwc := &mockRWC{Reader: buf, Writer: io.Discard}
	r, _ := framer.Frame(rwc)

	_, err := r.Read(ctx)
	if err != io.EOF {
		t.Errorf("expected io.EOF, got %v", err)
	}
}

func TestNdFramerExactSizeLimitAndLargeMessage(t *testing.T) {
	ctx := context.Background()
	exact := `{"jsonrpc":"2.0","method":"abcdef"}`
	for _, term := range []string{"\n", "\r\n"} {
		r, _ := (NdFramer{MaxMessageBytes: len(exact)}).Frame(&mockRWC{Reader: strings.NewReader(exact + term), Writer: io.Discard})
		if _, err := r.Read(ctx); err != nil {
			t.Fatalf("exact limit with %q failed: %v", term, err)
		}
	}
	r, _ := (NdFramer{MaxMessageBytes: len(exact) - 1}).Frame(&mockRWC{Reader: strings.NewReader(exact + "\n"), Writer: io.Discard})
	if _, err := r.Read(ctx); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("over limit by 1 byte = %v, want ErrMessageTooLarge", err)
	}

	// Larger than bufio.Reader's default 4 KiB buffer.
	msg, _ := NewCall(Int64ID(1), "big", strings.Repeat("a", 8192))
	var buf bytes.Buffer
	nr, nw := NewNdFramer().Frame(&mockRWC{Reader: &buf, Writer: &buf})
	if err := nw.Write(ctx, msg); err != nil {
		t.Fatal(err)
	}
	if got, err := nr.Read(ctx); err != nil || !reflect.DeepEqual(got, msg) {
		t.Fatalf("large ND round-trip = (%#v, %v)", got, err)
	}
}

func TestHeaderFramerEdgeCases(t *testing.T) {
	ctx := context.Background()

	body := `{"jsonrpc":"2.0","id":1,"method":"ping"}`
	raw := fmt.Sprintf("Content-Type: application/vscode-jsonrpc; charset=utf-8\r\ncontent-length: %d\r\n\r\n%s", len(body), body)
	r, _ := NewHeaderFramer().Frame(&mockRWC{Reader: strings.NewReader(raw), Writer: io.Discard})
	if msg, err := r.Read(ctx); err != nil || msg.(*Request).Method != "ping" {
		t.Fatalf("case-insensitive header = (%#v, %v)", msg, err)
	}

	for _, tc := range []struct {
		name string
		raw  string
		want error // nil means any non-nil error
	}{
		{"duplicate", fmt.Sprintf("Content-Length: %d\r\nContent-Length: %d\r\n\r\n%s", len(body), len(body), body), nil},
		{"missing", "X-Foo: bar\r\n\r\n{}", nil},
		{"over int32", "Content-Length: 5000000000\r\n\r\n", ErrMessageTooLarge},
		{"partial header", "Content-Length: 10\r\n", io.ErrUnexpectedEOF},
		{"empty body", "Content-Length: 10\r\n\r\n", io.ErrUnexpectedEOF},
		{"oversized header", "X-Pad: " + strings.Repeat("a", maxHeaderBytes+10) + "\r\n\r\n", ErrMessageTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := NewHeaderFramer().Frame(&mockRWC{Reader: strings.NewReader(tc.raw), Writer: io.Discard})
			_, err := r.Read(ctx)
			if tc.want != nil {
				if !errors.Is(err, tc.want) {
					t.Fatalf("Read() = %v, want %v", err, tc.want)
				}
			} else if err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

// Without a size limit, the peer's word for the length must not crash the process.
func TestHeaderFramerImpossibleLength(t *testing.T) {
	in := strings.NewReader("Content-Length: 4611686018427387904\r\n\r\n")
	reader, _ := HeaderFramer{MaxMessageBytes: -1}.Frame(&mockRWC{in, io.Discard})
	if msg, err := reader.Read(context.Background()); err == nil {
		t.Fatalf("read %v", msg)
	}
}

func BenchmarkEncodeMessage(b *testing.B) {
	msg, _ := NewCall(Int64ID(42), "textDocument/didChange", json.RawMessage(`{"textDocument":{"uri":"file:///a.go","version":7},"contentChanges":[{"text":"package main\n"}]}`))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := EncodeMessage(msg); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeMessage(b *testing.B) {
	data := []byte(`{"jsonrpc":"2.0","id":42,"method":"textDocument/didChange","params":{"textDocument":{"uri":"file:///a.go","version":7},"contentChanges":[{"text":"package main\n"}]}}`)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := DecodeMessage(data); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkNdFramerRoundTrip(b *testing.B) {
	ctx := context.Background()
	msg, _ := NewCall(Int64ID(42), "tools/call", json.RawMessage(`{"name":"echo","arguments":{"text":"hello world"}}`))
	var buf bytes.Buffer
	r, w := NewNdFramer().Frame(&mockRWC{Reader: &buf, Writer: &buf})
	b.ReportAllocs()
	for b.Loop() {
		buf.Reset()
		if err := w.Write(ctx, msg); err != nil {
			b.Fatal(err)
		}
		if _, err := r.Read(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHeaderFramerRoundTrip(b *testing.B) {
	ctx := context.Background()
	msg, _ := NewCall(Int64ID(42), "textDocument/hover", json.RawMessage(`{"textDocument":{"uri":"file:///a.go"},"position":{"line":10,"character":5}}`))
	var buf bytes.Buffer
	r, w := NewHeaderFramer().Frame(&mockRWC{Reader: &buf, Writer: &buf})
	b.ReportAllocs()
	for b.Loop() {
		buf.Reset()
		if err := w.Write(ctx, msg); err != nil {
			b.Fatal(err)
		}
		if _, err := r.Read(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
