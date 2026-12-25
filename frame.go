// Copyright 2018 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package jsonrpc2

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
)

type Reader interface {
	Read(context.Context) (Message, error)
}

type Writer interface {
	Write(context.Context, Message) error
}

type Framer interface {
	Frame(io.ReadWriteCloser) (Reader, Writer)
}

// DefaultMaxMessageBytes is the incoming message size limit framers apply when
// none is configured.
const DefaultMaxMessageBytes = 32 << 20

// ErrMessageTooLarge is returned by a Reader when an incoming message exceeds
// its size limit. The stream cannot be resynchronized, so it is fatal.
var ErrMessageTooLarge = errors.New("JSON RPC message exceeds size limit")

func maxMessageBytes(n int) int {
	if n == 0 {
		return DefaultMaxMessageBytes
	}
	return n
}

// NdFramer frames newline-delimited JSON, as used by MCP and ACP over stdio:
// one complete JSON-RPC message per line. Blank lines are skipped.
type NdFramer struct {
	// MaxMessageBytes limits the size of one incoming message. Zero means
	// DefaultMaxMessageBytes; a negative value means no limit.
	MaxMessageBytes int
}

type ndReader struct {
	in  *bufio.Reader
	max int
}

type ndWriter struct {
	out io.Writer
}

// NewNdFramer returns an NdFramer with the default size limit.
func NewNdFramer() Framer { return NdFramer{} }

func (f NdFramer) Frame(rwc io.ReadWriteCloser) (Reader, Writer) {
	return &ndReader{in: bufio.NewReader(rwc), max: maxMessageBytes(f.MaxMessageBytes)}, &ndWriter{out: rwc}
}

func (r *ndReader) Read(ctx context.Context) (Message, error) {
	limit := 0
	if r.max > 0 {
		limit = r.max + 2 // allow room for a CRLF terminator before trimming
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		line, err := readBoundedLine(r.in, limit)
		if err != nil {
			if err == io.EOF && len(line) > 0 {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		line = bytes.TrimRight(line, "\r\n")
		if r.max > 0 && len(line) > r.max {
			return nil, ErrMessageTooLarge
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		return DecodeMessage(line)
	}
}

// readBoundedLine reads through the next newline without buffering more than
// limit bytes when limit > 0. On the fast path it slices directly into in's
// buffer; callers must not retain the slice across subsequent reads from in.
func readBoundedLine(in *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		chunk, err := in.ReadSlice('\n')
		if limit > 0 && len(line)+len(chunk) > limit {
			return nil, ErrMessageTooLarge
		}
		if len(line) == 0 && err != bufio.ErrBufferFull {
			return chunk, err
		}
		line = append(line, chunk...)
		if err != bufio.ErrBufferFull {
			return line, err
		}
	}
}

func (w *ndWriter) Write(ctx context.Context, msg Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := EncodeMessage(msg)
	if err != nil {
		return fmt.Errorf("marshaling message: %w", err)
	}
	data = append(data, '\n')
	_, err = w.out.Write(data)
	return err
}

// HeaderFramer frames messages behind a Content-Length header, as used by LSP.
type HeaderFramer struct {
	// MaxMessageBytes limits the size of one incoming message. Zero means
	// DefaultMaxMessageBytes; a negative value means no limit.
	MaxMessageBytes int
}

const maxHeaderBytes = 64 << 10

var contentLengthHeader = []byte("Content-Length")

type headerReader struct {
	in  *bufio.Reader
	max int
}

type headerWriter struct {
	out io.Writer
}

// NewHeaderFramer returns a HeaderFramer with the default size limit.
func NewHeaderFramer() Framer { return HeaderFramer{} }

func (f HeaderFramer) Frame(rwc io.ReadWriteCloser) (Reader, Writer) {
	return &headerReader{in: bufio.NewReader(rwc), max: maxMessageBytes(f.MaxMessageBytes)}, &headerWriter{rwc}
}

func (r *headerReader) Read(ctx context.Context) (Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var contentLength int64
	headerBytes := 0
	firstLine := true

	for {
		remaining := maxHeaderBytes - headerBytes
		if remaining <= 0 {
			return nil, ErrMessageTooLarge
		}
		line, err := readBoundedLine(r.in, remaining)
		if err != nil {
			if err == io.EOF {
				if firstLine && len(line) == 0 {
					return nil, io.EOF
				}
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		firstLine = false
		headerBytes += len(line)

		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			break
		}
		colon := bytes.IndexByte(line, ':')
		if colon <= 0 {
			return nil, fmt.Errorf("invalid header line %q", line)
		}
		name := bytes.TrimSpace(line[:colon])
		value := bytes.TrimSpace(line[colon+1:])
		if bytes.EqualFold(name, contentLengthHeader) {
			if contentLength > 0 {
				return nil, errors.New("duplicate Content-Length header")
			}
			n, err := strconv.ParseInt(string(value), 10, 64)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("invalid Content-Length: %s", value)
			}
			contentLength = n
		}
	}

	if contentLength == 0 {
		return nil, errors.New("missing Content-Length header")
	}
	if (r.max > 0 && contentLength > int64(r.max)) || contentLength > math.MaxInt32 {
		return nil, ErrMessageTooLarge
	}

	data := make([]byte, contentLength)
	if _, err := io.ReadFull(r.in, data); err != nil {
		if err == io.EOF {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}

	return DecodeMessage(data)
}

func (w *headerWriter) Write(ctx context.Context, msg Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := EncodeMessage(msg)
	if err != nil {
		return fmt.Errorf("marshaling message: %w", err)
	}
	const prefix, suffix = "Content-Length: ", "\r\n\r\n"
	frame := make([]byte, 0, len(prefix)+20+len(suffix)+len(data))
	frame = append(frame, prefix...)
	frame = strconv.AppendInt(frame, int64(len(data)), 10)
	frame = append(frame, suffix...)
	frame = append(frame, data...)
	_, err = w.out.Write(frame)
	return err
}
