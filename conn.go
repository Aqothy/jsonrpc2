// Copyright 2018 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package jsonrpc2

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

// option for new connections
type ConnectionOptions struct {
	// Framer allows control over the message framing and encoding.
	// If nil, HeaderFramer will be used.
	Framer Framer
	// Preempter allows registration of a pre-queue message handler.
	// If nil, no messages will be preempted.
	Preempter Preempter
	// Handler is used as the queued message handler for inbound messages.
	// If nil, all responses will be ErrNotHandled.
	Handler Handler
	// OnInternalError, if non-nil, is called with any internal errors that occur
	// while serving the connection, such as protocol errors or invariant
	// violations. (If nil, internal errors result in panics.)
	OnInternalError func(error)
	// OnNotificationError, if non-nil, is called with errors returned while
	// handling notifications. Notifications cannot receive wire responses, so
	// these errors are otherwise dropped.
	OnNotificationError func(error)
	OnDone              func()
}

// connection config for bidirectional jsonrpc2 connection
type ConnectionConfig struct {
	Reader              Reader
	Writer              Writer
	Closer              io.Closer
	Preempter           Preempter
	Bind                func(*Connection) Handler
	OnDone              func()
	OnInternalError     func(error)
	OnNotificationError func(error)
}

// NewConnection creates a connection from fully constructed transport pieces.
func NewConnection(ctx context.Context, cfg ConnectionConfig) *Connection {
	ctx = context.WithoutCancel(ctx)
	reqCtx, cancelIncoming := context.WithCancelCause(ctx)

	c := &Connection{
		state:               inFlightState{closer: cfg.Closer},
		done:                make(chan struct{}),
		writer:              make(chan Writer, 1),
		cancelIncoming:      cancelIncoming,
		onDone:              cfg.OnDone,
		onInternalError:     cfg.OnInternalError,
		onNotificationError: cfg.OnNotificationError,
	}

	if cfg.Bind != nil {
		c.handler = cfg.Bind(c)
	}
	if c.handler == nil {
		c.handler = defaultHandler{}
	}
	c.writer <- cfg.Writer
	c.start(ctx, reqCtx, cfg.Reader, cfg.Preempter)

	return c
}

// NewStreamConnection creates a connection over rwc using opts.Framer.
// If opts.Framer is nil, NewHeaderFramer is used.
func NewStreamConnection(ctx context.Context, rwc io.ReadWriteCloser, opts ConnectionOptions) *Connection {
	framer := opts.Framer
	if framer == nil {
		framer = NewHeaderFramer()
	}
	reader, writer := framer.Frame(rwc)
	return NewConnection(ctx, ConnectionConfig{
		Reader:              reader,
		Writer:              writer,
		Closer:              rwc,
		Preempter:           opts.Preempter,
		OnDone:              opts.OnDone,
		OnInternalError:     opts.OnInternalError,
		OnNotificationError: opts.OnNotificationError,
		Bind: func(*Connection) Handler {
			return opts.Handler
		},
	})
}

// Connection manages the jsonrpc2 protocol, connecting responses back to their
// calls.
// Connection is bidirectional; it does not have a designated server or client
// end.
type Connection struct {
	seq atomic.Int64 // must only be accessed using atomic operations

	stateMu sync.Mutex
	state   inFlightState // accessed only in updateInFlight
	done    chan struct{} // closed (under stateMu) when state.closed is true and all goroutines have completed

	writer         chan Writer             // 1-buffered; stores the writer when not in use
	cancelIncoming context.CancelCauseFunc // ends the Context of all incoming calls and notifications

	handler Handler

	onInternalError     func(error)
	onNotificationError func(error)
	onDone              func()
}

// Invokes target method and returns PendingCall which can be used to await the
// response
// You don't have to wait for the response, it can be ignored if not needed
// If sending the call failed then the response will be ready and have the error in it
func (c *Connection) Call(ctx context.Context, method string, params any) *PendingCall {
	return c.CallThen(ctx, method, params, nil)
}

// CallThen is Call with onResponse run on the reading goroutine when the
// response arrives: before Await returns and before any later message is
// read, so state the response creates is in place for the messages that
// follow it. onResponse must not block. It isn't run for a call that ends
// without a response.
func (c *Connection) CallThen(ctx context.Context, method string, params any, onResponse func(*Response)) *PendingCall {
	id := Int64ID(c.seq.Add(1))

	ac := &PendingCall{
		id:         id,
		ready:      make(chan struct{}),
		onResponse: onResponse,
	}

	// When this method returns, either ac is retired, or the request has been
	// written successfully and the call is awaiting a response (to be provided by
	// the readIncoming goroutine).

	call, err := NewCall(ac.id, method, params)
	if err != nil {
		ac.retire(&Response{ID: id, Error: fmt.Errorf("marshaling call parameters: %w", err)})
		return ac
	}

	if err := ctx.Err(); err != nil {
		ac.retire(&Response{ID: id, Error: err})
		return ac
	}

	c.updateInFlight(func(s *inFlightState) {
		err = s.shouldShutDown(ErrClientClosing)
		if err != nil {
			return
		}

		if s.outgoingCalls == nil {
			s.outgoingCalls = make(map[ID]*PendingCall)
		}

		s.outgoingCalls[ac.id] = ac
	})

	if err != nil {
		ac.retire(&Response{ID: id, Error: err})
		return ac
	}

	if err := c.write(ctx, call); err != nil {
		c.Retire(ac, err)
	}

	return ac
}

// Retire stops tracking ac and completes it locally with err.
//
// Retire is useful when the caller has abandoned a call, usually because its
// Await context was canceled, and does not want connection shutdown to wait for
// a response that is no longer useful. If the peer later sends the real
// response, the connection drops it.
func (c *Connection) Retire(ac *PendingCall, err error) {
	if ac == nil {
		return
	}
	c.updateInFlight(func(s *inFlightState) {
		if s.outgoingCalls[ac.id] == ac {
			delete(s.outgoingCalls, ac.id)
			ac.retire(&Response{ID: ac.id, Error: err})
		}
	})
}

// issued reports whether id is that of a call this connection has made.
func (c *Connection) issued(id ID) bool {
	n, ok := id.value.(int64)
	return ok && n > 0 && n <= c.seq.Load()
}

// Responds to an incoming call.
func (c *Connection) Respond(id ID, result any, err error) error {
	var req *incomingRequest
	c.updateInFlight(func(s *inFlightState) {
		req = s.incomingByID[id]
		if req != nil {
			delete(s.incomingByID, id)
		}
	})
	if req == nil {
		return c.internalErrorf("Request not found for ID %v", id)
	}

	if errors.Is(err, ErrAsyncResponse) {
		err = c.internalErrorf("Respond called with ErrAsyncResponse for %q", req.Method)
	}

	return c.processResult("Respond", req, result, err)
}

func (c *Connection) acceptRequest(ctx context.Context, msg *Request, preempter Preempter) {
	reqCtx, cancel := context.WithCancelCause(ctx)

	req := &incomingRequest{
		Request: msg,
		ctx:     reqCtx,
		cancel:  cancel,
	}

	var err error
	var duplicateID bool
	c.updateInFlight(func(s *inFlightState) {
		s.incoming++

		if req.IsCall() {
			if s.incomingByID[req.ID] != nil {
				err = fmt.Errorf("%w: request ID %v already in use", ErrInvalidRequest, req.ID)
				duplicateID = true
				return
			}

			if s.incomingByID == nil {
				s.incomingByID = make(map[ID]*incomingRequest)
			}
			s.incomingByID[req.ID] = req

			err = s.shouldShutDown(ErrServerClosing)
		}
	})

	if duplicateID {
		_ = c.write(context.WithoutCancel(req.ctx), &Response{Error: err})
		c.finishIncoming(req)
		return
	}
	if err != nil {
		c.processResult("acceptRequest", req, nil, err)
		return
	}

	if preempter != nil {
		result, err := preempter.Preempt(req.ctx, req.Request)
		if !errors.Is(err, ErrNotHandled) {
			c.processResult("Preempt", req, result, err)
			return
		}
	}

	c.updateInFlight(func(s *inFlightState) {
		err = s.shouldShutDown(ErrServerClosing)
		if err != nil {
			return
		}
		s.handlerQueue = append(s.handlerQueue, req)
		if !s.handlerRunning {
			s.handlerRunning = true
			go c.handleAsync()
		}
	})

	if err != nil {
		c.processResult("acceptRequest", req, nil, err)
	}
}

func (c *Connection) processResult(from any, req *incomingRequest, result any, err error) error {
	var retErr error
	switch {
	case errors.Is(err, ErrAsyncResponse):
		if req.IsCall() {
			return nil
		}
		err = c.internalErrorf("%#v returned ErrAsyncResponse for a %q Request without an ID", from, req.Method)
		retErr = errors.Join(retErr, err)
	case errors.Is(err, ErrNotHandled), errors.Is(err, ErrMethodNotFound):
		err = fmt.Errorf("%w: %q", ErrMethodNotFound, req.Method)
	}

	if result != nil && err != nil {
		retErr = errors.Join(retErr, c.internalErrorf("%#v returned a non-nil result with a non-nil error for %s:\n%v\n%#v", from, req.Method, err, result))
		result = nil // Discard the spurious result and respond with err.
	}

	if req.IsCall() {
		res, respErr := NewResponse(req.ID, result, err)
		if respErr != nil {
			err = c.internalErrorf("%#v returned a malformed result for %q: %w", from, req.Method, respErr)
			retErr = errors.Join(retErr, err)
			res, respErr = NewResponse(req.ID, nil, err)
			if respErr != nil {
				retErr = errors.Join(retErr, c.internalErrorf("failed to marshal internal error response for %q: %w", req.Method, respErr))
			}
		}

		c.updateInFlight(func(s *inFlightState) {
			if s.incomingByID[req.ID] == req {
				delete(s.incomingByID, req.ID)
			}
		})

		if respErr == nil {
			writerErr := c.write(context.WithoutCancel(req.ctx), res)
			if writerErr != nil {
				retErr = errors.Join(retErr, writerErr)
			}
		}
	} else { // req is a notification
		if result != nil {
			err = c.internalErrorf("%#v returned a non-nil result for a %q Request without an ID", from, req.Method)
			retErr = errors.Join(retErr, err)
		} else if err != nil {
			err = fmt.Errorf("%w: %q notification failed: %w", ErrInternal, req.Method, err)
			retErr = errors.Join(retErr, err)
		}
		if err != nil {
			c.reportNotificationError(err)
		}
	}

	c.finishIncoming(req)
	return retErr
}

func (c *Connection) finishIncoming(req *incomingRequest) {
	req.cancel(context.Canceled)
	c.updateInFlight(func(s *inFlightState) {
		if s.incoming == 0 {
			panic("jsonrpc2: finishIncoming called when incoming count is already zero")
		}
		s.incoming--
	})
}

func (c *Connection) handleAsync() {
	for {
		var req *incomingRequest
		c.updateInFlight(func(s *inFlightState) {
			if len(s.handlerQueue) > 0 {
				req = s.handlerQueue[0]
				s.handlerQueue[0] = nil
				s.handlerQueue = s.handlerQueue[1:]
				if len(s.handlerQueue) == 0 {
					s.handlerQueue = nil
				}
			} else {
				s.handlerRunning = false
			}
		})
		if req == nil {
			return
		}

		// Only deliver a call to the Handler if not already canceled.
		// Notifications read before Close are still delivered, with their
		// canceled context, so they are not silently lost.
		if err := req.ctx.Err(); err != nil && req.IsCall() {
			if cause := context.Cause(req.ctx); cause != nil {
				err = cause
			}
			c.processResult("handleAsync", req, nil, err)
			continue
		}

		// The handler runs on its own goroutine, but the queue stays blocked
		// until it returns or calls Async, so handlers start in wire order and
		// can finish ordering-sensitive work before the next message is seen.
		r := &releaser{ch: make(chan struct{})}
		ctx := context.WithValue(req.ctx, asyncKey{}, r)
		go func() {
			defer r.release()
			result, err := c.handler.Handle(ctx, req.Request)
			c.processResult(c.handler, req, result, err)
		}()
		<-r.ch
	}
}

// Async lets the connection hand the next queued message to the Handler while
// the request whose context is ctx keeps running. Until Async is called (or
// Handle returns), messages are handled strictly one at a time in the order
// they arrived. Call it once any work that must happen before later messages
// are seen is done, e.g. right away for a long-running call.
//
// Async has no effect on contexts that are not from a Handle call, and later
// calls on the same request are no-ops.
func Async(ctx context.Context) {
	if r, ok := ctx.Value(asyncKey{}).(*releaser); ok {
		r.release()
	}
}

type asyncKey struct{}

// releaser unblocks the handler queue exactly once.
type releaser struct {
	once sync.Once
	ch   chan struct{}
}

func (r *releaser) release() { r.once.Do(func() { close(r.ch) }) }

func (c *Connection) readIncoming(ctx, reqCtx context.Context, reader Reader, preempter Preempter) {
	var err error

	for {
		var msg Message
		msg, err = reader.Read(ctx)
		if isMalformedMessage(err) {
			// The transport is intact but this frame is not a usable message.
			// JSON-RPC requires answering with a null id; keep reading.
			if writeErr := c.write(ctx, &Response{Error: err}); writeErr != nil {
				err = writeErr
				break
			}
			continue
		}
		if err != nil {
			break
		}

		switch msg := msg.(type) {
		case *Request:
			c.acceptRequest(reqCtx, msg, preempter)
		case *Response:
			var ac *PendingCall
			c.updateInFlight(func(s *inFlightState) {
				if ac = s.outgoingCalls[msg.ID]; ac != nil {
					delete(s.outgoingCalls, msg.ID)
				}
			})
			// Outside the state lock: onResponse is the caller's code, and like
			// internalErrorf it could call back into the connection.
			if ac != nil {
				if ac.onResponse != nil {
					ac.onResponse(msg)
				}
				ac.retire(msg)
			} else if !c.issued(msg.ID) {
				// An answer to a call that Retire gave up on is no error. Which those are isn't kept: in some
				// protocols, such as MCP, a cancelled call gets no answer, so the list would only grow.
				if msg.Error != nil {
					c.internalErrorf("received error response for unknown request ID %v: %v", msg.ID, msg.Error)
				} else {
					c.internalErrorf("received response for unknown request ID %v", msg.ID)
				}
			}

		default:
			c.internalErrorf("Read returned an unexpected message type: %T", msg)
		}
	}

	c.updateInFlight(func(s *inFlightState) {
		s.reading = false
		s.readErr = err

		// Retire any outgoing requests that were still in flight: with the Reader no
		// longer being processed, they necessarily cannot receive a response.
		for id, ac := range s.outgoingCalls {
			ac.retire(&Response{ID: id, Error: err})
		}
		s.outgoingCalls = nil

		s.cancelCalls(fmt.Errorf("%w: %w", ErrServerClosing, err))
	})
}

// isMalformedMessage reports whether a Reader error rejects a single message
// (see DecodeMessage) rather than the transport.
func isMalformedMessage(err error) bool {
	return errors.Is(err, ErrParse) || errors.Is(err, ErrInvalidRequest)
}

func (c *Connection) start(ctx, reqCtx context.Context, reader Reader, preempter Preempter) {
	c.updateInFlight(func(s *inFlightState) {
		select {
		case <-c.done:
			// Bind already closed the connection; don't start a goroutine to read it
			return
		default:
		}

		// The goroutine started here will continue until the underlying stream is closed.
		//
		// (If the Binder closed the Connection already, this should error out and
		// return almost immediately.)
		s.reading = true
		go c.readIncoming(ctx, reqCtx, reader, preempter)
	})
}

func (c *Connection) write(ctx context.Context, msg Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var writer Writer
	select {
	case writer = <-c.writer:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { c.writer <- writer }()
	err := writer.Write(ctx, msg)

	// if ctx.Err() is non-nil, the error is likely due to the context being
	// canceled, so we shouldn't treat it as a connection error, but if err != nil
	// and ctx.Err() == nil, then the call to write failed
	// and we should cancel incoming calls
	if err != nil && ctx.Err() == nil {
		c.updateInFlight(func(s *inFlightState) {
			if s.writeErr == nil {
				s.writeErr = err
				s.cancelCalls(fmt.Errorf("%w: %w", ErrServerClosing, err))
			}
		})
	}

	return err
}

// Notify invokes the target method, has no id and doesn't expect a response.
func (c *Connection) Notify(ctx context.Context, method string, params any) (err error) {
	notify, err := NewNotification(method, params)
	if err != nil {
		return fmt.Errorf("marshaling notify parameters: %w", err)
	}

	attempted := false

	defer func() {
		if attempted {
			c.updateInFlight(func(s *inFlightState) {
				s.outgoingNotifications--
			})
		}
	}()

	c.updateInFlight(func(s *inFlightState) {
		// if there are still calls active a notification may be needed cancel
		// or manage them, so only shut down if no outgoing or incoming
		if len(s.outgoingCalls) == 0 && len(s.incomingByID) == 0 {
			err = s.shouldShutDown(ErrClientClosing)
			if err != nil {
				return
			}
		}
		s.outgoingNotifications++
		attempted = true
	})
	if err != nil {
		return err
	}

	return c.write(ctx, notify)
}

func (c *Connection) internalErrorf(format string, args ...any) error {
	err := fmt.Errorf(format, args...)
	if c.onInternalError == nil {
		panic("jsonrpc2: internal error: " + err.Error())
	}
	c.onInternalError(err)

	return fmt.Errorf("%w: %w", ErrInternal, err)
}

// Cancel cancels the Context passed to the Handle call for the inbound message
// with the given ID.
//
// Cancel will not complain if the ID is not a currently active message, and it
// will not cause any messages that have not arrived yet with that ID to be
// cancelled.
func (c *Connection) Cancel(id ID) {
	c.CancelCause(id, nil)
}

// CancelCause is like Cancel, but records cause as the reason the request's
// Context was canceled, readable through context.Cause. A nil cause reads as
// context.Canceled.
func (c *Connection) CancelCause(id ID, cause error) {
	var req *incomingRequest
	c.updateInFlight(func(s *inFlightState) {
		req = s.incomingByID[id]
	})
	if req != nil {
		req.cancel(cause)
	}
}

// Wait blocks until the connection is fully closed, but does not close it.
func (c *Connection) Wait() error {
	return c.wait(true)
}

func (c *Connection) wait(reportIOErrors bool) error {
	var err error
	<-c.done
	c.updateInFlight(func(s *inFlightState) {
		if reportIOErrors {
			if !errors.Is(s.readErr, io.EOF) {
				err = s.readErr
			}
			if err == nil && !errors.Is(s.writeErr, io.EOF) {
				err = s.writeErr
			}
		}
		if err == nil {
			err = s.closeErr
		}
	})
	return err
}

// Close shuts the connection down without waiting on the peer: it stops
// accepting new calls, cancels the Context of every incoming request still
// being handled, and fails outgoing calls still awaiting a response with
// ErrClientClosing. Once the handlers have returned (and their responses have
// been written) the transport is closed. Close blocks until then.
func (c *Connection) Close() error {
	c.updateInFlight(func(s *inFlightState) {
		s.connClosing = true
		c.cancelIncoming(ErrServerClosing)
		for id, ac := range s.outgoingCalls {
			ac.retire(&Response{ID: id, Error: ErrClientClosing})
		}
		s.outgoingCalls = nil
	})
	return c.wait(false)
}

// inFlightState records the state of the incoming and outgoing calls on a
// Connection.
type inFlightState struct {
	connClosing bool  // true when the Connection's Close method has been called
	reading     bool  // true while the readIncoming goroutine is running
	readErr     error // non-nil when the readIncoming goroutine exits (typically io.EOF)
	writeErr    error // non-nil if a call to the Writer has failed with a non-canceled Context

	// closer shuts down and cleans up the Reader and Writer state, ideally
	// interrupting any Read or Write call that is currently blocked. It is closed
	// when the state is idle and one of: connClosing is true, readErr is non-nil,
	// or writeErr is non-nil.
	//
	// After the closer has been invoked, the closer field is set to nil
	// and the closeErr field is simultaneously set to its result.
	closer   io.Closer
	closeErr error // error returned from closer.Close

	outgoingCalls         map[ID]*PendingCall
	outgoingNotifications int // # of notifications awaiting "write"

	// incoming stores the total number of incoming calls and notifications
	// that have not yet written or processed a result.
	incoming     int
	incomingByID map[ID]*incomingRequest

	// handlerQueue stores the backlog of calls and notifications that were not
	// already handled by a preempter.
	// The queue does not include the request currently being handled (if any).
	handlerQueue   []*incomingRequest
	handlerRunning bool
}

// cancelCalls cancels the incoming calls once the peer is most likely gone: nobody is left to answer. Notifications
// aren't cancelled, since what the peer sent before it left still counts. A handler of one that waits for its Context
// holds the connection open until Close.
func (s *inFlightState) cancelCalls(cause error) {
	for _, req := range s.incomingByID {
		req.cancel(cause)
	}
}

func (s *inFlightState) idle() bool {
	return len(s.outgoingCalls) == 0 && s.outgoingNotifications == 0 && s.incoming == 0 && !s.handlerRunning
}

func (s *inFlightState) shouldShutDown(errClosing error) error {
	if s.connClosing {
		return errClosing
	}

	if s.readErr != nil {
		return fmt.Errorf("%w: %w", errClosing, s.readErr)
	}
	if s.writeErr != nil {
		return fmt.Errorf("%w: %w", errClosing, s.writeErr)
	}
	return nil
}

func (c *Connection) updateInFlight(f func(*inFlightState)) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	s := &c.state
	f(s)

	select {
	case <-c.done:
		// The connection was already completely done at the start of this call to
		// updateInFlight, so it must remain so. (The call to f should have noticed
		// that and avoided making any updates that would cause the state to be
		// non-idle.)
		if !s.idle() {
			panic("jsonrpc2: updateInFlight transitioned to non-idle when already done")
		}

		return
	default:
	}

	if s.idle() && s.shouldShutDown(ErrUnknown) != nil {
		if s.closer != nil {
			s.closeErr = s.closer.Close()
			s.closer = nil
		}
		if s.reading {
			// The readIncoming goroutine is still running. Our call to Close should
			// cause it to exit soon, at which point it will make another call to
			// updateInFlight, set s.reading to false, and mark the Connection done.
		} else {
			// The readIncoming goroutine has exited, or never started to begin with.
			// Since everything else is idle, we're completely done.
			if c.onDone != nil {
				c.onDone()
			}
			close(c.done)
		}
	}
}

// async request tracks the state of an outgoing request until its response is
// received. request is from server to client
type PendingCall struct {
	id       ID
	ready    chan struct{} // closed after response has been set
	response *Response
	// onResponse, when set, runs on the reading goroutine before the
	// response is set.
	onResponse func(*Response)
}

func (ac *PendingCall) ID() ID {
	return ac.id
}

// check if result is already prepared
func (ac *PendingCall) IsReady() bool {
	select {
	case <-ac.ready:
		return true
	default:
		return false
	}
}

func (ac *PendingCall) retire(response *Response) {
	select {
	case <-ac.ready:
		panic(fmt.Sprintf("jsonrpc2: retire called twice for ID %v", ac.id))
	default:
	}

	ac.response = response
	// use close instead of sending value so that all waiters are unblocked
	// once closed, await is unblocked and response is available
	close(ac.ready)
}

func (ac *PendingCall) Await(ctx context.Context, result any) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ac.ready:
	}

	if ac.response.Error != nil {
		return ac.response.Error
	}

	if result == nil {
		return nil
	}

	return json.Unmarshal(ac.response.Result, result)
}

type incomingRequest struct {
	*Request // the request being processed
	ctx      context.Context
	cancel   context.CancelCauseFunc
}

func (c *Connection) reportNotificationError(err error) {
	if c.onNotificationError != nil {
		c.onNotificationError(err)
	}
}
