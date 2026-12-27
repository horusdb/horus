package changestream

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Consumer reads a change stream for as long as it can: when the
// stream breaks (its node stops, or the network does), it goes on from the
// last response handled on another node.
type Consumer struct {
	// Addrs are the nodes' change stream addresses (-change-stream-addr).
	Addrs []string
	// Dial are the options of the connections: their transport credentials
	// at least.
	Dial []grpc.DialOption
	// User and Password log in, on clusters with authentication.
	User, Password string
	// Request is the stream: its tables, where it begins, and its ranges.
	// Run advances its Position, and clears its tables' Restart once they
	// did.
	Request *StreamRequest
	// Handle handles a response, each of whose tables has its Schema. When
	// it returns nil the changes are done with: the stream goes on from the
	// response's position, which it saves if the consumer is to survive its
	// own restarts. Its error ends Run.
	Handle func(r *StreamResponse) error
	// Broken, if set, is told each time the stream broke, with what the
	// next attempt goes on after.
	Broken func(addr string, err error)
}

// handleError is an error of the Consumer's own Handle.
type handleError struct{ error }

func (e handleError) Unwrap() error { return e.error }

// Run consumes the stream until ctx is done, Handle fails, or the server
// refuses it for a reason that trying again does not change: the position
// of a table is too old (codes.OutOfRange), among others.
func (c *Consumer) Run(ctx context.Context) error {
	if len(c.Addrs) == 0 {
		return errors.New("changestream: no address")
	}
	retry := backoff{nodes: len(c.Addrs)}
	for i := rand.IntN(len(c.Addrs)); ; i++ {
		addr := c.Addrs[i%len(c.Addrs)]
		progress, err := c.stream(ctx, addr)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var h handleError
		if errors.As(err, &h) {
			return h.error
		}
		switch status.Code(err) {
		case codes.InvalidArgument, codes.NotFound, codes.FailedPrecondition, codes.OutOfRange,
			codes.Unauthenticated, codes.PermissionDenied:
			return err
		}
		if c.Broken != nil {
			c.Broken(addr, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retry.next(progress)):
		}
	}
}

const minWait, maxWait = 50 * time.Millisecond, 5 * time.Second

// backoff is how long a Consumer waits between attempts: twice as long each
// time every node was tried and none sent anything.
type backoff struct {
	nodes, failures int
	wait            time.Duration
}

// next is the wait after an attempt, which got something or not (progress).
func (b *backoff) next(progress bool) time.Duration {
	switch {
	case progress:
		b.failures, b.wait = 0, minWait
	case b.failures == 0:
		b.failures, b.wait = 1, minWait
	default:
		if b.failures%b.nodes == 0 {
			b.wait = min(2*b.wait, maxWait)
		}
		b.failures++
	}
	return b.wait
}

// stream consumes the stream of one node until it breaks, and reports
// whether anything came.
func (c *Consumer) stream(ctx context.Context, addr string) (progress bool, err error) {
	opts := append([]grpc.DialOption{
		// A node that vanished without closing the connection is found out.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 15 * time.Second, Timeout: 10 * time.Second}),
		// A response may hold one huge partition's row, before and after.
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256 << 20)),
	}, c.Dial...)
	cc, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return false, err
	}
	defer cc.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.User != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization",
			"Basic "+base64.StdEncoding.EncodeToString([]byte(c.User+":"+c.Password)))
	}
	s, err := NewChangeStreamClient(cc).Stream(ctx, c.Request)
	if err != nil {
		return false, err
	}
	schemas := map[[2]string]*Schema{}
	for {
		r, err := s.Recv()
		if err != nil {
			return progress, err
		}
		if len(r.Position) == 0 {
			return progress, fmt.Errorf("changestream: %s sent a response without a position", addr)
		}
		for _, t := range r.Tables {
			name := [2]string{t.Keyspace, t.Table}
			if t.Schema != nil {
				schemas[name] = t.Schema
			}
			if t.Schema = schemas[name]; t.Schema == nil {
				return progress, fmt.Errorf("changestream: %s sent changes of %s.%s without a schema", addr, t.Keyspace, t.Table)
			}
		}
		if err := c.Handle(r); err != nil {
			return progress, handleError{err}
		}
		c.Request.Position = r.Position
		for _, t := range c.Request.Tables {
			t.Restart = false
		}
		progress = true
	}
}
