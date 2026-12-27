package db

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/horusdb/horus/changestream"
	"github.com/horusdb/horus/internal/cluster"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/horusdb/horus/internal/storage/row"
	"github.com/horusdb/horus/internal/types"
)

// The change stream clients see (docs/cdc.md, changestream.proto). Any node
// serves it: it cuts the tokens asked for in pieces along the ring, has one
// live replica of each send its changes (cdc_stream.go), and passes them on
// with the position they lead to. When a replica fails, or the ring changes,
// another goes on from the same positions, which mean the same on all.

const (
	// changeStreamVersion is the version of the protocol.
	changeStreamVersion = 1
	// cdcBatchBytes is the size past which a response is sent.
	cdcBatchBytes = 1 << 20
	// cdcAvoid is how long a node that failed is passed over.
	cdcAvoid = 5 * time.Second
	// cdcRequestSlack is how long a request to a node may take beyond the
	// time it waits for changes.
	cdcRequestSlack = 10 * time.Second
)

// cdcPiece is a token range of a stream and how far it is read.
type cdcPiece struct {
	tokens
	// cursor: the changes above it are to come. Empty before its copy, or a
	// stream of the latest changes, began.
	cursor []byte
	// copying: its rows are being copied, after the row key after; their
	// changes above cursor follow.
	copying bool
	after   []byte
}

func (a *cdcPiece) sameState(b *cdcPiece) bool {
	return a.copying == b.copying && len(a.after) == 0 && len(b.after) == 0 && bytes.Equal(a.cursor, b.cursor)
}

// cdcToken is a stream's position.
type cdcToken struct {
	storage, log lsm.TableID
	pieces       []*cdcPiece
}

const cdcTokenVersion = 1

func (t *cdcToken) encode() []byte {
	b := binary.AppendUvarint([]byte{cdcTokenVersion}, uint64(t.storage))
	b = binary.AppendUvarint(b, uint64(t.log))
	// Ranges read by the same requests share their cursors.
	var cursors [][]byte
	index := map[string]int{}
	for _, p := range t.pieces {
		if _, ok := index[string(p.cursor)]; !ok {
			index[string(p.cursor)] = len(cursors)
			cursors = append(cursors, p.cursor)
		}
	}
	b = binary.AppendUvarint(b, uint64(len(cursors)))
	for _, c := range cursors {
		b = appendBytes(b, c)
	}
	pieces := mergePieces(t.pieces)
	b = binary.AppendUvarint(b, uint64(len(pieces)))
	for _, p := range pieces {
		b = binary.AppendVarint(b, p.Lo)
		b = binary.AppendVarint(b, p.Hi)
		b = binary.AppendUvarint(b, uint64(index[string(p.cursor)]))
		if !p.copying {
			b = append(b, 0)
			continue
		}
		b = appendBytes(append(b, 1), p.after)
	}
	return b
}

func decodeCDCToken(b []byte) (*cdcToken, error) {
	r := &recordReader{b: b}
	if r.byte() != cdcTokenVersion {
		return nil, errBadKey
	}
	t := &cdcToken{storage: lsm.TableID(r.uvarint()), log: lsm.TableID(r.uvarint())}
	var cursors [][]byte
	for n := r.uvarint(); n > 0 && r.err == nil; n-- {
		c := r.bytes()
		if _, err := cdcPositionHLC(c); len(c) > 0 && err != nil {
			return nil, err
		}
		cursors = append(cursors, c)
	}
	for n := r.uvarint(); n > 0 && r.err == nil; n-- {
		p := &cdcPiece{tokens: tokens{Lo: r.varint(), Hi: r.varint()}}
		i := r.uvarint()
		p.copying = r.byte() == 1
		if p.copying {
			p.after = r.bytes()
		}
		if i >= uint64(len(cursors)) || p.Lo > p.Hi || len(t.pieces) > 0 && t.pieces[len(t.pieces)-1].Hi >= p.Lo {
			return nil, errBadKey
		}
		if p.cursor = cursors[i]; len(p.cursor) == 0 && !p.copying {
			return nil, errBadKey
		}
		t.pieces = append(t.pieces, p)
	}
	if r.err == nil && (len(r.b) > 0 || len(t.pieces) == 0) {
		return nil, errBadKey
	}
	return t, r.err
}

// mergePieces joins neighbours at the same position.
func mergePieces(in []*cdcPiece) []*cdcPiece {
	var out []*cdcPiece
	for _, p := range in {
		if n := len(out); n > 0 {
			if l := out[n-1]; l.Hi != math.MaxInt64 && l.Hi+1 == p.Lo && l.sameState(p) {
				merged := *l
				merged.Hi = p.Hi
				out[n-1] = &merged
				continue
			}
		}
		out = append(out, p)
	}
	return out
}

// clipPieces keeps the parts of the pieces in ranges, and reports whether
// they cover them.
func clipPieces(in []*cdcPiece, ranges []tokens) ([]*cdcPiece, bool) {
	var out []*cdcPiece
	covered := true
	for _, r := range ranges {
		next, done := r.Lo, false
		for _, p := range in {
			lo, hi := max(p.Lo, r.Lo), min(p.Hi, r.Hi)
			if lo > hi {
				continue
			}
			if done || lo != next {
				covered = false
			}
			c := *p
			c.Lo, c.Hi = lo, hi
			if len(c.after) > 0 {
				// The copy's place is in one part: those before are copied,
				// those after not begun, at the same cursor.
				switch at := tokenOf(c.after); {
				case hi < at:
					c.copying, c.after = false, nil
				case lo > at:
					c.after = nil
				}
			}
			out = append(out, &c)
			if done = hi == math.MaxInt64; !done {
				next = hi + 1
			}
		}
		if !done && next <= r.Hi {
			covered = false
		}
	}
	return out, covered
}

// ChangeStreamServer serves the change streams of a cluster's node.
type ChangeStreamServer struct {
	changestream.UnimplementedChangeStreamServer
	d *DB
}

// ChangeStreams returns the server of the database's change streams.
func (d *DB) ChangeStreams() *ChangeStreamServer { return &ChangeStreamServer{d: d} }

// Stream serves one stream.
func (c *ChangeStreamServer) Stream(req *changestream.StreamRequest, srv changestream.ChangeStream_StreamServer) error {
	d, p := c.d, c.d.proxy
	if p == nil {
		return status.Error(codes.FailedPrecondition, "change streams need a node of a cluster")
	}
	if req.ProtocolVersion != changeStreamVersion {
		return status.Errorf(codes.Unimplemented, "protocol version %d is not supported: this server speaks version %d", req.ProtocolVersion, changeStreamVersion)
	}
	s := &cdcStream{p: p, srv: srv, avoid: map[string]time.Time{}, keyspace: req.Keyspace, table: req.Table}
	var err error
	if s.user, err = c.login(srv.Context()); err != nil {
		return err
	}
	t, err := d.schema.Load().table(req.Keyspace, req.Table)
	if err != nil {
		return status.Error(codes.NotFound, err.Error())
	}
	if err := s.allowed(t); err != nil {
		return err
	}
	if t.CDCLog == 0 {
		return status.Errorf(codes.FailedPrecondition, "table %s.%s does not capture its changes: set cdc = true", req.Keyspace, req.Table)
	}
	s.storage, s.log = t.Storage, t.CDCLog
	ranges := []tokens{{math.MinInt64, math.MaxInt64}}
	if len(req.Ranges) > 0 {
		ranges = nil
		for _, r := range req.Ranges {
			ranges = append(ranges, tokens{r.First, r.Last})
		}
		slices.SortFunc(ranges, func(a, b tokens) int { return cmp.Compare(a.Lo, b.Lo) })
		for i, r := range ranges {
			if r.Lo > r.Hi || i > 0 && ranges[i-1].Hi >= r.Lo {
				return status.Error(codes.InvalidArgument, "the token ranges overlap, or one ends before it starts")
			}
		}
	}
	if len(req.Position) > 0 {
		tok, err := decodeCDCToken(req.Position)
		if err != nil {
			return status.Error(codes.InvalidArgument, "the position is not one of a change stream")
		}
		if tok.storage != t.Storage || tok.log != t.CDCLog {
			return s.gone()
		}
		var covered bool
		if len(req.Ranges) == 0 {
			s.pieces = tok.pieces
		} else if s.pieces, covered = clipPieces(tok.pieces, ranges); !covered {
			return status.Error(codes.InvalidArgument, "the position does not cover the token ranges")
		}
	} else {
		if req.Start != changestream.Start_START_COPY && req.Start != changestream.Start_START_LATEST {
			return status.Errorf(codes.InvalidArgument, "unknown start %d", req.Start)
		}
		for _, r := range ranges {
			s.pieces = append(s.pieces, &cdcPiece{tokens: r, copying: req.Start == changestream.Start_START_COPY})
		}
	}
	d.metrics.changeStreams.Inc()
	defer d.metrics.changeStreams.Dec()
	return s.run(srv.Context())
}

// login authenticates a call: HTTP basic credentials in the authorization
// metadata.
func (c *ChangeStreamServer) login(ctx context.Context) (string, error) {
	if !c.d.AuthEnabled() {
		return "", nil
	}
	md, _ := metadata.FromIncomingContext(ctx)
	for _, v := range md.Get("authorization") {
		scheme, cred, _ := strings.Cut(v, " ")
		if !strings.EqualFold(scheme, "basic") {
			continue
		}
		b, err := base64.StdEncoding.DecodeString(strings.TrimSpace(cred))
		if err != nil {
			break
		}
		user, password, ok := strings.Cut(string(b), ":")
		if !ok {
			break
		}
		if err := c.d.Authenticate(user, password); err != nil {
			return "", status.Error(codes.Unauthenticated, err.Error())
		}
		return user, nil
	}
	return "", status.Error(codes.Unauthenticated, "log in with basic credentials in the authorization metadata")
}

// cdcStream is a stream being served. Only run's goroutine changes it.
type cdcStream struct {
	p                     *proxy
	srv                   changestream.ChangeStream_StreamServer
	user, keyspace, table string
	storage, log          lsm.TableID
	pieces                []*cdcPiece // in token order
	// schema is the version last sent, and checked the metadata's epoch
	// last checked for permissions.
	schema  uint64
	checked int64
	// avoid holds until when nodes that failed are passed over.
	avoid map[string]time.Time
}

func (s *cdcStream) gone() error {
	return status.Errorf(codes.FailedPrecondition, "the position is from before the changes of %s.%s were recorded anew (the table was truncated or created again, or cdc turned off and on): start again without a position, with a copy", s.keyspace, s.table)
}

func (s *cdcStream) allowed(t *Table) error {
	d := s.p.d
	if err := d.authorize(s.user, "SELECT", "data/"+t.Keyspace+"/"+t.Name); err != nil {
		return status.Error(codes.PermissionDenied, err.Error())
	}
	if d.masked(t, s.user) {
		return status.Errorf(codes.PermissionDenied, "User %s has no UNMASK permission on table %s.%s, whose changes hold masked columns", s.user, t.Keyspace, t.Name)
	}
	return nil
}

// cdcResult is what a node sent for some pieces.
type cdcResult struct {
	node string
	// index are the pieces, and state theirs after records.
	index   []int
	state   []cdcPiece
	records []cdcRecord
	copied  bool
	// epoch is the node's metadata's.
	epoch int64
	err   error
}

// errStuck: a node did not move a range's position on.
var errStuck = errors.New("db: the node does not get further")

func (s *cdcStream) run(ctx context.Context) error {
	for {
		again, err := s.serve(ctx)
		if err != nil {
			return err
		}
		if again > 0 && !s.p.pause(ctx, again) {
			return s.ended(ctx)
		}
	}
}

func (s *cdcStream) ended(ctx context.Context) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	return status.Error(codes.Unavailable, "the node is stopping")
}

// serve sends the changes the nodes send with the ring as it is, until it
// changes or one of them fails: then it returns nil, and how long to wait
// before the next try.
func (s *cdcStream) serve(parent context.Context) (time.Duration, error) {
	p := s.p
	ring := p.ring.Load()
	if ring.Empty() {
		return 100 * time.Millisecond, nil
	}
	t := p.d.schema.Load().byCDC[s.log]
	if t == nil {
		return 0, s.gone()
	}
	var cut []*cdcPiece
	for _, pc := range mergePieces(s.pieces) {
		for _, seg := range segmentsOf(ring, pc.tokens) {
			part, _ := clipPieces([]*cdcPiece{pc}, []tokens{seg})
			cut = append(cut, part...)
		}
	}
	s.pieces = cut
	// First, every range of a stream of the latest changes takes its start:
	// a position lacking some would start them later when resumed.
	starting := slices.ContainsFunc(s.pieces, func(pc *cdcPiece) bool { return !pc.copying && len(pc.cursor) == 0 })
	repl := p.d.schema.Load().Keyspaces[t.Keyspace].Replication
	byNode := map[string][]int{}
	unserved := false
	for i, pc := range s.pieces {
		if starting && (pc.copying || len(pc.cursor) > 0) {
			continue
		}
		if n := s.pick(ring.Replicas(repl, pc.Hi)); n != "" {
			byNode[n] = append(byNode[n], i)
		} else {
			unserved = true
		}
	}
	ctx, cancel := context.WithCancel(parent)
	results := make(chan *cdcResult)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for node, index := range byNode {
		r := &cdcReader{s: s, node: node, index: index, starting: starting, out: results}
		for _, i := range index {
			r.state = append(r.state, *s.pieces[i])
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.run(ctx)
		}()
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-parent.Done():
			return 0, s.ended(parent)
		case <-p.stopCh:
			return 0, s.ended(parent)
		case <-tick.C:
			if err := s.check(); err != nil {
				return 0, err
			}
			if unserved || p.ring.Load() != ring && !sameRing(ring, p.ring.Load()) {
				return time.Millisecond, nil
			}
		case r := <-results:
			if r.err != nil {
				if _, ok := status.FromError(r.err); ok {
					return 0, r.err
				}
				s.avoid[r.node] = time.Now().Add(cdcAvoid)
				return 10 * time.Millisecond, nil
			}
			if err := s.send(parent, r); err != nil {
				return 0, err
			}
			if starting && !slices.ContainsFunc(s.pieces, func(pc *cdcPiece) bool { return !pc.copying && len(pc.cursor) == 0 }) {
				return 0, nil // every range started
			}
		}
	}
}

// sameRing reports whether two rings have the same tokens and owners (a new
// one is made at every change of the metadata).
func sameRing(a, b *cluster.Ring) bool {
	ra, rb := a.Ranges(), b.Ranges()
	if !slices.Equal(ra, rb) {
		return false
	}
	one := map[string]string{"class": "SimpleStrategy", "replication_factor": "1"}
	for _, r := range ra {
		na, nb := a.Replicas(one, r[1]), b.Replicas(one, r[1])
		if len(na) != 1 || len(nb) != 1 || na[0].HostID != nb[0].HostID || na[0].Addr != nb[0].Addr {
			return false
		}
	}
	return true
}

// pick chooses the replica to read a range from: this node, else the
// nearest that is up and has not just failed; "" if none is up.
func (s *cdcStream) pick(reps []*cluster.Node) string {
	now := time.Now()
	best, rank := "", math.MaxInt
	for _, n := range reps {
		if !s.p.up(n) {
			continue
		}
		r := s.p.accordProximity(accordID(n))
		if n.Addr == s.p.self {
			r = 0
		}
		if until, ok := s.avoid[n.Addr]; ok {
			if now.After(until) {
				delete(s.avoid, n.Addr)
			} else {
				r += 100
			}
		}
		if r < rank {
			best, rank = n.Addr, r
		}
	}
	return best
}

// check ends the stream of a table that is gone, or that its user may not
// read any more.
func (s *cdcStream) check() error {
	sc := s.p.d.schema.Load()
	if sc.Epoch == s.checked {
		return nil
	}
	t := sc.byCDC[s.log]
	if t == nil {
		return s.gone()
	}
	s.checked = sc.Epoch
	return s.allowed(t)
}

// send passes on what a node sent and moves the stream's position.
func (s *cdcStream) send(ctx context.Context, r *cdcResult) error {
	resp := &changestream.StreamResponse{}
	// What a newer definition of the table wrote is read with one at least
	// as new.
	epoch := r.epoch
	changes := make([]*cdcChange, len(r.records))
	if !r.copied {
		for i, rec := range r.records {
			var err error
			if changes[i], err = decodeCDCChange(rec.Value); err != nil {
				return status.Error(codes.Internal, "corrupt change record")
			}
			epoch = max(epoch, changes[i].epoch)
		}
	}
	p := s.p
	p.fetchEpoch(r.node, epoch)
	for p.d.schema.Load().Epoch < epoch {
		if !p.pause(ctx, 10*time.Millisecond) {
			return s.ended(ctx)
		}
	}
	if err := s.check(); err != nil {
		return err
	}
	t := p.d.schema.Load().byCDC[s.log]
	if t == nil {
		return s.gone()
	}
	for i, rec := range r.records {
		var ch *changestream.Change
		var err error
		if r.copied {
			ch, err = copyOf(t, rec, r.state[0].cursor)
		} else {
			ch, err = changeOf(t, rec.Key, changes[i])
		}
		if err != nil {
			return status.Errorf(codes.Internal, "corrupt change record: %v", err)
		}
		if ch != nil {
			resp.Changes = append(resp.Changes, ch)
		}
	}
	for i, n := range r.index {
		pc := r.state[i]
		s.pieces[n] = &pc
	}
	if slices.ContainsFunc(s.pieces, func(pc *cdcPiece) bool { return !pc.copying && len(pc.cursor) == 0 }) {
		return nil // still starting: there is no position yet
	}
	if sc, version := streamSchema(t); version != s.schema {
		resp.Schema, s.schema = sc, version
	}
	p.d.metrics.changesSent.Add(float64(len(resp.Changes)))
	return s.respond(resp)
}

func (s *cdcStream) respond(resp *changestream.StreamResponse) error {
	if s.schema == 0 {
		t := s.p.d.schema.Load().byCDC[s.log]
		if t == nil {
			return s.gone()
		}
		resp.Schema, s.schema = streamSchema(t)
	}
	resp.Position = (&cdcToken{storage: s.storage, log: s.log, pieces: s.pieces}).encode()
	resp.Copying = slices.ContainsFunc(s.pieces, func(pc *cdcPiece) bool { return pc.copying })
	return s.srv.Send(resp)
}

// cdcReader reads pieces of a stream from one node.
type cdcReader struct {
	s        *cdcStream
	node     string
	index    []int
	state    []cdcPiece
	starting bool
	out      chan<- *cdcResult
}

func (r *cdcReader) emit(ctx context.Context, res *cdcResult) bool {
	res.node = r.node
	select {
	case r.out <- res:
		return res.err == nil
	case <-ctx.Done():
		return false
	}
}

// ask sends a request to the node; a failure that ends the stream is a gRPC
// status.
func (r *cdcReader) ask(ctx context.Context, req *cdcRequest) (*cdcReply, error) {
	s := r.s
	req.Storage, req.Log, req.MaxBytes = s.storage, s.log, cdcBatchBytes
	ctx, cancel := context.WithTimeout(ctx, req.Wait+cdcRequestSlack)
	defer cancel()
	rep, err := s.p.cdcAsk(ctx, r.node, req)
	if err != nil {
		return nil, fmt.Errorf("db: change stream from %s: %v", r.node, err)
	}
	switch rep.Failure {
	case "":
		return rep, nil
	case cdcGone:
		return nil, s.gone()
	case cdcTooOld:
		return nil, status.Errorf(codes.OutOfRange, "the position is too old: changes of %s.%s after it may no longer be kept. Start again without a position, with a copy", s.keyspace, s.table)
	}
	return nil, errors.New("db: " + rep.Failure)
}

// run reads the pieces until ctx ends or a request fails. Those being copied
// are copied one after the other, a page at a time, in between which the
// others' changes are read, so that none falls behind.
func (r *cdcReader) run(ctx context.Context) {
	heartbeat := r.s.p.opts.CDCHeartbeat
	moved := make([]time.Time, len(r.state))
	for i := range moved {
		moved[i] = time.Now()
	}
	for ctx.Err() == nil {
		copying := slices.IndexFunc(r.state, func(pc cdcPiece) bool { return pc.copying })
		if copying >= 0 {
			pc := r.state[copying]
			rep, err := r.ask(ctx, &cdcRequest{Op: "copy", Segments: []cdcSegment{{pc.tokens, pc.cursor}}, After: pc.after})
			if err != nil {
				r.emit(ctx, &cdcResult{err: err})
				return
			}
			pc.cursor, pc.after = rep.Cursors[0], rep.Next
			pc.copying = len(rep.Next) > 0
			r.state[copying], moved[copying] = pc, time.Now()
			if !r.emit(ctx, &cdcResult{index: []int{r.index[copying]}, state: []cdcPiece{pc}, records: rep.Records, copied: true, epoch: rep.Epoch}) {
				return
			}
		}
		req := &cdcRequest{Op: "poll", Wait: heartbeat}
		if copying >= 0 {
			req.Wait = 0
		}
		var which []int
		for i, pc := range r.state {
			if !pc.copying && (!r.starting || len(pc.cursor) == 0) {
				which = append(which, i)
				req.Segments = append(req.Segments, cdcSegment{pc.tokens, pc.cursor})
			}
		}
		if len(which) == 0 {
			if copying < 0 {
				return // every piece started
			}
			continue
		}
		rep, err := r.ask(ctx, req)
		if err != nil {
			r.emit(ctx, &cdcResult{err: err})
			return
		}
		res := &cdcResult{records: rep.Records, epoch: rep.Epoch}
		for n, i := range which {
			pc := &r.state[i]
			if !bytes.Equal(pc.cursor, rep.Cursors[n]) {
				pc.cursor, moved[i] = rep.Cursors[n], time.Now()
			} else if time.Since(moved[i]) > 4*heartbeat+cdcWatermarkTimeout {
				r.emit(ctx, &cdcResult{err: errStuck})
				return
			}
			res.index, res.state = append(res.index, r.index[i]), append(res.state, *pc)
		}
		if !r.emit(ctx, res) {
			return
		}
	}
}

// ---- changes as clients see them ----

// changeOf is a record of the CDC log, as if the columns dropped since had
// never been, like a copy of the table (copyOf): a row that only had those
// was not there. nil if nothing is left of the change.
func changeOf(t *Table, key []byte, c *cdcChange) (*changestream.Change, error) {
	hlc, _, pk, err := parseCDCKey(key)
	if err != nil {
		return nil, err
	}
	before, after := knownRow(t, c.before), knownRow(t, c.after)
	out := &changestream.Change{Timestamp: hlc, Position: key, Static: c.static()}
	switch {
	case before == nil && after == nil:
		return nil, nil
	case before == nil:
		out.Operation = changestream.Operation_INSERT
	case after == nil:
		out.Operation = changestream.Operation_DELETE
	default:
		out.Operation = changestream.Operation_UPDATE
	}
	if out.Key, err = streamRow(t, pk, c.suffix, nil); err != nil {
		return nil, err
	}
	if before != nil {
		if out.Before, err = streamRow(t, pk, c.suffix, before); err != nil {
			return nil, err
		}
	}
	if after != nil {
		out.After, err = streamRow(t, pk, c.suffix, after)
	}
	return out, err
}

// knownRow is a row without the cells of columns dropped since; nil if it
// has no other.
func knownRow(t *Table, r *row.Row) *row.Row {
	if r == nil {
		return nil
	}
	cells := knownCells(t, slices.Clone(r.Cells))
	if len(cells) == 0 {
		return nil
	}
	return &row.Row{Deletion: r.Deletion, Cells: cells}
}

// copyOf is a row of the table that a copy read; nil if it only has columns
// dropped since.
func copyOf(t *Table, rec cdcRecord, position []byte) (*changestream.Change, error) {
	r, err := row.Decode(rec.Value)
	if err != nil {
		return nil, err
	}
	if r.Cells = knownCells(t, r.Cells); len(r.Cells) == 0 {
		return nil, nil
	}
	_, pk, suffix, err := parsePartition(rec.Key)
	if err != nil {
		return nil, err
	}
	out := &changestream.Change{Operation: changestream.Operation_COPY, Position: position,
		Static: len(suffix) == 1 && suffix[0] == headerSuffix, Timestamp: row.NoTimestamp}
	for _, c := range r.Cells {
		out.Timestamp = max(out.Timestamp, c.Timestamp)
	}
	if out.Key, err = streamRow(t, pk, suffix, nil); err != nil {
		return nil, err
	}
	out.After, err = streamRow(t, pk, suffix, r)
	return out, err
}

// streamRow is the row (or static row) of a key suffix with its live cells;
// with nil, only its key.
func streamRow(t *Table, pk, suffix []byte, r *row.Row) (*changestream.Row, error) {
	static := len(suffix) == 1 && suffix[0] == headerSuffix
	rd := &rowData{ck: [][]byte{}}
	var err error
	if rd.pk, err = splitPartitionKey(pk, len(t.PartitionKey)); err != nil {
		return nil, err
	}
	if !static && len(t.Clustering) > 0 {
		if rd.ck, err = parseClustering(t, suffix); err != nil {
			return nil, err
		}
	}
	if r != nil {
		if static {
			rd.statics = r.Cells
		} else {
			rd.cells = r.Cells
		}
	}
	out := &changestream.Row{}
	for i, c := range t.AllColumns() {
		switch c.Kind {
		case PartitionKey:
		case Clustering:
			if static {
				continue
			}
		default:
			if r == nil || (c.Kind == Static) != static {
				continue
			}
		}
		if v := rd.value(c); v != nil {
			out.Values = append(out.Values, &changestream.Value{Column: uint32(i), Value: v})
		}
	}
	return out, nil
}

// streamSchema is a table's definition for clients, and its version.
func streamSchema(t *Table) (*changestream.Schema, uint64) {
	out := &changestream.Schema{Keyspace: t.Keyspace, Table: t.Name}
	kinds := map[ColumnKind]changestream.Column_Kind{PartitionKey: changestream.Column_PARTITION_KEY, Clustering: changestream.Column_CLUSTERING,
		Static: changestream.Column_STATIC, Regular: changestream.Column_REGULAR}
	h := fnv.New64a()
	seen := map[string]bool{}
	var addTypes func(typ *types.Type)
	addTypes = func(typ *types.Type) {
		for _, e := range typ.Elems {
			addTypes(e)
		}
		if typ.Kind != types.UDT || seen[typ.Name] {
			return
		}
		seen[typ.Name] = true
		u := &changestream.UserType{Name: typ.Name}
		fmt.Fprintf(h, "|%s", typ.Name)
		for i, f := range typ.Fields {
			u.Fields = append(u.Fields, &changestream.UserType_Field{Name: f, Type: typ.Elems[i].String()})
			fmt.Fprintf(h, ",%s:%s", f, typ.Elems[i])
		}
		out.UserTypes = append(out.UserTypes, u)
	}
	fmt.Fprintf(h, "%d", t.Storage)
	for _, c := range t.AllColumns() {
		out.Columns = append(out.Columns, &changestream.Column{Name: c.Name, Type: c.Type.String(), Kind: kinds[c.Kind]})
		fmt.Fprintf(h, "|%s:%s:%d:%d", c.Name, c.Type, c.Kind, c.ID)
		addTypes(c.Type)
	}
	out.Version = max(h.Sum64(), 1)
	return out, out.Version
}
