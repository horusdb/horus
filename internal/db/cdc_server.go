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
	"github.com/horusdb/horus/internal/accord"
	"github.com/horusdb/horus/internal/cluster"
	"github.com/horusdb/horus/internal/cql"
	"github.com/horusdb/horus/internal/storage/lsm"
	"github.com/horusdb/horus/internal/storage/row"
	"github.com/horusdb/horus/internal/types"
)

// The change stream clients see (docs/cdc.md, changestream.proto). Any node
// serves it: it cuts the tokens asked for of each table in pieces along the
// ring, has one live replica of each send its changes (cdc_stream.go), those
// of all tables with the same requests, and passes them on with the position
// they lead to. When a replica fails, or the ring changes,
// another goes on from the same positions, which mean the same on all.

const (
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
type cdcToken struct{ tables []*cdcTokenTable }

type cdcTokenTable struct {
	keyspace, name string
	// columns are those selected by name, nil if all: one of them that was
	// dropped since is no mistake of the client's.
	columns []string
	log     lsm.TableID
	// done: the log was read to its end, at the epoch end, and there was
	// none after it.
	done   bool
	end    int64
	pieces []*cdcPiece
}

func (t *cdcToken) encode() []byte {
	// Ranges read by the same requests share their cursors, and tables that
	// were read equally far their pieces.
	var cursors [][]byte
	index := map[string]int{}
	var bodies [][]byte
	bodyIndex := map[string]int{}
	var tables []byte
	for _, tb := range t.tables {
		pieces := mergePieces(tb.pieces)
		body := binary.AppendUvarint(nil, uint64(len(pieces)))
		next := int64(math.MinInt64)
		for i, p := range pieces {
			c, ok := index[string(p.cursor)]
			if !ok {
				c = len(cursors)
				index[string(p.cursor)] = c
				cursors = append(cursors, p.cursor)
			}
			var flags byte
			if p.copying {
				flags |= pieceCopying
			}
			if p.Lo != next || i > 0 && next == math.MinInt64 {
				flags |= pieceApart
			}
			if p.Hi == math.MaxInt64 {
				flags |= pieceLast
			}
			body = append(body, flags)
			if flags&pieceApart != 0 {
				body = binary.BigEndian.AppendUint64(body, uint64(p.Lo))
			}
			if flags&pieceLast == 0 {
				body = binary.BigEndian.AppendUint64(body, uint64(p.Hi))
				next = p.Hi + 1
			}
			body = binary.AppendUvarint(body, uint64(c))
			if p.copying {
				body = appendBytes(body, p.after)
			}
		}
		n, ok := bodyIndex[string(body)]
		if !ok {
			n = len(bodies)
			bodyIndex[string(body)] = n
			bodies = append(bodies, body)
		}
		tables = appendBytes(tables, []byte(tb.keyspace))
		tables = appendBytes(tables, []byte(tb.name))
		tables = binary.AppendUvarint(tables, uint64(len(tb.columns)))
		for _, c := range tb.columns {
			tables = appendBytes(tables, []byte(c))
		}
		tables = binary.AppendUvarint(tables, uint64(tb.log))
		if tb.done {
			tables = binary.AppendUvarint(append(tables, 1), uint64(tb.end))
		} else {
			tables = append(tables, 0)
		}
		tables = binary.AppendUvarint(tables, uint64(n))
	}
	b := binary.AppendUvarint(nil, uint64(len(cursors)))
	for _, c := range cursors {
		b = appendBytes(b, c)
	}
	b = binary.AppendUvarint(b, uint64(len(bodies)))
	for _, body := range bodies {
		b = append(b, body...)
	}
	b = binary.AppendUvarint(b, uint64(len(t.tables)))
	return append(b, tables...)
}

// Flags of a piece in a position.
const (
	pieceCopying = 1 << iota
	pieceApart   // it does not start where the one before ends
	pieceLast    // it ends with the last token
)

func decodeCDCToken(b []byte) (*cdcToken, error) {
	r := &recordReader{b: b}
	fixed := func() int64 {
		var v int64
		for range 8 {
			v = v<<8 | int64(r.byte())
		}
		return v
	}
	var cursors [][]byte
	for n := r.uvarint(); n > 0 && r.err == nil; n-- {
		c := r.bytes()
		if _, err := cdcPositionHLC(c); len(c) > 0 && err != nil {
			return nil, err
		}
		cursors = append(cursors, c)
	}
	var bodies [][]*cdcPiece
	for n := r.uvarint(); n > 0 && r.err == nil; n-- {
		var pieces []*cdcPiece
		next, last := int64(math.MinInt64), false
		for m := r.uvarint(); m > 0 && r.err == nil; m-- {
			flags := r.byte()
			p := &cdcPiece{tokens: tokens{Lo: next, Hi: math.MaxInt64}, copying: flags&pieceCopying != 0}
			if flags&pieceApart != 0 {
				p.Lo = fixed()
			}
			if last || p.Lo < next || flags >= pieceLast<<1 {
				return nil, errBadKey
			}
			if last = flags&pieceLast != 0; !last {
				if p.Hi = fixed(); p.Hi == math.MaxInt64 {
					return nil, errBadKey
				}
				next = p.Hi + 1
			}
			i := r.uvarint()
			if p.copying {
				p.after = r.bytes()
			}
			if i >= uint64(len(cursors)) || p.Lo > p.Hi {
				return nil, errBadKey
			}
			if p.cursor = cursors[i]; len(p.cursor) == 0 && !p.copying {
				return nil, errBadKey
			}
			pieces = append(pieces, p)
		}
		if len(pieces) == 0 {
			return nil, errBadKey
		}
		bodies = append(bodies, pieces)
	}
	t := &cdcToken{}
	for n := r.uvarint(); n > 0 && r.err == nil; n-- {
		tb := &cdcTokenTable{keyspace: string(r.bytes()), name: string(r.bytes())}
		for m := r.uvarint(); m > 0 && r.err == nil; m-- {
			tb.columns = append(tb.columns, string(r.bytes()))
		}
		tb.log = lsm.TableID(r.uvarint())
		if tb.done = r.byte() == 1; tb.done {
			tb.end = int64(r.uvarint())
		}
		i := r.uvarint()
		if i >= uint64(len(bodies)) {
			return nil, errBadKey
		}
		for _, p := range bodies[i] {
			c := *p
			tb.pieces = append(tb.pieces, &c)
		}
		t.tables = append(t.tables, tb)
	}
	if r.err == nil && (len(r.b) > 0 || len(t.tables) == 0) {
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
	s := &cdcStream{p: p, srv: srv, avoid: map[string]time.Time{}, ranges: []tokens{{math.MinInt64, math.MaxInt64}}}
	var err error
	if s.user, err = c.login(srv.Context()); err != nil {
		return err
	}
	switch req.Start {
	case changestream.Start_START_COPY:
		s.copies = true
	case changestream.Start_START_LATEST:
	default:
		return status.Errorf(codes.InvalidArgument, "unknown start %d", req.Start)
	}
	if len(req.Ranges) > 0 {
		s.ranges = nil
		for _, r := range req.Ranges {
			s.ranges = append(s.ranges, tokens{r.First, r.Last})
		}
		slices.SortFunc(s.ranges, func(a, b tokens) int { return cmp.Compare(a.Lo, b.Lo) })
		for i, r := range s.ranges {
			if r.Lo > r.Hi || i > 0 && s.ranges[i-1].Hi >= r.Lo {
				return status.Error(codes.InvalidArgument, "the token ranges overlap, or one ends before it starts")
			}
		}
	}
	tok := &cdcToken{}
	if len(req.Position) > 0 {
		if tok, err = decodeCDCToken(req.Position); err != nil {
			return status.Error(codes.InvalidArgument, "the position is not one of a change stream")
		}
	}
	if len(req.Tables) == 0 {
		return status.Error(codes.InvalidArgument, "no tables to stream")
	}
	sc := d.schema.Load()
	for _, r := range req.Tables {
		t, err := parseStreamSelect(r.Select)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "%s: %v", r.Select, err)
		}
		if slices.ContainsFunc(s.tables, func(o *streamTable) bool { return o.keyspace == t.keyspace && o.name == t.name }) {
			return status.Errorf(codes.InvalidArgument, "table %s is there twice", tableName(t.keyspace, t.name))
		}
		i := slices.IndexFunc(tok.tables, func(o *cdcTokenTable) bool { return o.keyspace == t.keyspace && o.name == t.name })
		if i >= 0 && !r.Restart {
			at := tok.tables[i]
			t.cdcTokenTable.log, t.done, t.end, t.pieces = at.log, at.done, at.end, at.pieces
			if len(req.Ranges) > 0 {
				var covered bool
				if t.pieces, covered = clipPieces(at.pieces, s.ranges); !covered {
					return status.Errorf(codes.InvalidArgument, "the position does not cover the token ranges of table %s", tableName(t.keyspace, t.name))
				}
			}
			if !t.done {
				if sc.byCDC[t.log] == nil {
					return t.tooOld()
				}
				if err := t.check(sc.byCDC[t.log], at.columns); err != nil {
					return err
				}
			}
		} else {
			def, err := sc.table(t.keyspace, t.name)
			if err != nil {
				return status.Error(codes.NotFound, err.Error())
			}
			// (First, so that who may not read a table does not learn of it.)
			if err := s.allowed(t, def); err != nil {
				return err
			}
			if def.CDCLog == 0 {
				return status.Errorf(codes.FailedPrecondition, "table %s does not capture its changes: set cdc = true", tableName(t.keyspace, t.name))
			}
			if err := t.check(def, nil); err != nil {
				return err
			}
			t.log = def.CDCLog
			t.pieces = s.begin(s.ranges)
		}
		s.tables = append(s.tables, t)
	}
	if err := s.check(); err != nil {
		return err
	}
	d.metrics.changeStreams.Inc()
	defer d.metrics.changeStreams.Dec()
	return s.run(srv.Context())
}

// parseStreamSelect reads which columns of a table to stream: a SELECT of
// some or all columns, without anything else.
func parseStreamSelect(query string) (*streamTable, error) {
	st, err := cql.Parse(query)
	if err != nil {
		return nil, err
	}
	sel, ok := st.Statement.(*cql.Select)
	if !ok {
		return nil, errors.New("not a SELECT")
	}
	if sel.Keyspace == "" {
		return nil, errors.New("the table needs its keyspace: SELECT ... FROM keyspace.table")
	}
	if sel.Distinct || sel.JSON || len(sel.Where) > 0 || len(sel.GroupBy) > 0 || len(sel.OrderBy) > 0 || sel.PerPartitionLimit != nil || sel.Limit != nil || sel.AllowFiltering {
		return nil, errors.New("a stream selects columns only: SELECT columns FROM keyspace.table")
	}
	t := &streamTable{cdcTokenTable: cdcTokenTable{keyspace: sel.Keyspace, name: sel.Table}}
	for _, x := range sel.Selectors {
		c, ok := x.Expr.(*cql.ColumnSel)
		if !ok || x.Alias != "" {
			return nil, errors.New("a stream selects columns only, without functions or aliases")
		}
		t.columns = append(t.columns, c.Name)
	}
	return t, nil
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
	p    *proxy
	srv  changestream.ChangeStream_StreamServer
	user string
	// ranges are those of tables that begin, and copies whether with a copy.
	ranges []tokens
	copies bool
	tables []*streamTable
	// checked is the metadata last checked for permissions and new logs.
	checked *Schema
	// avoid holds until when nodes that failed are passed over.
	avoid map[string]time.Time
}

// streamTable is a table of a stream, and how far it is read (its pieces in
// token order).
type streamTable struct {
	cdcTokenTable
	// schema is the version last sent, and copying what was last sent of
	// that.
	schema  uint64
	copying bool
}

// begin returns the pieces of a table that begins as the request says.
func (s *cdcStream) begin(ranges []tokens) []*cdcPiece {
	var out []*cdcPiece
	for _, r := range ranges {
		out = append(out, &cdcPiece{tokens: r, copying: s.copies})
	}
	return out
}

// tooOld ends a stream whose position in a table lies before what is kept.
func (t *streamTable) tooOld() error {
	return status.Errorf(codes.OutOfRange, "the position of table %s is too old: changes after it may no longer be kept. Begin again with the table (TableRequest.restart), with a copy", tableName(t.keyspace, t.name))
}

// check refuses columns the table does not have; known are those it had.
func (t *streamTable) check(def *Table, known []string) error {
	for _, c := range t.columns {
		if def.Column(c) == nil && !slices.Contains(known, c) {
			return status.Errorf(codes.InvalidArgument, "table %s has no column %s", tableName(t.keyspace, t.name), c)
		}
	}
	return nil
}

// isCopying reports whether rows are still to be copied.
func (t *streamTable) isCopying() bool {
	return slices.ContainsFunc(t.pieces, func(pc *cdcPiece) bool { return pc.copying })
}

// isStarting reports whether a range has yet to take its start among the
// latest changes.
func (t *streamTable) isStarting() bool {
	return slices.ContainsFunc(t.pieces, func(pc *cdcPiece) bool { return !pc.copying && len(pc.cursor) == 0 })
}

func (s *cdcStream) isStarting() bool {
	return slices.ContainsFunc(s.tables, (*streamTable).isStarting)
}

// allowed reports whether the user may read what is streamed of a table: as
// a SELECT of it, and unmasked.
func (s *cdcStream) allowed(t *streamTable, def *Table) error {
	d := s.p.d
	if err := d.authorize(s.user, "SELECT", "data/"+def.Keyspace+"/"+def.Name); err != nil {
		return status.Error(codes.PermissionDenied, err.Error())
	}
	if d.masked(def, s.user) && slices.ContainsFunc(t.selected(def), func(c streamColumn) bool { return c.Mask != nil }) {
		return status.Errorf(codes.PermissionDenied, "User %s has no UNMASK permission on table %s, whose changes hold masked columns", s.user, tableName(def.Keyspace, def.Name))
	}
	return nil
}

// streamColumn is a column a client is sent, at its index in the schema it
// has.
type streamColumn struct {
	*Column
	index uint32
}

// selected returns the columns to send: the primary key's, and those the
// client selected.
func (t *streamTable) selected(def *Table) []streamColumn {
	var out []streamColumn
	for _, c := range def.AllColumns() {
		if t.columns == nil || c.Kind == PartitionKey || c.Kind == Clustering || slices.Contains(t.columns, c.Name) {
			out = append(out, streamColumn{c, uint32(len(out))})
		}
	}
	return out
}

// cdcPieceRef is a piece of a table of a stream.
type cdcPieceRef struct {
	table *streamTable
	log   lsm.TableID // the table's when the piece was cut
	piece int
}

// cdcResult is what a node sent of some tables.
type cdcResult struct {
	node   string
	tables []cdcTableResult
	copied bool
	// epoch is the node's metadata's.
	epoch int64
	err   error
}

type cdcTableResult struct {
	table *streamTable
	log   lsm.TableID
	// index are the pieces, and state theirs after records.
	index   []int
	state   []cdcPiece
	records []cdcRecord
}

var (
	// errStuck: a node did not move a range's position on.
	errStuck = errors.New("db: the node does not get further")
	// errLogEnded: a table being copied was truncated or dropped, or
	// captures no more.
	errLogEnded = errors.New("db: the CDC log ended")
)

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
// changes, one of them fails, or a table goes on to another log: then it
// returns nil, and how long to wait before the next try.
func (s *cdcStream) serve(parent context.Context) (time.Duration, error) {
	p := s.p
	ring := p.ring.Load()
	if ring.Empty() {
		return 100 * time.Millisecond, nil
	}
	if err := s.check(); err != nil {
		return 0, err
	}
	sc := s.checked
	for _, t := range s.tables {
		if l := sc.EndedLogs[t.log]; l != nil && !t.done {
			t.atEnd(l) // nothing of it is to be copied or started
		}
	}
	if !s.isStarting() {
		for _, t := range s.tables {
			if err := s.finish(t); err != nil {
				return 0, err
			}
		}
	}
	// First, every range of the latest changes takes its start: a position
	// lacking some would start them later when resumed.
	starting := s.isStarting()
	byNode := map[string][]cdcPieceRef{}
	unserved := false
	for _, t := range s.tables {
		if t.done {
			continue
		}
		var cut []*cdcPiece
		for _, pc := range mergePieces(t.pieces) {
			for _, seg := range segmentsOf(ring, pc.tokens) {
				part, _ := clipPieces([]*cdcPiece{pc}, []tokens{seg})
				cut = append(cut, part...)
			}
		}
		t.pieces = cut
		repl := sc.replicationOf(sc.byCDC[t.log].Storage)
		for i, pc := range t.pieces {
			if starting && (pc.copying || len(pc.cursor) > 0) {
				continue
			}
			if n := s.pick(ring.Replicas(repl, pc.Hi)); n != "" {
				byNode[n] = append(byNode[n], cdcPieceRef{t, t.log, i})
			} else {
				unserved = true
			}
		}
	}
	ctx, cancel := context.WithCancel(parent)
	results := make(chan *cdcResult)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for node, refs := range byNode {
		r := &cdcReader{s: s, node: node, starting: starting, out: results}
		for _, ref := range refs {
			if n := len(r.tables); n == 0 || r.tables[n-1].table != ref.table {
				r.tables = append(r.tables, readerTable{table: ref.table, log: ref.log, storage: sc.byCDC[ref.log].Storage})
			}
			rt := &r.tables[len(r.tables)-1]
			rt.index = append(rt.index, ref.piece)
			rt.state = append(rt.state, *ref.table.pieces[ref.piece])
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.run(ctx)
		}()
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var idle <-chan time.Time
	if len(byNode) == 0 && !unserved {
		// Every table was dropped: the client hears from this node only,
		// until there are some again.
		if err := s.respond(&changestream.StreamResponse{}); err != nil {
			return 0, err
		}
		t := time.NewTicker(p.opts.CDCHeartbeat)
		defer t.Stop()
		idle = t.C
	}
	for {
		select {
		case <-parent.Done():
			return 0, s.ended(parent)
		case <-p.stopCh:
			return 0, s.ended(parent)
		case <-idle:
			if err := s.respond(&changestream.StreamResponse{}); err != nil {
				return 0, err
			}
		case <-tick.C:
			if s.checked != p.d.schema.Load() {
				logs := s.logs()
				if err := s.check(); err != nil {
					return 0, err
				}
				if !slices.Equal(logs, s.logs()) {
					return 0, nil // one that was dropped is there again
				}
			}
			if unserved || p.ring.Load() != ring && !sameRing(ring, p.ring.Load()) {
				return time.Millisecond, nil
			}
		case r := <-results:
			if r.err != nil {
				if _, ok := status.FromError(r.err); ok {
					return 0, r.err
				}
				if errors.Is(r.err, errLogEnded) {
					// Not the node's failure: this one learns of it too.
					return 0, s.await(parent, r.node, r.epoch)
				}
				s.avoid[r.node] = time.Now().Add(cdcAvoid)
				return 10 * time.Millisecond, nil
			}
			finished, err := s.send(parent, r)
			if err != nil {
				return 0, err
			}
			if finished || starting && !s.isStarting() {
				return 0, nil // on to the next log; every range started
			}
		}
	}
}

// logs are the tables' logs.
func (s *cdcStream) logs() (out []lsm.TableID) {
	for _, t := range s.tables {
		out = append(out, t.log)
	}
	return out
}

// await waits until this node has the metadata of an epoch a node has.
func (s *cdcStream) await(ctx context.Context, node string, epoch int64) error {
	s.p.fetchEpoch(node, epoch)
	for s.p.d.schema.Load().Epoch < epoch {
		if !s.p.pause(ctx, 10*time.Millisecond) {
			return s.ended(ctx)
		}
	}
	return nil
}

// atEnd reports whether a table was read to the end of its log, which ended.
// What was yet to be copied of it is no more.
func (t *streamTable) atEnd(l *endedLog) bool {
	end := l.endPosition()
	for _, pc := range t.pieces {
		pc.copying, pc.after = false, nil
		if len(pc.cursor) == 0 {
			// (With a time: it is how old the position is.)
			pc.cursor = cdcPosition(accord.Timestamp{Epoch: l.end, HLC: l.at})
		}
	}
	return !slices.ContainsFunc(t.pieces, func(pc *cdcPiece) bool { return bytes.Compare(pc.cursor, end) < 0 })
}

// finish has a table that was read to the end of a log that ended go on with
// its next one, if there is one, and tells the client why.
func (s *cdcStream) finish(t *streamTable) error {
	for !t.done {
		l := s.checked.EndedLogs[t.log]
		if l == nil || !t.atEnd(l) {
			return nil
		}
		event := map[string]changestream.Event{logTruncated: changestream.Event_TRUNCATED, logDropped: changestream.Event_DROPPED,
			logStopped: changestream.Event_CAPTURE_STOPPED}[l.why]
		t.done, t.end = true, l.end
		s.next(t)
		change := &changestream.TableChanges{Keyspace: t.keyspace, Table: t.name, Event: event, Copying: t.isCopying()}
		// (The rows that follow have the next log's schema.)
		if t.schema == 0 {
			change.Schema, _ = streamSchema(l.t, t.selected(l.t))
		}
		t.schema, t.copying = 0, change.Copying
		if err := s.respond(&changestream.StreamResponse{Tables: []*changestream.TableChanges{change}}); err != nil {
			return err
		}
	}
	return nil
}

// next has a table that is done with a log begin the next one, if there is
// one: with a copy if the table had rows then and the request asks for
// copies, and otherwise with its first change.
func (s *cdcStream) next(t *streamTable) {
	def := s.checked.logAfter(t.keyspace, t.name, t.end)
	if def == nil {
		return
	}
	var ranges []tokens
	for _, pc := range mergePieces(t.pieces) {
		ranges = append(ranges, pc.tokens)
	}
	t.done, t.log, t.schema = false, def.CDCLog, 0
	t.pieces = s.begin(ranges)
	if def.CDCStart.Whole || !s.copies {
		for _, pc := range t.pieces {
			pc.copying, pc.cursor = false, def.CDCStart.position()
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

// check looks at the metadata, if it changed: it ends the stream if a log it
// reads is forgotten, or its user may not read a table any more, and begins
// the tables that were gone and are there again.
func (s *cdcStream) check() error {
	sc := s.p.d.schema.Load()
	if sc == s.checked {
		return nil
	}
	s.checked = sc
	for _, t := range s.tables {
		if t.done {
			if s.next(t); t.done {
				continue
			}
		}
		def := sc.byCDC[t.log]
		if def == nil {
			return t.tooOld()
		}
		if err := s.allowed(t, def); err != nil {
			return err
		}
	}
	return nil
}

// send passes on what a node sent and moves the stream's position. It
// reports whether a table got to the end of its log.
func (s *cdcStream) send(ctx context.Context, r *cdcResult) (finished bool, err error) {
	resp := &changestream.StreamResponse{}
	// What a newer definition of the table wrote is read with one at least
	// as new.
	epoch := r.epoch
	changes := make([][]*cdcChange, len(r.tables))
	if !r.copied {
		for i, t := range r.tables {
			changes[i] = make([]*cdcChange, len(t.records))
			for j, rec := range t.records {
				if changes[i][j], err = decodeCDCChange(rec.Value); err != nil {
					return false, status.Error(codes.Internal, "corrupt change record")
				}
				epoch = max(epoch, changes[i][j].epoch)
			}
		}
	}
	if err := s.await(ctx, r.node, epoch); err != nil {
		return false, err
	}
	logs := s.logs()
	if err := s.check(); err != nil {
		return false, err
	}
	finished = !slices.Equal(logs, s.logs())
	sent := 0
	for i, res := range r.tables {
		t := res.table
		if t.log != res.log || t.done {
			continue // (it went on to another meanwhile)
		}
		def := s.checked.byCDC[t.log]
		columns := t.selected(def)
		out := &changestream.TableChanges{Keyspace: t.keyspace, Table: t.name}
		for j, rec := range res.records {
			var ch *changestream.Change
			if r.copied {
				ch, err = copyOf(def, columns, rec, res.state[0].cursor)
			} else {
				ch, err = changeOf(def, columns, rec.Key, changes[i][j])
			}
			if err != nil {
				return false, status.Errorf(codes.Internal, "corrupt change record: %v", err)
			}
			if ch != nil {
				out.Changes = append(out.Changes, ch)
			}
		}
		for j, n := range res.index {
			pc := res.state[j]
			t.pieces[n] = &pc
		}
		if len(out.Changes) > 0 {
			sent += len(out.Changes)
			resp.Tables = append(resp.Tables, out)
		}
		if l := s.checked.EndedLogs[t.log]; l != nil && (t.isCopying() || t.atEnd(l)) {
			finished = true
		}
	}
	if s.isStarting() {
		return finished, nil // there is no position yet
	}
	s.p.d.metrics.changesSent.Add(float64(sent))
	return finished, s.respond(resp)
}

// respond sends a response, with the stream's position, and what is new
// about the tables: the schemas of those it has changes of, or that had none
// yet, and whether they are being copied.
func (s *cdcStream) respond(resp *changestream.StreamResponse) error {
	tok := &cdcToken{}
	for _, t := range s.tables {
		tok.tables = append(tok.tables, &t.cdcTokenTable)
		copying := t.isCopying()
		resp.Copying = resp.Copying || copying
		i := slices.IndexFunc(resp.Tables, func(c *changestream.TableChanges) bool { return c.Keyspace == t.keyspace && c.Table == t.name })
		if i >= 0 && resp.Tables[i].Event != changestream.Event_NONE || t.done {
			continue
		}
		if i < 0 && t.schema != 0 && copying == t.copying {
			continue
		}
		if i < 0 {
			i = len(resp.Tables)
			resp.Tables = append(resp.Tables, &changestream.TableChanges{Keyspace: t.keyspace, Table: t.name})
		}
		out := resp.Tables[i]
		out.Copying, t.copying = copying, copying
		def := s.checked.byCDC[t.log]
		if sc, version := streamSchema(def, t.selected(def)); version != t.schema {
			out.Schema, t.schema = sc, version
		}
	}
	resp.Position = tok.encode()
	return s.srv.Send(resp)
}

// cdcReader reads pieces of a stream's tables from one node.
type cdcReader struct {
	s        *cdcStream
	node     string
	tables   []readerTable
	starting bool
	out      chan<- *cdcResult
}

// readerTable are the pieces of a table that a reader reads.
type readerTable struct {
	table        *streamTable // (its other fields change meanwhile)
	storage, log lsm.TableID
	index        []int
	state        []cdcPiece
	// moved is when each last got further.
	moved []time.Time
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

// ask sends a request to the node, or emits why it failed: a failure that
// ends the stream is a gRPC status.
func (r *cdcReader) ask(ctx context.Context, req *cdcRequest) *cdcReply {
	req.MaxBytes = cdcBatchBytes
	actx, cancel := context.WithTimeout(ctx, req.Wait+cdcRequestSlack)
	defer cancel()
	res := &cdcResult{}
	rep, err := r.s.p.cdcAsk(actx, r.node, req)
	if err != nil {
		res.err = fmt.Errorf("db: change stream from %s: %v", r.node, err)
	} else {
		res.epoch = rep.Epoch
		switch rep.Failure {
		case "":
			return rep
		case cdcEnded:
			res.err = errLogEnded
		case cdcGone, cdcTooOld:
			res.err = errors.New("db: " + rep.Failure)
			for _, t := range r.tables {
				if t.log == rep.Log {
					res.err = t.table.tooOld()
				}
			}
		default:
			res.err = errors.New("db: " + rep.Failure)
		}
	}
	r.emit(ctx, res)
	return nil
}

// run reads the pieces until ctx ends or a request fails. Those being copied
// are copied one after the other, a page at a time, in between which the
// others' changes are read, so that none falls behind.
func (r *cdcReader) run(ctx context.Context) {
	heartbeat := r.s.p.opts.CDCHeartbeat
	for i := range r.tables {
		t := &r.tables[i]
		for range t.state {
			t.moved = append(t.moved, time.Now())
		}
	}
	first := 0
	for ctx.Err() == nil {
		copying := slices.IndexFunc(r.tables, func(t readerTable) bool { return slices.ContainsFunc(t.state, isPieceCopying) })
		if copying >= 0 {
			t := &r.tables[copying]
			i := slices.IndexFunc(t.state, isPieceCopying)
			pc := t.state[i]
			rep := r.ask(ctx, &cdcRequest{Op: "copy", After: pc.after,
				Tables: []cdcTableRequest{{Storage: t.storage, Log: t.log, Segments: []cdcSegment{{pc.tokens, pc.cursor}}}}})
			if rep == nil {
				return
			}
			pc.cursor, pc.after = rep.Tables[0].Cursors[0], rep.Next
			pc.copying = len(rep.Next) > 0
			t.state[i], t.moved[i] = pc, time.Now()
			if !r.emit(ctx, &cdcResult{copied: true, epoch: rep.Epoch, tables: []cdcTableResult{
				{table: t.table, log: t.log, index: []int{t.index[i]}, state: []cdcPiece{pc}, records: rep.Tables[0].Records}}}) {
				return
			}
		}
		req := &cdcRequest{Op: "poll", Wait: heartbeat, First: first}
		if copying >= 0 {
			req.Wait = 0
		}
		var which [][]int // the pieces asked for, by table of the request
		var of []*readerTable
		for i := range r.tables {
			t := &r.tables[i]
			ask := cdcTableRequest{Storage: t.storage, Log: t.log}
			var pieces []int
			for j, pc := range t.state {
				if !pc.copying && (!r.starting || len(pc.cursor) == 0) {
					pieces = append(pieces, j)
					ask.Segments = append(ask.Segments, cdcSegment{pc.tokens, pc.cursor})
				}
			}
			if len(pieces) > 0 {
				req.Tables, which, of = append(req.Tables, ask), append(which, pieces), append(of, t)
			}
		}
		if len(which) == 0 {
			if copying < 0 {
				return // every piece started
			}
			continue
		}
		rep := r.ask(ctx, req)
		if rep == nil {
			return
		}
		first = rep.First
		res := &cdcResult{epoch: rep.Epoch}
		for n, t := range of {
			out := cdcTableResult{table: t.table, log: t.log, records: rep.Tables[n].Records}
			for m, j := range which[n] {
				pc := &t.state[j]
				if cursor := rep.Tables[n].Cursors[m]; !bytes.Equal(pc.cursor, cursor) {
					pc.cursor, t.moved[j] = cursor, time.Now()
				} else if time.Since(t.moved[j]) > 4*heartbeat+cdcWatermarkTimeout {
					if rep.First != 0 || len(rep.Tables) > 1 && replyFull(rep) {
						continue // others' turn first
					}
					r.emit(ctx, &cdcResult{err: errStuck})
					return
				}
				out.index, out.state = append(out.index, t.index[j]), append(out.state, *pc)
			}
			res.tables = append(res.tables, out)
		}
		if !r.emit(ctx, res) {
			return
		}
	}
}

func isPieceCopying(pc cdcPiece) bool { return pc.copying }

// replyFull reports whether a poll left tables out for lack of space.
func replyFull(rep *cdcReply) bool {
	n := 0
	for _, t := range rep.Tables {
		for _, r := range t.Records {
			n += len(r.Key) + len(r.Value)
		}
	}
	return n >= cdcBatchBytes
}

// ---- changes as clients see them ----

// changeOf is a record of the CDC log, as if the columns dropped since had
// never been, like a copy of the table (copyOf): a row that only had those
// was not there. nil if nothing is left of the change.
func changeOf(t *Table, columns []streamColumn, key []byte, c *cdcChange) (*changestream.Change, error) {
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
	if out.Key, err = streamRow(t, columns, pk, c.suffix, nil); err != nil {
		return nil, err
	}
	if before != nil {
		if out.Before, err = streamRow(t, columns, pk, c.suffix, before); err != nil {
			return nil, err
		}
	}
	if after != nil {
		out.After, err = streamRow(t, columns, pk, c.suffix, after)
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
func copyOf(t *Table, columns []streamColumn, rec cdcRecord, position []byte) (*changestream.Change, error) {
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
	if out.Key, err = streamRow(t, columns, pk, suffix, nil); err != nil {
		return nil, err
	}
	out.After, err = streamRow(t, columns, pk, suffix, r)
	return out, err
}

// streamRow is the row (or static row) of a key suffix with its live cells;
// with nil, only its key.
func streamRow(t *Table, columns []streamColumn, pk, suffix []byte, r *row.Row) (*changestream.Row, error) {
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
	for _, c := range columns {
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
		if v := rd.value(c.Column); v != nil {
			out.Values = append(out.Values, &changestream.Value{Column: c.index, Value: v})
		}
	}
	return out, nil
}

// streamSchema is the definition of a table's columns for clients, and its
// version.
func streamSchema(t *Table, columns []streamColumn) (*changestream.Schema, uint64) {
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
	for _, c := range columns {
		out.Columns = append(out.Columns, &changestream.Column{Name: c.Name, Type: c.Type.String(), Kind: kinds[c.Kind]})
		fmt.Fprintf(h, "|%s:%s:%d:%d", c.Name, c.Type, c.Kind, c.ID)
		addTypes(c.Type)
	}
	out.Version = max(h.Sum64(), 1)
	return out, out.Version
}
