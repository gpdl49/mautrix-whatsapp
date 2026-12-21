// Command hypermeow-check tests and times whatsmeow against hypermeow on one
// Postgres database. The same source is built once per library (see run.sh).
// The "main" database is the bridge's; the "peers" database holds the contacts,
// which always run on whatsmeow. All data is synthetic and nothing is connected.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/lib/pq"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-whatsapp/pkg/hypermeowdb"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/store/sqlstore/upgrades"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func must[T any](v T, err error) T { check(err); return v }
func check(err error) {
	if err != nil {
		panic(err)
	}
}

const logins = 3

var (
	contacts = flag.Int("contacts", 30, "contacts per login, two devices each")
	legacy   = flag.Int("legacy", 4, "contacts whose session is still stored under the phone number")
	skipOld  = flag.Bool("skip-legacy", false, "send-peers: leave out those contacts, as receiving moves their session to the LID")
	groupsN  = flag.Int("groups", 4, "groups per login")
	members  = flag.Int("members", 25, "members per group")
	extra    = flag.Int("lids", 5000, "unrelated rows in the LID map")
	mainURI  = flag.String("main", "", "bridge database")
	peersURI = flag.String("peers", "", "contacts' database")
	file     = flag.String("file", "", "mailbox file")
	count    = flag.Int("n", 1, "messages per pair or iterations")
	verbose  = flag.Bool("v", false, "log warnings")
)

type queryCounter struct{ n atomic.Int64 }

func (c *queryCounter) QueryTiming(_ context.Context, method, _ string, _ []any, _ int, _ time.Duration, _ error) {
	if method == "EndRows" || method == "<Transaction>" {
		return
	}
	c.n.Add(1)
}
func (c *queryCounter) WarnUnsupportedVersion(_, _, _ int)             {}
func (c *queryCounter) PrepareUpgrade(_, _, _ int)                     {}
func (c *queryCounter) DoUpgrade(_, _ int, _ string, _ dbutil.TxnMode) {}
func (c *queryCounter) Warn(string, ...any)                            {}

type side struct {
	db    *dbutil.Database
	c     *sqlstore.Container
	q     *queryCounter
	devs  map[types.JID]*store.Device // by LID including device
	clis  map[types.JID]*whatsmeow.Client
	order []types.JID
}

func openDB(uri string, log dbutil.DatabaseLogger) *dbutil.Database {
	// Pool limits as in the production config.
	return must(dbutil.NewFromConfig("", dbutil.Config{PoolConfig: dbutil.PoolConfig{
		Type: "postgres", URI: uri, MaxOpenConns: 5, MaxIdleConns: 1,
	}}, log))
}

func open(ctx context.Context, uri string) *side {
	sqlstore.PostgresArrayWrapper = pq.Array
	q := &queryCounter{}
	s := &side{db: openDB(uri, q), q: q, devs: map[types.JID]*store.Device{}, clis: map[types.JID]*whatsmeow.Client{}}
	s.c = sqlstore.NewWithWrappedDB(s.db.Child("whatsmeow_version", upgrades.Table, q), waLog.Noop)
	return s
}

func (s *side) load(ctx context.Context) *side {
	for _, dev := range must(s.c.GetAllDevices(ctx)) {
		s.devs[dev.LID] = dev
		s.order = append(s.order, dev.LID)
	}
	slices.SortFunc(s.order, func(a, b types.JID) int { return strings.Compare(a.String(), b.String()) })
	return s
}

func (s *side) client(lid types.JID) *whatsmeow.Client {
	if cli := s.clis[lid]; cli != nil {
		return cli
	}
	dev := s.devs[lid]
	if dev == nil {
		panic("no device " + lid.String())
	}
	log := waLog.Noop
	if *verbose {
		log = waLog.Zerolog(zerolog.New(zerolog.NewConsoleWriter()).Level(zerolog.WarnLevel))
	}
	cli := whatsmeow.NewClient(dev, log)
	// As in pkg/connector/client.go
	cli.SynchronousAck = true
	cli.EnableDecryptedEventBuffer = true
	cli.UnifiedSessionInterval = 24 * time.Hour
	s.clis[lid] = cli
	return cli
}

func jid(user int, dev uint16, server string) types.JID {
	return types.JID{User: strconv.Itoa(user), Device: dev, Server: server}
}
func mainPN(i int) types.JID  { return jid(15550100000+i, 5, types.DefaultUserServer) }
func mainLID(i int) types.JID { return jid(700000000100000+i, 5, types.HiddenUserServer) }
func peerPN(i int, d uint16) types.JID {
	return jid(15550200000+i, d, types.DefaultUserServer)
}
func peerLID(i int, d uint16) types.JID {
	return jid(800000000200000+i, d, types.HiddenUserServer)
}
func group(login, g int) types.JID {
	return types.NewJID(fmt.Sprintf("1203630000%02d%04d", login, g), types.GroupServer)
}

var peerDevices = []uint16{0, 7}

// pnOf maps a synthetic LID back to its phone number JID.
func pnOf(lid types.JID) types.JID {
	n := must(strconv.Atoi(lid.User))
	if n >= 800000000200000 {
		return peerPN(n-800000000200000, lid.Device)
	}
	pn := mainPN(n - 700000000100000)
	pn.Device = lid.Device
	return pn
}

func (s *side) add(ctx context.Context, pn, lid types.JID) {
	dev := s.c.NewDevice()
	dev.ID, dev.LID = &pn, lid
	dev.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte("d"), AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
	dev.PushName = "Test " + lid.User
	check(dev.Save(ctx))
	s.devs[lid] = dev
	s.order = append(s.order, lid)
}

type envelope struct {
	To   types.JID `json:"to"`
	From types.JID `json:"from"`
	Want string    `json:"want"`
	Raw  []byte    `json:"raw"`
}

func pad(text string) []byte {
	return append(must(proto.Marshal(&waE2E.Message{Conversation: &text})), 1)
}

var msgSeq atomic.Int64

func newID() string { return fmt.Sprintf("3EB0%d%06d", time.Now().UnixNano(), msgSeq.Add(1)) }

func wrap(from, to types.JID, grp *types.JID, want string, children []waBinary.Node, fromPN bool) envelope {
	attrs := waBinary.Attrs{"id": newID(), "t": strconv.FormatInt(time.Now().Unix(), 10), "type": "text", "notify": "Test " + from.User}
	pn := pnOf(from)
	switch {
	case grp != nil:
		attrs["from"], attrs["participant"], attrs["participant_pn"], attrs["addressing_mode"] = *grp, from, pn, "lid"
	case fromPN:
		attrs["from"], attrs["sender_lid"] = pn, from
	default:
		attrs["from"], attrs["sender_pn"] = from, pn
	}
	raw := must(waBinary.Marshal(waBinary.Node{Tag: "message", Attrs: attrs, Content: children}))
	return envelope{To: to, From: from, Want: want, Raw: raw}
}

// dm encrypts one direct message. to is the recipient's LID; asPN stores the
// session under the phone number, as whatsmeow did before the LID migration.
func (s *side) dm(ctx context.Context, from, to types.JID, bundleOf *store.Device, plaintext []byte, asPN bool) waBinary.Node {
	in := s.client(from).DangerousInternals()
	addr := to
	if asPN {
		addr = pnOf(to)
	}
	if bundleOf != nil {
		pre := must(bundleOf.PreKeys.GenOnePreKey(ctx))
		node, _, err := in.EncryptMessageForDevice(ctx, plaintext, addr, makeBundle(bundleOf, pre), nil, nil)
		check(err)
		return *node
	}
	node, _, err := in.EncryptMessageForDevice(ctx, plaintext, addr, nil, nil, nil)
	check(err)
	return *node
}

func text(s string) []byte { return must(proto.Marshal(&waE2E.Message{Conversation: &s})) }

func skdmMessage(grp types.JID, skdm []byte) []byte {
	return must(proto.Marshal(&waE2E.Message{SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{
		GroupID: proto.String(grp.String()), AxolotlSenderKeyDistributionMessage: skdm,
	}}))
}

func skmsg(ct []byte) waBinary.Node {
	return waBinary.Node{Tag: "enc", Attrs: waBinary.Attrs{"v": "2", "type": "skmsg"}, Content: ct}
}

// recv delivers envelopes through the client's normal message handler.
func (s *side) recv(ctx context.Context, envs []envelope) (failed int) {
	got := map[types.JID]*string{}
	for _, env := range envs {
		cli := s.client(env.To)
		slot := got[env.To]
		if slot == nil {
			slot = new(string)
			got[env.To] = slot
			cli.RemoveEventHandlers()
			cli.AddEventHandler(func(evt any) {
				switch evt := evt.(type) {
				case *events.Message:
					if t := evt.Message.GetConversation(); t != "" {
						*slot = t
					}
				case *events.UndecryptableMessage:
					*slot = "undecryptable"
				}
			})
		}
		*slot = "no event"
		node := must(waBinary.Unmarshal(must(waBinary.Unpack(env.Raw))))
		cli.DangerousInternals().HandleEncryptedMessage(ctx, node)
		if *slot != env.Want {
			failed++
			if failed <= 5 {
				fmt.Printf("  FAIL %s -> %s: want %q, got %q\n", env.From, env.To, env.Want, *slot)
			}
		}
	}
	return
}

func isLegacy(contact int) bool { return contact < *legacy }

func seed(ctx context.Context) {
	m, p := open(ctx, *mainURI), open(ctx, *peersURI)
	check(m.c.Upgrade(ctx))
	check(p.c.Upgrade(ctx))
	for i := range logins {
		m.add(ctx, mainPN(i), mainLID(i))
	}
	for i := range *contacts {
		for _, d := range peerDevices {
			p.add(ctx, peerPN(i, d), peerLID(i, d))
		}
	}
	var lids []store.LIDMapping
	for i := range *extra {
		lids = append(lids, store.LIDMapping{LID: jid(900000000000000+i, 0, types.HiddenUserServer), PN: jid(15560000000+i, 0, types.DefaultUserServer)})
	}
	for i := range *contacts {
		lids = append(lids, store.LIDMapping{LID: peerLID(i, 0), PN: peerPN(i, 0)})
	}
	check(m.c.LIDMap.PutManyLIDMappings(ctx, lids))

	failed := 0
	for l := range logins {
		from := mainLID(l)
		dev := m.devs[from]
		for i := range *contacts {
			for _, d := range peerDevices {
				to := peerLID(i, d)
				hello := fmt.Sprintf("hello %d %s", l, to)
				env := wrap(from, to, nil, hello, []waBinary.Node{m.dm(ctx, from, to, p.devs[to], text(hello), isLegacy(i))}, false)
				failed += p.recv(ctx, []envelope{env})
				if isLegacy(i) {
					continue // answering would move the session to the LID
				}
				for r := range 2 {
					reply := fmt.Sprintf("reply %d", r)
					failed += m.recv(ctx, []envelope{wrap(to, from, nil, reply, []waBinary.Node{p.dm(ctx, to, from, nil, text(reply), false)}, false)})
				}
			}
		}
		for g := range *groupsN {
			grp := group(l, g)
			for i := range min(*members, *contacts) {
				if isLegacy(i) {
					continue
				}
				for _, d := range peerDevices {
					sender := peerLID(i, d)
					want := fmt.Sprintf("first in %s", grp)
					skdm, ct := groupEncrypt(ctx, p.devs[sender], grp, pad(want))
					failed += m.recv(ctx, []envelope{wrap(sender, from, &grp, want, []waBinary.Node{p.dm(ctx, sender, from, nil, skdmMessage(grp, skdm), false), skmsg(ct)}, false)})
				}
			}
		}
		for k := range 6 {
			key := store.AppStateSyncKey{Data: random(32), Fingerprint: random(12), Timestamp: time.Now().UnixMilli() + int64(k)}
			check(dev.AppStateKeys.PutAppStateSyncKey(ctx, []byte{0, 0, 0, 0, byte(l), byte(k)}, key))
		}
		for v, name := range []string{"critical_block", "critical_unblock_low", "regular_high", "regular", "regular_low"} {
			check(dev.AppState.PutAppStateVersion(ctx, name, uint64(v+10), [128]byte(random(128))))
			var macs []store.AppStateMutationMAC
			for range 300 {
				macs = append(macs, store.AppStateMutationMAC{IndexMAC: random(32), ValueMAC: random(32)})
			}
			check(dev.AppState.PutAppStateMutationMACs(ctx, name, uint64(v+10), macs))
		}
		var names []store.ContactEntry
		for i := range 1000 {
			names = append(names, store.ContactEntry{JID: jid(15560000000+i, 0, types.DefaultUserServer), FirstName: "F", FullName: fmt.Sprintf("Full %d", i)})
		}
		check(dev.Contacts.PutAllContactNames(ctx, names))
		for i := range *contacts {
			check(dev.ChatSettings.PutArchived(ctx, peerLID(i, 0), i%3 == 0))
			check(dev.MsgSecrets.PutMessageSecret(ctx, group(l, 0), peerLID(i, 0), fmt.Sprintf("MSG%d", i), random(32)))
			check(dev.PrivacyTokens.PutPrivacyTokens(ctx, store.PrivacyToken{User: peerLID(i, 0), Token: random(16), Timestamp: time.Now()}))
		}
		check(dev.ChatSettings.PutWASARootSecretID(ctx, types.NewJID("867051314767696", types.BotServer), "ROOTSECRET"))
		must(dev.PreKeys.GetOrGenPreKeys(ctx, 100))
	}
	report("seed", failed, 0)
}

func random(n int) []byte { b := make([]byte, n); must(rand.Read(b)); return b }

func report(what string, failed, total int) {
	fmt.Printf("%-9s %-28s total=%d failed=%d\n", library, what, total, failed)
	if failed > 0 {
		os.Exit(1)
	}
}

func writeAll(envs []envelope) {
	f := must(os.Create(*file))
	enc := json.NewEncoder(f)
	for _, e := range envs {
		check(enc.Encode(e))
	}
	check(f.Close())
}

func readAll() (envs []envelope) {
	f := must(os.Open(*file))
	sc := bufio.NewScanner(f)
	sc.Buffer(nil, 64<<20)
	for sc.Scan() {
		var e envelope
		check(json.Unmarshal(sc.Bytes(), &e))
		envs = append(envs, e)
	}
	check(sc.Err())
	return
}

// sendPeers has every contact device write to every login and group.
func sendPeers(ctx context.Context) {
	p := open(ctx, *peersURI).load(ctx)
	var envs []envelope
	for n := range *count {
		for l := range logins {
			to := mainLID(l)
			for i := range *contacts {
				if *skipOld && isLegacy(i) {
					continue
				}
				for _, d := range peerDevices {
					from := peerLID(i, d)
					want := fmt.Sprintf("dm %d %s %s", n, from, newID())
					envs = append(envs, wrap(from, to, nil, want, []waBinary.Node{p.dm(ctx, from, to, nil, text(want), false)}, isLegacy(i)))
				}
			}
			for g := range *groupsN {
				grp := group(l, g)
				for i := range min(*members, *contacts) {
					if isLegacy(i) {
						continue
					}
					from := peerLID(i, peerDevices[0])
					want := fmt.Sprintf("group %d %s %s", n, from, newID())
					_, ct := groupEncrypt(ctx, p.devs[from], grp, pad(want))
					envs = append(envs, wrap(from, to, &grp, want, []waBinary.Node{skmsg(ct)}, false))
				}
			}
		}
	}
	writeAll(envs)
}

// sendMain has every login write to every contact device and group.
func sendMain(ctx context.Context) {
	m := open(ctx, *mainURI).load(ctx)
	var envs []envelope
	for n := range *count {
		for l := range logins {
			from := mainLID(l)
			for i := range *contacts {
				for _, d := range peerDevices {
					to := peerLID(i, d)
					if isLegacy(i) { // the send path does this when the LID is known
						m.client(from).DangerousInternals().MigrateSessionStore(ctx, pnOf(to), to)
					}
					want := fmt.Sprintf("dm %d %s", n, newID())
					envs = append(envs, wrap(from, to, nil, want, []waBinary.Node{m.dm(ctx, from, to, nil, text(want), false)}, false))
				}
			}
			for g := range *groupsN {
				grp := group(l, g)
				want := fmt.Sprintf("group %d %s", n, newID())
				skdm, ct := groupEncrypt(ctx, m.devs[from], grp, pad(want))
				for i := range min(*members, *contacts) {
					to := peerLID(i, peerDevices[1])
					envs = append(envs, wrap(from, to, &grp, want, []waBinary.Node{m.dm(ctx, from, to, nil, skdmMessage(grp, skdm), false), skmsg(ct)}, false))
				}
			}
		}
	}
	writeAll(envs)
}

func recvCmd(ctx context.Context, uri, what string) {
	envs := readAll()
	report(what, open(ctx, uri).load(ctx).recv(ctx, envs), len(envs))
}

// upgrade runs the library's schema upgrade, after ours if prepare is set.
func upgrade(ctx context.Context, prepare bool) {
	s := open(ctx, *mainURI)
	if prepare {
		check(hypermeowdb.Prepare(ctx, s.db))
	}
	err := s.c.Upgrade(ctx)
	var version int
	check(s.db.QueryRow(ctx, "SELECT version FROM whatsmeow_version").Scan(&version))
	fmt.Printf("%-9s upgrade prepare=%-5t version=%d err=%v\n", library, prepare, version, err)
}

// forget deletes everything stored for one contact, as after an identity change.
func forget(ctx context.Context) {
	m := open(ctx, *mainURI).load(ctx)
	for l := range logins {
		dev, user := m.devs[mainLID(l)], peerLID(*contacts-1, 0).SignalAddressUser()
		addr := peerLID(*contacts-1, peerDevices[0]).SignalAddress().String()
		if !must(dev.Sessions.HasSession(ctx, addr)) {
			panic("no session to forget")
		}
		check(dev.Sessions.DeleteAllSessions(ctx, user))
		check(dev.Identities.DeleteAllIdentities(ctx, user))
	}
	// Reopen, so that nothing comes from a cache.
	m = open(ctx, *mainURI).load(ctx)
	failed := 0
	for l := range logins {
		for _, d := range peerDevices {
			addr := peerLID(*contacts-1, d).SignalAddress().String()
			if must(m.devs[mainLID(l)].Sessions.HasSession(ctx, addr)) || !must(m.devs[mainLID(l)].Identities.IsTrustedIdentity(ctx, addr, [32]byte{1})) {
				failed++
			}
		}
	}
	report("forgotten", failed, logins*len(peerDevices))
}

func rollback(ctx context.Context) {
	db := openDB(*mainURI, nil)
	check(db.DoTxn(ctx, nil, func(ctx context.Context) error {
		_, err := db.Exec(ctx, hypermeowdb.Rollback)
		return err
	}))
	fmt.Println("rolled back")
}

func cpu() time.Duration {
	var ru syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &ru))
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func measure(name string, q *queryCounter, n int, fn func(i int)) {
	times := make([]time.Duration, n)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	c0, q0 := cpu(), q.n.Load()
	for i := range n {
		start := time.Now()
		fn(i)
		times[i] = time.Since(start)
	}
	c1, q1 := cpu(), q.n.Load()
	first := times[0]
	runtime.ReadMemStats(&after)
	slices.Sort(times)
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	fmt.Printf("%s,%s,%d,%.2f,%.2f,%.2f,%.2f,%.1f,%.0f\n", library, name, n, ms(first), ms(times[n/2]), ms(times[n*95/100]),
		ms(c1-c0)/float64(n), float64(q1-q0)/float64(n), float64(after.TotalAlloc-before.TotalAlloc)/float64(n)/1024)
}

// perf prints: library,case,n,first ms,median ms,p95 ms,cpu ms/op,queries/op,KiB allocated/op.
// It stops short of the network: sends end at the missing socket.
func perf(ctx context.Context) {
	envs := readAll()
	start := time.Now()
	m := open(ctx, *mainURI)
	check(m.c.LIDMap.FillCache(ctx))
	m.load(ctx)
	for _, lid := range m.order {
		m.client(lid)
	}
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	fmt.Printf("%s,startup,1,%.2f,,,,%d,\n%s,idle-heap-KiB,1,%d,,,,,\n", library, float64(time.Since(start).Microseconds())/1000, m.q.n.Load(), library, mem.HeapAlloc/1024)

	from := mainLID(0)
	cli := m.client(from)
	devices := reflect.ValueOf(cli).Elem().FieldByName("userDevicesCache")
	devices = reflect.NewAt(devices.Type(), unsafe.Pointer(devices.UnsafeAddr())).Elem()
	if devices.IsNil() {
		devices.Set(reflect.MakeMap(devices.Type()))
	}
	var everyone []types.JID
	for i := range *contacts {
		entry := reflect.New(devices.Type().Elem()).Elem()
		field := entry.FieldByName("devices")
		reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Set(reflect.ValueOf([]types.JID{peerLID(i, 0), peerLID(i, 7)}))
		devices.SetMapIndex(reflect.ValueOf(peerLID(i, 0)), entry)
		if !isLegacy(i) {
			everyone = append(everyone, peerLID(i, 0))
		}
	}
	send := reflect.ValueOf(cli.DangerousInternals()).MethodByName("SendGroup")
	msg := &waE2E.Message{Conversation: proto.String("benchmark message of an ordinary length, nothing special")}
	for _, size := range []int{1, 8, 32, 128, 256} {
		if size > len(everyone) {
			break
		}
		measure(fmt.Sprintf("group-send-%d", size), m.q, *count, func(int) {
			out := send.Call([]reflect.Value{
				reflect.ValueOf(ctx), reflect.ValueOf(from), reflect.ValueOf(group(0, 0)), reflect.ValueOf(everyone[:size]),
				reflect.ValueOf(newID()), reflect.ValueOf(msg), reflect.ValueOf(&whatsmeow.MessageDebugTimings{}), reflect.Zero(send.Type().In(7)),
			})
			if err, _ := out[2].Interface().(error); !errors.Is(err, whatsmeow.ErrNotConnected) {
				panic(err)
			}
		})
	}
	var dms, grps []envelope
	for _, e := range envs {
		if strings.HasPrefix(e.Want, "dm") {
			dms = append(dms, e)
		} else {
			grps = append(grps, e)
		}
	}
	failed := 0
	measure("dm-receive", m.q, len(dms), func(i int) { failed += m.recv(ctx, dms[i:i+1]) })
	measure("group-receive", m.q, len(grps), func(i int) { failed += m.recv(ctx, grps[i:i+1]) })
	runtime.GC()
	runtime.ReadMemStats(&mem)
	fmt.Printf("%s,final-heap-KiB,1,%d,,,,,\n", library, mem.HeapAlloc/1024)
	if failed > 0 {
		fmt.Println("FAILED", failed)
		os.Exit(1)
	}
}

func main() {
	cmd := os.Args[1]
	check(flag.CommandLine.Parse(os.Args[2:]))
	ctx := zerolog.Nop().WithContext(context.Background())
	switch cmd {
	case "seed":
		seed(ctx)
	case "send-peers":
		sendPeers(ctx)
	case "send-main":
		sendMain(ctx)
	case "recv-main":
		recvCmd(ctx, *mainURI, "receives as the user")
	case "recv-peers":
		recvCmd(ctx, *peersURI, "receives as the contacts")
	case "upgrade":
		upgrade(ctx, false)
	case "prepare-upgrade":
		upgrade(ctx, true)
	case "forget":
		forget(ctx)
	case "rollback":
		rollback(ctx)
	case "perf":
		perf(ctx)
	default:
		panic("unknown command " + cmd)
	}
}
