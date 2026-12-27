// Package story is what every program here lives through, and how it is checked. The library brings the calls.
package story

import (
	"context"
	"fmt"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

const Partitions, First, Each, More = 6, 5000, 500, 100

type Header struct {
	Key   string
	Value []byte
}

// Record is what the record with this number consists of.
func Record(n int) (key, value []byte, header Header) {
	return fmt.Appendf(nil, "key-%d", n%97), fmt.Appendf(nil, "value %d", n), Header{"number", fmt.Append(nil, n)}
}

type Story struct {
	Address, Topic, Group string
	Written               int
}

// Begin says the name of the library. After it comes one line for each step as it begins, and the last one is "passed".
func Begin(name, module string) *Story {
	build, _ := debug.ReadBuildInfo()
	for _, d := range build.Deps {
		if d.Path == module {
			fmt.Println(name, strings.TrimPrefix(d.Version, "v"), "Go")
		}
	}
	return &Story{Address: os.Args[1], Topic: "clients." + name, Group: "clients." + name + ".readers"}
}

func (s *Story) Step(name string) { fmt.Println(name) }

func (s *Story) Next(count int) (numbers []int) {
	for range count {
		numbers = append(numbers, s.Written)
		s.Written++
	}
	return numbers
}

func (s *Story) All() []int { return (&Story{}).Next(s.Written) }

// Moment is a time that no record has: everything before it is older, everything after it is younger.
func Moment() time.Time {
	time.Sleep(50 * time.Millisecond)
	defer time.Sleep(50 * time.Millisecond)
	return time.Now()
}

// Gone waits until a deleted topic is not shown any more: Kafka takes a moment for it.
func Gone(there func() bool) {
	for end := time.Now().Add(10 * time.Second); there(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			Fail("the topic is still there")
		}
	}
}

func Check(err error) {
	if err != nil {
		Fail("%v", err)
	}
}

func Fail(format string, values ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", values...)
	os.Exit(1)
}

// Seen is what a group has read. Each member gets the records of a key in their order, and none twice. A second member may get one again: a partition that
// moves to it begins where the group has confirmed.
type Seen struct {
	context.Context // Ends a second after the last record, for what should not come any more.
	stop            context.CancelFunc
	lock            sync.Mutex
	all, left       map[int]bool
	last            map[string]int // The last number, for each member and key.
	members         map[int]bool
	wanted          int
}

func (s *Seen) Add(member int, key, value []byte, headers ...Header) {
	n := -1
	fmt.Sscanf(string(value), "value %d", &n)
	k, v, h := Record(n)
	if string(key) != string(k) || string(value) != string(v) || len(headers) != 1 || headers[0].Key != h.Key || string(headers[0].Value) != string(h.Value) {
		Fail("record %d came back as %s %s %v", n, key, value, headers)
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	place := fmt.Sprint(member, " ", string(key))
	if last, some := s.last[place]; !s.all[n] || some && last >= n {
		Fail("record %d of %s came to member %d after %d", n, key, member, last)
	}
	waited := len(s.left) > 0
	delete(s.left, n)
	s.last[place], s.members[member] = n, true
	if waited && len(s.left) == 0 {
		time.AfterFunc(time.Second, s.stop)
	}
	if len(s.members) < s.wanted { // Slow, so that the first one does not read everything before the others are there.
		s.lock.Unlock()
		time.Sleep(10 * time.Millisecond)
		s.lock.Lock()
	}
}

// Read lets so many members read at the same time, until everything is there.
func Read(numbers []int, members int, member func(seen *Seen, number int)) {
	s := &Seen{all: map[int]bool{}, left: map[int]bool{}, last: map[string]int{}, members: map[int]bool{}, wanted: members}
	s.Context, s.stop = context.WithTimeout(context.Background(), 40*time.Second)
	for _, n := range numbers {
		s.all[n], s.left[n] = true, true
	}
	var all sync.WaitGroup
	for number := range members {
		all.Go(func() { member(s, number) })
	}
	all.Wait()
	if len(s.left) > 0 || len(s.members) != members {
		Fail("%d records are missing, and %d of %d members have read something", len(s.left), len(s.members), members)
	}
}
