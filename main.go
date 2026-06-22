package main

import (
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type promise struct {
	msg string
	ch  chan struct{}
}

type queue struct {
	mu      sync.Mutex
	msgs    []string
	waiters []*promise
}

var queues sync.Map

func getQueue(name string) *queue {
	if q, ok := queues.Load(name); ok {
		return q.(*queue)
	}

	q, _ := queues.LoadOrStore(name, &queue{})
	return q.(*queue)
}

func handleQueue(w http.ResponseWriter, r *http.Request) {
	name := strings.Trim(r.URL.Path, "/")
	if name == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	q := getQueue(name)

	switch r.Method {
	case http.MethodPut:
		msg := r.URL.Query().Get("v")
		if msg == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		q.mu.Lock()

		if len(q.waiters) > 0 {
			p := q.waiters[0]
			q.waiters[0] = nil
			q.waiters = q.waiters[1:]

			p.msg = msg
			close(p.ch)
		} else {
			q.msgs = append(q.msgs, msg)
		}

		q.mu.Unlock()
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		var timeout time.Duration

		if s := r.URL.Query().Get("timeout"); s != "" {
			seconds, err := strconv.Atoi(s)
			if err != nil || seconds < 0 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}

			timeout = time.Duration(seconds) * time.Second
		}

		q.mu.Lock()

		if len(q.msgs) > 0 {
			msg := q.msgs[0]
			q.msgs[0] = ""
			q.msgs = q.msgs[1:]

			q.mu.Unlock()

			_, _ = w.Write([]byte(msg))
			return
		}

		if timeout == 0 {
			q.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
			return
		}

		p := &promise{
			ch: make(chan struct{}),
		}

		q.waiters = append(q.waiters, p)
		q.mu.Unlock()

		timer := time.NewTimer(timeout)
		defer timer.Stop()

		select {
		case <-p.ch:
			_, _ = w.Write([]byte(p.msg))
			return

		case <-timer.C:
		case <-r.Context().Done():
		}

		q.mu.Lock()

		select {
		case <-p.ch:
			q.mu.Unlock()
			_, _ = w.Write([]byte(p.msg))
			return

		default:
			for i, waiter := range q.waiters {
				if waiter == p {
					copy(q.waiters[i:], q.waiters[i+1:])
					q.waiters[len(q.waiters)-1] = nil
					q.waiters = q.waiters[:len(q.waiters)-1]
					break
				}
			}

			q.mu.Unlock()
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

func main() {
	port := "8080"

	if len(os.Args) > 1 {
		port = os.Args[1]
	}

	log.Fatal(http.ListenAndServe(":"+port, http.HandlerFunc(handleQueue)))
}
