// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package main

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"

	"github.com/go-redis/redis/v8"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/internal/testwait"
)

// unansweredConn is a connection whose reads return once let go, not as it is
// closed, and which is closed once: again, it says so as a socket does.
type unansweredConn struct {
	net.Conn
	closed chan struct{}
	letGo  chan struct{}
	once   sync.Once
}

func (conn *unansweredConn) Write(raw []byte) (int, error) { return len(raw), nil }

func (conn *unansweredConn) Read([]byte) (int, error) {
	<-conn.letGo
	return 0, net.ErrClosed
}

func (conn *unansweredConn) Close() error {
	err := error(&net.OpError{Op: "close", Net: "tcp", Err: net.ErrClosed})
	conn.once.Do(func() { err = nil; close(conn.closed) })
	return err
}

// A stop that finds a command's context just ended closes a connection the
// Redis client closed itself. It is a stop that went well; a close that failed
// is still said, with its step.
func TestAStopClosesAClientWhoseConnectionIsClosedAlready(t *testing.T) {
	near, far := net.Pipe()
	t.Cleanup(func() { _, _ = near.Close(), far.Close() })
	conn := &unansweredConn{Conn: near, closed: make(chan struct{}), letGo: make(chan struct{})}
	client := redis.NewClient(&redis.Options{MaxRetries: -1, ReadTimeout: -1, WriteTimeout: -1,
		Dialer: func(context.Context, string, string) (net.Conn, error) { return conn, nil }})
	ctx, cancel := context.WithCancel(testwait.Context(t))
	answered := make(chan error, 1)
	go func() { answered <- client.Ping(ctx).Err() }()
	testwait.Until(t, "the command holds the connection", func() bool { return client.PoolStats().TotalConns == 1 })
	cancel()
	select {
	case <-conn.closed:
	case <-testwait.Expired(t):
		t.Fatal("the client did not close the connection of the command whose context ended")
	}
	err := client.Close()
	close(conn.letGo)
	<-answered
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Close() error = %v, want the connection said closed already", err)
	}
	if err := closeStep("close control", err); err != nil {
		t.Errorf("the step says %v, want nothing", err)
	}
	failed := errors.New("no route to host")
	if err := closeStep("close control", failed); !errors.Is(err, failed) || err.Error() != "close control: no route to host" {
		t.Errorf("the step says %v, want the failure and the step", err)
	}
}
