/*
   Copyright (C) 2026  X140J

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU Affero General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU Affero General Public License for more details.

   You should have received a copy of the GNU Affero General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.
*/

package JettyNat

import (
	"context"
	"errors"
	"testing"
)

func TestConnQueueEnqueueVerdict(t *testing.T) {
	q := New(func(ctx context.Context, p Payload) (Verdict, error) {
		if p.ID == "allow" {
			return Verdict{Allow: true, Write: true}, nil
		}
		return Verdict{Allow: false}, nil
	}, Options{})
	q.Start()
	defer q.Close()

	v, err := q.Enqueue(context.Background(), Payload{ID: "allow"})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if !v.Allow || !v.Write {
		t.Fatalf("expected allow+write verdict, got %+v", v)
	}

	v, err = q.Enqueue(context.Background(), Payload{ID: "deny"})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if v.Allow {
		t.Fatalf("expected deny verdict, got %+v", v)
	}

	s := q.Stats()
	if s.Passed != 1 || s.Rejected != 1 {
		t.Fatalf("stats mismatch: %+v", s)
	}
}

func TestConnQueueBlockByID(t *testing.T) {
	q := New(func(ctx context.Context, p Payload) (Verdict, error) {
		return Verdict{Allow: true}, nil
	}, Options{})
	q.Start()
	defer q.Close()

	if n := q.Block("blocked-id"); n != 0 {
		t.Fatalf("block should find 0 victims, got %d", n)
	}
	if _, err := q.Enqueue(context.Background(), Payload{ID: "blocked-id"}); !errors.Is(err, ErrBlocked) {
		t.Fatalf("expected ErrBlocked, got %v", err)
	}
	q.Unblock("blocked-id")
	if _, err := q.Enqueue(context.Background(), Payload{ID: "blocked-id"}); err != nil {
		t.Fatalf("expected success after unblock, got %v", err)
	}
}

func TestConnQueueJudgeError(t *testing.T) {
	boom := errors.New("judge boom")
	q := New(func(ctx context.Context, p Payload) (Verdict, error) {
		return Verdict{}, boom
	}, Options{})
	q.Start()
	defer q.Close()

	if _, err := q.Enqueue(context.Background(), Payload{ID: "x"}); !errors.Is(err, boom) {
		t.Fatalf("expected judge err, got %v", err)
	}
	if got := q.Stats().JudgeErr; got != 1 {
		t.Fatalf("expected JudgeErr=1, got %d", got)
	}
}
