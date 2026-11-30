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
