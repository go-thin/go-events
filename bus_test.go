package goevents

import (
	"errors"
	"testing"
)

func TestNew(t *testing.T) {
	if New() == nil {
		t.Fatal("New() returned nil")
	}
}

func TestPublish_NoSubscribers(t *testing.T) {
	bus := New()
	errs := bus.Publish(userCreated{id: "1"})
	if errs == nil {
		t.Error("Publish() returned nil, want empty slice")
	}
	if len(errs) != 0 {
		t.Errorf("Publish() with no subscribers returned %d errors, want 0", len(errs))
	}
}

func TestSubscribe_CalledForMatchingTopic(t *testing.T) {
	bus := New()
	called := 0
	bus.Subscribe("user.created", func(env Envelope) error {
		called++
		return nil
	})

	bus.Publish(userCreated{id: "1"})

	if called != 1 {
		t.Errorf("handler called %d times, want 1", called)
	}
}

func TestSubscribe_NotCalledForOtherTopic(t *testing.T) {
	bus := New()
	called := 0
	bus.Subscribe("user.created", func(env Envelope) error {
		called++
		return nil
	})

	bus.Publish(orderPlaced{orderID: "9"})

	if called != 0 {
		t.Errorf("handler called %d times, want 0", called)
	}
}

func TestSubscribe_MultipleHandlersSameTopic(t *testing.T) {
	bus := New()
	calledA, calledB := 0, 0
	bus.Subscribe("user.created", func(env Envelope) error {
		calledA++
		return nil
	})
	bus.Subscribe("user.created", func(env Envelope) error {
		calledB++
		return nil
	})

	bus.Publish(userCreated{id: "1"})

	if calledA != 1 {
		t.Errorf("first handler called %d times, want 1", calledA)
	}
	if calledB != 1 {
		t.Errorf("second handler called %d times, want 1", calledB)
	}
}

func TestSubscribe_HandlerErrorReturned(t *testing.T) {
	bus := New()
	want := errors.New("smtp down")
	bus.Subscribe("user.created", func(env Envelope) error { return want })

	errs := bus.Publish(userCreated{id: "1"})

	if len(errs) != 1 {
		t.Fatalf("Publish() returned %d errors, want 1", len(errs))
	}
	if errs[0] != want {
		t.Errorf("error = %v, want %v", errs[0], want)
	}
}

func TestPublish_EnvelopeIDIsSet(t *testing.T) {
	bus := New()
	var got Envelope
	bus.Subscribe("user.created", func(env Envelope) error {
		got = env
		return nil
	})

	bus.Publish(userCreated{id: "1"})

	if got.ID == "" {
		t.Error("Envelope.ID is empty, want a non-empty ID")
	}
}

func TestPublish_EnvelopeIDIsUniquePerPublish(t *testing.T) {
	bus := New()
	var ids []string
	bus.Subscribe("user.created", func(env Envelope) error {
		ids = append(ids, env.ID)
		return nil
	})

	bus.Publish(userCreated{id: "1"})
	bus.Publish(userCreated{id: "2"})

	if len(ids) != 2 {
		t.Fatalf("handler called %d times, want 2", len(ids))
	}
	if ids[0] == ids[1] {
		t.Errorf("both Publishes got the same ID %q, want unique IDs", ids[0])
	}
}

func TestPublish_EnvelopePublishedAtIsSet(t *testing.T) {
	bus := New()
	var got Envelope
	bus.Subscribe("user.created", func(env Envelope) error {
		got = env
		return nil
	})

	bus.Publish(userCreated{id: "1"})

	if got.PublishedAt.IsZero() {
		t.Error("Envelope.PublishedAt is zero, want a timestamp")
	}
}

func TestSubscribe_ReturnsSubscription(t *testing.T) {
	bus := New()
	sub := bus.Subscribe("user.created", func(env Envelope) error { return nil })

	if sub == nil {
		t.Error("Subscribe() returned nil, want a Subscription")
	}
}

func TestUnsubscribe_HandlerNoLongerCalled(t *testing.T) {
	bus := New()
	called := 0
	sub := bus.Subscribe("user.created", func(env Envelope) error {
		called++
		return nil
	})

	sub.Unsubscribe()
	bus.Publish(userCreated{id: "1"})

	if called != 0 {
		t.Errorf("handler called %d times after Unsubscribe, want 0", called)
	}
}

func TestUnsubscribe_OnlyRemovesTargetHandler(t *testing.T) {
	bus := New()
	calledA, calledB := 0, 0
	sub := bus.Subscribe("user.created", func(env Envelope) error {
		calledA++
		return nil
	})
	bus.Subscribe("user.created", func(env Envelope) error {
		calledB++
		return nil
	})

	sub.Unsubscribe()
	bus.Publish(userCreated{id: "1"})

	if calledA != 0 {
		t.Errorf("unsubscribed handler called %d times, want 0", calledA)
	}
	if calledB != 1 {
		t.Errorf("remaining handler called %d times, want 1", calledB)
	}
}
func TestSubscribeAll_CalledForEveryTopic(t *testing.T) {
	bus := New()
	var received []string
	bus.SubscribeAll(func(env Envelope) error {
		received = append(received, env.Event.Topic())
		return nil
	})

	bus.Publish(userCreated{id: "1"})
	bus.Publish(orderPlaced{orderID: "9"})

	if len(received) != 2 {
		t.Fatalf("SubscribeAll handler called %d times, want 2", len(received))
	}
	if received[0] != "user.created" || received[1] != "order.placed" {
		t.Errorf("received topics %v, want [user.created order.placed]", received)
	}
}

func TestSubscribeAll_ReturnsSubscription(t *testing.T) {
	bus := New()
	sub := bus.SubscribeAll(func(env Envelope) error { return nil })

	if sub == nil {
		t.Error("SubscribeAll() returned nil, want a Subscription")
	}
}

func TestSubscribeAll_UnsubscribeStopsHandler(t *testing.T) {
	bus := New()
	called := 0
	sub := bus.SubscribeAll(func(env Envelope) error {
		called++
		return nil
	})

	sub.Unsubscribe()
	bus.Publish(userCreated{id: "1"})

	if called != 0 {
		t.Errorf("SubscribeAll handler called %d times after Unsubscribe, want 0", called)
	}
}

func TestPublish_HandlerPanicBecomesError(t *testing.T) {
	bus := New()
	bus.Subscribe("user.created", func(env Envelope) error {
		panic("something went wrong")
	})

	errs := bus.Publish(userCreated{id: "1"})

	if len(errs) != 1 {
		t.Fatalf("Publish() returned %d errors, want 1", len(errs))
	}
}

func TestPublish_PanicDoesNotStopOtherHandlers(t *testing.T) {
	bus := New()
	called := 0

	bus.Subscribe("user.created", func(env Envelope) error {
		panic("boom")
	})
	bus.Subscribe("user.created", func(env Envelope) error {
		called++
		return nil
	})

	bus.Publish(userCreated{id: "1"})

	if called != 1 {
		t.Errorf("second handler called %d times, want 1", called)
	}
}

// --- test event types ---

type userCreated struct{ id string }

func (e userCreated) Topic() string { return "user.created" }

func (e orderPlaced) Topic() string { return "order.placed" }

type orderPlaced struct{ orderID string }
