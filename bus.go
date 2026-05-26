package goevents

import (
	"fmt"
	"time"

	"github.com/google/uuid"
)

type Event interface {
	Topic() string
}

type Envelope struct {
	Event       Event
	ID          string
	PublishedAt time.Time
}

type Bus interface {
	Publish(Event) []error
	Subscribe(topic string, handler func(Envelope) error) Subscription
	SubscribeAll(handler func(Envelope) error) Subscription
}

type bus struct {
	handlers    map[string]map[int]func(Envelope) error
	allHandlers map[int]func(Envelope) error
	nextID      int
}

type Subscription interface {
	Unsubscribe()
}

type subscription struct {
	bus   *bus
	topic string
	id    int
}

func (s *subscription) Unsubscribe() {
	if s.topic == "*" {
		delete(s.bus.allHandlers, s.id)
	} else {
		delete(s.bus.handlers[s.topic], s.id)
	}
}

func (b *bus) Publish(e Event) []error {
	env := Envelope{
		Event:       e,
		ID:          uuid.New().String(),
		PublishedAt: time.Now(),
	}
	var errs []error
	for _, handler := range b.handlers[e.Topic()] {
		if err := safeCall(handler, env); err != nil {
			errs = append(errs, err)
		}
	}
	for _, handler := range b.allHandlers {
		if err := safeCall(handler, env); err != nil {
			errs = append(errs, err)
		}
	}
	if errs == nil {
		return []error{}
	}
	return errs
}

func (b *bus) Subscribe(topic string, handler func(Envelope) error) Subscription {
	b.nextID++
	if b.handlers[topic] == nil {
		b.handlers[topic] = make(map[int]func(Envelope) error)
	}
	b.handlers[topic][b.nextID] = handler
	return &subscription{bus: b, topic: topic, id: b.nextID}
}

func (b *bus) SubscribeAll(handler func(Envelope) error) Subscription {
	b.nextID++
	b.allHandlers[b.nextID] = handler
	return &subscription{bus: b, topic: "*", id: b.nextID}
}

func New() Bus {
	return &bus{
		handlers:    make(map[string]map[int]func(Envelope) error),
		allHandlers: make(map[int]func(Envelope) error),
	}
}

func safeCall(handler func(Envelope) error, env Envelope) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panicked: %v", r)
		}
	}()
	return handler(env)
}
