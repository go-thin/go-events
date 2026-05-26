# go-events

In-process pub/sub event bus for the [go-thin](https://github.com/go-thin) framework.

## Install

```bash
go get github.com/go-thin/go-events
```

## Usage

### Define events

Implement the `Event` interface with just one method:

```go
type UserCreated struct{ ID string }

func (e UserCreated) Topic() string { return "auth.user.created" }
```

Use value receivers. Events should be immutable data carriers.

### Create a bus and subscribe

```go
bus := goevents.New()

// subscribe to a specific topic
bus.Subscribe("auth.user.created", func(env goevents.Envelope) error {
    e := env.Event.(UserCreated)
    fmt.Println("send welcome email to", e.ID)
    return nil
})

// subscribe to every event (e.g. for auditing)
bus.SubscribeAll(func(env goevents.Envelope) error {
    fmt.Printf("audit: %s id=%s\n", env.Event.Topic(), env.ID)
    return nil
})
```

### Publish

```go
errs := bus.Publish(UserCreated{ID: "u-123"})
```

`Publish` calls all matching handlers synchronously and returns every error — it never stops on the first failure. A handler that panics is recovered and its panic becomes an error.

### Unsubscribe

```go
sub := bus.Subscribe("auth.user.created", handler)
sub.Unsubscribe()
```

## API

```go
type Event interface {
    Topic() string
}

type Envelope struct {
    ID          string    // unique per Publish call (UUID)
    PublishedAt time.Time // stamped by the bus
    Event       Event
}

type Bus interface {
    Publish(Event) []error
    Subscribe(topic string, handler func(Envelope) error) Subscription
    SubscribeAll(handler func(Envelope) error) Subscription
}

type Subscription interface {
    Unsubscribe()
}

func New() Bus
```

## Design notes

- **Sync dispatch** — handlers run in the goroutine that calls `Publish`.
- **All errors collected** — `Publish` never short-circuits; every handler runs.
- **Panic safe** — a panicking handler becomes an error, other handlers are unaffected.
- **Interface-based** — pass `Bus` as a dependency; use a nil-noop stub in tests that don't care about events.
