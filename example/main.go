package main

import (
	"fmt"

	goevents "github.com/go-thin/go-events"
)

// --- event types ---

type UserCreated struct{ ID string }

func (e UserCreated) Topic() string { return "auth.user.created" }

type OrderPlaced struct {
	OrderID string
	UserID  string
}

func (e OrderPlaced) Topic() string { return "order.placed" }

func main() {
	bus := goevents.New()

	// go-audit: listens to every event
	bus.SubscribeAll(func(env goevents.Envelope) error {
		fmt.Printf("[audit]  id=%s topic=%s at=%s\n",
			env.ID, env.Event.Topic(), env.PublishedAt.Format("15:04:05.000"))
		return nil
	})

	// go-notify: sends welcome email on user created
	bus.Subscribe("auth.user.created", func(env goevents.Envelope) error {
		e := env.Event.(UserCreated)
		fmt.Printf("[notify] welcome email → user %s\n", e.ID)
		return nil
	})

	// go-notify: sends order confirmation
	bus.Subscribe("order.placed", func(env goevents.Envelope) error {
		e := env.Event.(OrderPlaced)
		fmt.Printf("[notify] order confirmation → user %s, order %s\n", e.UserID, e.OrderID)
		return nil
	})

	// a buggy handler that panics — bus recovers and continues
	bus.Subscribe("order.placed", func(env goevents.Envelope) error {
		panic("payment service is down")
	})

	// --- publish events ---

	fmt.Println("=== UserCreated ===")
	bus.Publish(UserCreated{ID: "u-123"})

	fmt.Println("\n=== OrderPlaced ===")
	errs := bus.Publish(OrderPlaced{OrderID: "o-456", UserID: "u-123"})
	if len(errs) > 0 {
		fmt.Printf("[bus]    %d handler error(s):\n", len(errs))
		for _, err := range errs {
			fmt.Printf("         - %s\n", err)
		}
	}

	// --- unsubscribe demo ---

	fmt.Println("\n=== Unsubscribe notify, then publish ===")
	sub := bus.Subscribe("auth.user.created", func(env goevents.Envelope) error {
		fmt.Println("[notify] this should not print after unsubscribe")
		return nil
	})
	sub.Unsubscribe()
	bus.Publish(UserCreated{ID: "u-789"})
}
