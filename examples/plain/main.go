// Command plain runs an order through payment, a wait and delivery. Kill it at
// any point and start it again: it goes on where it was.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/syedshariq-a/durable"
	"github.com/syedshariq-a/durable/store/sqlite"
)

type order struct {
	Item  string
	Grace time.Duration // how long the customer can still cancel
}

func fulfil(ctx durable.Context, o order) (string, error) {
	payment, err := durable.Step(ctx, "charge", func(ctx context.Context) (string, error) {
		// A payment provider that gets this key charges once, however often the
		// step runs.
		fmt.Println("charging, with idempotency key", durable.IdempotencyKey(ctx))
		return "payment-1", nil
	})
	if err != nil {
		return "", err
	}

	// durable.Cancel stops the run here.
	if err := durable.Sleep(ctx, o.Grace); err != nil {
		return "", err
	}

	label := durable.Go(ctx, "print label", func(context.Context) (string, error) {
		fmt.Println("printing the label")
		return "label-1", nil
	})
	mail := durable.Go(ctx, "send mail", func(context.Context) (string, error) {
		fmt.Println("sending a mail")
		return "sent", nil
	})
	if _, err := mail.Wait(ctx); err != nil {
		return "", err
	}
	l, err := label.Wait(ctx)
	return fmt.Sprintf("%s shipped with %s, paid with %s", o.Item, l, payment), err
}

func main() {
	db := flag.String("db", "plain.db", "database file")
	grace := flag.Duration("grace", 5*time.Second, "how long to wait before shipping")
	flag.Parse()
	if err := run(context.Background(), *db, *grace); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, db string, grace time.Duration) error {
	store, err := sqlite.Open(ctx, db)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	// The lease is short so that a restart after a kill does not take long.
	engine := durable.New(store, durable.WithLease(2*time.Second))
	durable.Register(engine, "fulfil", fulfil)
	if err := durable.Start(ctx, engine, "fulfil", "order-42", order{Item: "kettle", Grace: grace}); err != nil {
		return err
	}

	wctx, stop := context.WithCancel(ctx)
	worked := make(chan error, 1)
	go func() { worked <- engine.Work(wctx) }()
	out, err := durable.Result[string](ctx, engine, "order-42")
	stop()
	if err := errors.Join(err, <-worked); err != nil {
		return err
	}
	fmt.Println(out)
	return nil
}
