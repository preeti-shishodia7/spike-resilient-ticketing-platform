// Package orders is the order pipeline: the checkout command, the order and payment
// state machines in PostgreSQL, the read model, and the two worker groups.
package orders

import (
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Kafka topics.
const (
	CheckoutTopic = "checkout.commands"
	PaymentTopic  = "payment.events" // PSP results (verified webhooks, deadline expiries), key = order id
	CheckoutDLQ   = "checkout.dlq"
	PaymentDLQ    = "payment.dlq"
)

// Topics maps every topic to its partition count, for client setup.
func Topics(partitions int32) map[string]int32 {
	return map[string]int32{CheckoutTopic: partitions, PaymentTopic: partitions, CheckoutDLQ: 1, PaymentDLQ: 1}
}

// Order states.
const (
	Pending   = "PENDING"
	Confirmed = "CONFIRMED"
	Failed    = "FAILED"
)

// Payment states (orders.payment_state).
const (
	PayStarted        = "STARTED"
	PayActionRequired = "ACTION_REQUIRED"
	PayUnknown        = "UNKNOWN" // the PSP call timed out; the hold is kept until the PSP answers
)

// Payment results on payment.events.
const (
	Authorised = "AUTHORISED"
	Declined   = "DECLINED"
	Expired    = "EXPIRED"
	// NoPaymentResult: a status query found no payment for the key (nothing was charged).
	NoPaymentResult = "NO_PAYMENT"
)

// CustomerAction lists the payment methods that need the customer at a bank page; the
// worker parks them as ACTION_REQUIRED and the result arrives later as a webhook.
var CustomerAction = map[string]bool{"card_otp": true, "upi": true}

// ValidMethod reports whether m is a known payment method.
func ValidMethod(m string) bool { return m == "card" || CustomerAction[m] }

// CheckoutCmd is the record on checkout.commands.
type CheckoutCmd struct {
	OrderID string `json:"order_id"`
	HoldID  string `json:"hold_id"`
	UserID  string `json:"user_id"`
	ItemID  string `json:"item_id"`
	Qty     int    `json:"qty"`
	Method  string `json:"method,omitempty"` // card (default) | card_otp | upi
}

// Validate rejects a command that can never become an order.
func (c CheckoutCmd) Validate() error {
	if c.OrderID == "" || c.HoldID == "" || c.Qty < 1 {
		return fmt.Errorf("%w: invalid checkout command (order_id, hold_id and qty >= 1 required)", ErrPoison)
	}
	return nil
}

// OrderIDFor derives the order id from the hold id, so retries never create a second order.
func OrderIDFor(holdID string) string {
	if len(holdID) > 2 && holdID[:2] == "h-" {
		return "o-" + holdID[2:]
	}
	return "o-" + holdID
}

// ErrPoison marks a message that can never succeed, however often it is retried.
var ErrPoison = errors.New("poison message")

// Permanent reports whether retrying err is pointless: bad data or a broken constraint
// (SQLSTATE class 22/23) stays broken. Anything else (database down, timeouts) is retried.
func Permanent(err error) bool {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return len(pe.Code) == 5 && (pe.Code[:2] == "22" || pe.Code[:2] == "23")
	}
	return errors.Is(err, ErrPoison)
}

// Decision is what to do after a failed attempt.
type Decision int

// Retry decisions.
const (
	Retry Decision = iota
	DeadLetter
)

// Decide says what to do after a failed attempt: a permanent error dead-letters at once; a temporary one is retried at most
// maxAttempts times and for at most maxFor in total, then dead-lettered.
func Decide(err error, attempt int, elapsed time.Duration, maxAttempts int, maxFor time.Duration) Decision {
	if Permanent(err) || attempt > maxAttempts || elapsed >= maxFor {
		return DeadLetter
	}
	return Retry
}

// Outcome maps a payment result to the order status and failure reason.
func Outcome(result string) (status, reason string, err error) {
	switch result {
	case Authorised:
		return Confirmed, "", nil
	case Declined:
		return Failed, "PSP_DECLINED", nil
	case Expired:
		return Failed, "PAYMENT_TIMEOUT", nil
	case NoPaymentResult:
		return Failed, "PSP_UNAVAILABLE", nil
	}
	return "", "", fmt.Errorf("%w: unknown payment result %q", ErrPoison, result)
}
