package drift_test

import (
	"errors"
	"slices"
	"testing"

	"drift/driftevents"
	"drift/driftledger"
)

// Amounts are in cents. One invoice matches; each of the other three is one kind of drift.
var ourInvoices = map[string]int64{"INV-1": 10_000, "INV-2": 25_000, "INV-3": 4_000}
var processorInvoices = map[string]int64{"INV-1": 10_000, "INV-2": 24_500, "INV-4": 7_500}

func assertInvoices(t *testing.T, consumer string, received, expected []string) {
	t.Helper()
	slices.Sort(received)
	if !slices.Equal(received, expected) {
		t.Errorf("%s received %v, expected %v", consumer, received, expected)
	}
}

func TestTypedEvents_EachConsumerReceivesOnlyTheDriftItHandles(t *testing.T) {
	bus := &driftevents.EventBus{}
	var alerts, resends, auditTrail []string

	driftevents.Subscribe(bus, func(drift driftevents.AmountMismatch) { alerts = append(alerts, drift.InvoiceID) })
	driftevents.Subscribe(bus, func(drift driftevents.UnexpectedAtProcessor) { alerts = append(alerts, drift.InvoiceID) })
	driftevents.Subscribe(bus, func(drift driftevents.MissingAtProcessor) { resends = append(resends, drift.InvoiceID) })
	driftevents.Subscribe(bus, func(drift driftevents.DriftEvent) { auditTrail = append(auditTrail, drift.Details().InvoiceID) })

	driftevents.Reconcile(ourInvoices, processorInvoices, bus)

	assertInvoices(t, "alerting", alerts, []string{"INV-2", "INV-4"})
	assertInvoices(t, "resend queue", resends, []string{"INV-3"})
	assertInvoices(t, "audit trail", auditTrail, []string{"INV-2", "INV-3", "INV-4"})
}

func TestTypedEvents_AViewNobodyPlannedIsBuiltFromHistory(t *testing.T) {
	bus := &driftevents.EventBus{}
	driftevents.Reconcile(ourInvoices, processorInvoices, bus)

	var neverSeenByProcessor []string
	for _, drift := range driftevents.PastEventsOf[driftevents.MissingAtProcessor](bus) {
		neverSeenByProcessor = append(neverSeenByProcessor, drift.InvoiceID)
	}
	assertInvoices(t, "new consumer", neverSeenByProcessor, []string{"INV-3"})
}

// The typed design has no runtime typo test: driftevents.AmountMissmatch does not compile.

func newLedgerWithConsumers(t *testing.T) (*driftledger.Dispatcher, *[]string, *[]string, *[]string) {
	dispatcher := driftledger.NewDispatcher()
	var alerts, resends, auditTrail []string

	register := func(handle func(driftledger.LedgerEntry), driftKinds ...driftledger.DriftKind) {
		if err := dispatcher.On(handle, driftKinds...); err != nil {
			t.Fatal(err)
		}
	}
	register(func(entry driftledger.LedgerEntry) { alerts = append(alerts, entry.InvoiceID) },
		driftledger.AmountMismatch, driftledger.UnexpectedAtProcessor)
	register(func(entry driftledger.LedgerEntry) { resends = append(resends, entry.InvoiceID) },
		driftledger.MissingAtProcessor)
	register(func(entry driftledger.LedgerEntry) { auditTrail = append(auditTrail, entry.InvoiceID) },
		driftledger.KnownDriftKinds...)

	if err := driftledger.Reconcile(ourInvoices, processorInvoices, dispatcher); err != nil {
		t.Fatal(err)
	}
	return dispatcher, &alerts, &resends, &auditTrail
}

func TestLedger_EachConsumerReceivesOnlyTheDriftItHandles(t *testing.T) {
	_, alerts, resends, auditTrail := newLedgerWithConsumers(t)

	assertInvoices(t, "alerting", *alerts, []string{"INV-2", "INV-4"})
	assertInvoices(t, "resend queue", *resends, []string{"INV-3"})
	assertInvoices(t, "audit trail", *auditTrail, []string{"INV-2", "INV-3", "INV-4"})
}

func TestLedger_AViewNobodyPlannedIsBuiltFromHistory(t *testing.T) {
	dispatcher, _, _, _ := newLedgerWithConsumers(t)

	var neverSeenByProcessor []string
	for _, entry := range dispatcher.PastEntriesOf(driftledger.MissingAtProcessor) {
		neverSeenByProcessor = append(neverSeenByProcessor, entry.InvoiceID)
	}
	assertInvoices(t, "new consumer", neverSeenByProcessor, []string{"INV-3"})
}

func TestLedger_AMisspelledDriftKindFailsLoudly(t *testing.T) {
	dispatcher := driftledger.NewDispatcher()

	err := dispatcher.On(func(driftledger.LedgerEntry) {}, "amount_missmatch")
	if !errors.Is(err, driftledger.ErrUnknownDriftKind) {
		t.Errorf("expected ErrUnknownDriftKind, got %v", err)
	}
}
