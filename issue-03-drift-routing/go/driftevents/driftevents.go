// Package driftevents is Design A: reconciliation publishes typed drift events
// on a bus, and each consumer subscribes to the event types it handles.
package driftevents

import "sort"

type InvoiceDrift struct {
	InvoiceID       string
	OurAmount       int64
	ProcessorAmount int64
}

type DriftEvent interface {
	Details() InvoiceDrift
}

func (drift InvoiceDrift) Details() InvoiceDrift { return drift }

type AmountMismatch struct{ InvoiceDrift }
type MissingAtProcessor struct{ InvoiceDrift }
type UnexpectedAtProcessor struct{ InvoiceDrift }

type EventBus struct {
	publishedEvents []DriftEvent
	handlers        []func(DriftEvent)
}

func Subscribe[EventType DriftEvent](bus *EventBus, handle func(EventType)) {
	bus.handlers = append(bus.handlers, func(driftEvent DriftEvent) {
		if typedEvent, isHandledType := driftEvent.(EventType); isHandledType {
			handle(typedEvent)
		}
	})
}

func (bus *EventBus) Publish(driftEvent DriftEvent) {
	bus.publishedEvents = append(bus.publishedEvents, driftEvent)
	for _, handler := range bus.handlers {
		handler(driftEvent)
	}
}

func PastEventsOf[EventType DriftEvent](bus *EventBus) []EventType {
	var matchingEvents []EventType
	for _, driftEvent := range bus.publishedEvents {
		if typedEvent, isRequestedType := driftEvent.(EventType); isRequestedType {
			matchingEvents = append(matchingEvents, typedEvent)
		}
	}
	return matchingEvents
}

func Reconcile(ourInvoices, processorInvoices map[string]int64, bus *EventBus) {
	for _, invoiceID := range everyInvoiceID(ourInvoices, processorInvoices) {
		ourAmount, weIssuedIt := ourInvoices[invoiceID]
		processorAmount, processorHasIt := processorInvoices[invoiceID]
		if weIssuedIt && processorHasIt && ourAmount == processorAmount {
			continue
		}

		drift := InvoiceDrift{InvoiceID: invoiceID, OurAmount: ourAmount, ProcessorAmount: processorAmount}
		bus.Publish(classifyDrift(drift, weIssuedIt, processorHasIt))
	}
}

func classifyDrift(drift InvoiceDrift, weIssuedIt, processorHasIt bool) DriftEvent {
	if !weIssuedIt {
		return UnexpectedAtProcessor{drift}
	}
	if !processorHasIt {
		return MissingAtProcessor{drift}
	}
	return AmountMismatch{drift}
}

func everyInvoiceID(ourInvoices, processorInvoices map[string]int64) []string {
	invoiceIDs := map[string]bool{}
	for invoiceID := range ourInvoices {
		invoiceIDs[invoiceID] = true
	}
	for invoiceID := range processorInvoices {
		invoiceIDs[invoiceID] = true
	}

	sortedInvoiceIDs := make([]string, 0, len(invoiceIDs))
	for invoiceID := range invoiceIDs {
		sortedInvoiceIDs = append(sortedInvoiceIDs, invoiceID)
	}
	sort.Strings(sortedInvoiceIDs)
	return sortedInvoiceIDs
}
