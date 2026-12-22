// Package driftledger is Design B: reconciliation appends entries to a drift
// ledger with a kind column, and a dispatcher routes each kind to its handlers.
package driftledger

import (
	"errors"
	"fmt"
	"slices"
	"sort"
)

type DriftKind string

const (
	AmountMismatch        DriftKind = "amount_mismatch"
	MissingAtProcessor    DriftKind = "missing_at_processor"
	UnexpectedAtProcessor DriftKind = "unexpected_at_processor"
)

var KnownDriftKinds = []DriftKind{AmountMismatch, MissingAtProcessor, UnexpectedAtProcessor}

var ErrUnknownDriftKind = errors.New("unknown drift kind")

type LedgerEntry struct {
	DriftKind       DriftKind
	InvoiceID       string
	OurAmount       int64
	ProcessorAmount int64
}

type Dispatcher struct {
	recordedEntries     []LedgerEntry
	handlersByDriftKind map[DriftKind][]func(LedgerEntry)
}

func NewDispatcher() *Dispatcher {
	return &Dispatcher{handlersByDriftKind: map[DriftKind][]func(LedgerEntry){}}
}

func (dispatcher *Dispatcher) On(handle func(LedgerEntry), driftKinds ...DriftKind) error {
	for _, driftKind := range driftKinds {
		if err := refuseUnknownKind(driftKind); err != nil {
			return err
		}
	}
	for _, driftKind := range driftKinds {
		dispatcher.handlersByDriftKind[driftKind] = append(dispatcher.handlersByDriftKind[driftKind], handle)
	}
	return nil
}

func (dispatcher *Dispatcher) Record(ledgerEntry LedgerEntry) error {
	if err := refuseUnknownKind(ledgerEntry.DriftKind); err != nil {
		return err
	}
	dispatcher.recordedEntries = append(dispatcher.recordedEntries, ledgerEntry)
	for _, handle := range dispatcher.handlersByDriftKind[ledgerEntry.DriftKind] {
		handle(ledgerEntry)
	}
	return nil
}

func (dispatcher *Dispatcher) PastEntriesOf(driftKind DriftKind) []LedgerEntry {
	var matchingEntries []LedgerEntry
	for _, ledgerEntry := range dispatcher.recordedEntries {
		if ledgerEntry.DriftKind == driftKind {
			matchingEntries = append(matchingEntries, ledgerEntry)
		}
	}
	return matchingEntries
}

func refuseUnknownKind(driftKind DriftKind) error {
	if slices.Contains(KnownDriftKinds, driftKind) {
		return nil
	}
	return fmt.Errorf("%w: %q", ErrUnknownDriftKind, driftKind)
}

func Reconcile(ourInvoices, processorInvoices map[string]int64, dispatcher *Dispatcher) error {
	for _, invoiceID := range everyInvoiceID(ourInvoices, processorInvoices) {
		ourAmount, weIssuedIt := ourInvoices[invoiceID]
		processorAmount, processorHasIt := processorInvoices[invoiceID]
		if weIssuedIt && processorHasIt && ourAmount == processorAmount {
			continue
		}

		ledgerEntry := LedgerEntry{
			DriftKind:       classifyDrift(weIssuedIt, processorHasIt),
			InvoiceID:       invoiceID,
			OurAmount:       ourAmount,
			ProcessorAmount: processorAmount,
		}
		if err := dispatcher.Record(ledgerEntry); err != nil {
			return err
		}
	}
	return nil
}

func classifyDrift(weIssuedIt, processorHasIt bool) DriftKind {
	if !weIssuedIt {
		return UnexpectedAtProcessor
	}
	if !processorHasIt {
		return MissingAtProcessor
	}
	return AmountMismatch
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
