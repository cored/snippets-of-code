require "minitest/autorun"
require_relative "drift_routing"

# Amounts are in cents. One invoice matches; each of the other three is one kind of drift.
OUR_INVOICES       = { "INV-1" => 10_000, "INV-2" => 25_000, "INV-3" => 4_000 }.freeze
PROCESSOR_INVOICES = { "INV-1" => 10_000, "INV-2" => 24_500, "INV-4" => 7_500 }.freeze

class TypedDriftEventsTest < Minitest::Test
  def setup
    @event_bus  = DriftEvents::EventBus.new
    @alerts     = []
    @resends    = []
    @audit_trail = []

    @event_bus.subscribe(DriftEvents::AmountMismatch)        { |drift| @alerts << drift.invoice_id }
    @event_bus.subscribe(DriftEvents::UnexpectedAtProcessor) { |drift| @alerts << drift.invoice_id }
    @event_bus.subscribe(DriftEvents::MissingAtProcessor)    { |drift| @resends << drift.invoice_id }
    @event_bus.subscribe(DriftEvents::InvoiceDrift)          { |drift| @audit_trail << drift.invoice_id }

    DriftEvents.reconcile(our_invoices: OUR_INVOICES, processor_invoices: PROCESSOR_INVOICES, event_bus: @event_bus)
  end

  def test_each_consumer_receives_only_the_drift_it_handles
    assert_equal %w[INV-2 INV-4], @alerts.sort
    assert_equal %w[INV-3], @resends
    assert_equal %w[INV-2 INV-3 INV-4], @audit_trail.sort
  end

  def test_a_view_nobody_planned_is_built_from_history
    never_seen_by_processor = @event_bus.past_events_of(DriftEvents::MissingAtProcessor).map(&:invoice_id)
    assert_equal %w[INV-3], never_seen_by_processor
  end

  def test_a_misspelled_drift_type_fails_loudly
    assert_raises(NameError) { @event_bus.subscribe(DriftEvents::AmountMissmatch) { |_drift| } }
  end
end

class DriftLedgerTest < Minitest::Test
  def setup
    @dispatcher  = DriftLedger::Dispatcher.new
    @alerts      = []
    @resends     = []
    @audit_trail = []

    @dispatcher.on(:amount_mismatch, :unexpected_at_processor) { |entry| @alerts << entry.invoice_id }
    @dispatcher.on(:missing_at_processor)                      { |entry| @resends << entry.invoice_id }
    @dispatcher.on(*DriftLedger::KNOWN_DRIFT_KINDS)            { |entry| @audit_trail << entry.invoice_id }

    DriftLedger.reconcile(our_invoices: OUR_INVOICES, processor_invoices: PROCESSOR_INVOICES, dispatcher: @dispatcher)
  end

  def test_each_consumer_receives_only_the_drift_it_handles
    assert_equal %w[INV-2 INV-4], @alerts.sort
    assert_equal %w[INV-3], @resends
    assert_equal %w[INV-2 INV-3 INV-4], @audit_trail.sort
  end

  def test_a_view_nobody_planned_is_built_from_history
    never_seen_by_processor = @dispatcher.past_entries_of(:missing_at_processor).map(&:invoice_id)
    assert_equal %w[INV-3], never_seen_by_processor
  end

  def test_a_misspelled_drift_kind_fails_loudly
    assert_raises(DriftLedger::UnknownDriftKind) { @dispatcher.on(:amount_missmatch) { |_entry| } }
  end
end
