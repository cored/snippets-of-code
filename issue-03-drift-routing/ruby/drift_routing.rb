# Design A: reconciliation publishes typed drift events on a bus,
# and each consumer subscribes to the event types it handles.
module DriftEvents
  InvoiceDrift          = Struct.new(:invoice_id, :our_amount, :processor_amount, keyword_init: true)
  AmountMismatch        = Class.new(InvoiceDrift)
  MissingAtProcessor    = Class.new(InvoiceDrift)
  UnexpectedAtProcessor = Class.new(InvoiceDrift)

  class EventBus
    def initialize
      @published_events = []
      @handlers_by_event_type = Hash.new { |handlers, event_type| handlers[event_type] = [] }
    end

    def subscribe(event_type, &handler)
      @handlers_by_event_type[event_type] << handler
    end

    def publish(drift_event)
      @published_events << drift_event
      @handlers_by_event_type.each do |event_type, handlers|
        next unless drift_event.is_a?(event_type)

        handlers.each { |handler| handler.call(drift_event) }
      end
    end

    def past_events_of(event_type)
      @published_events.select { |drift_event| drift_event.is_a?(event_type) }
    end
  end

  def self.reconcile(our_invoices:, processor_invoices:, event_bus:)
    every_invoice_id = our_invoices.keys | processor_invoices.keys

    every_invoice_id.each do |invoice_id|
      our_amount       = our_invoices[invoice_id]
      processor_amount = processor_invoices[invoice_id]
      next if our_amount == processor_amount

      drift_type = classify_drift(our_amount, processor_amount)
      event_bus.publish(drift_type.new(invoice_id:, our_amount:, processor_amount:))
    end
  end

  def self.classify_drift(our_amount, processor_amount)
    return UnexpectedAtProcessor if our_amount.nil?
    return MissingAtProcessor if processor_amount.nil?

    AmountMismatch
  end
end

# Design B: reconciliation appends rows to a drift ledger with a kind column,
# and a dispatcher routes each kind to the handlers registered for it.
module DriftLedger
  KNOWN_DRIFT_KINDS = %i[amount_mismatch missing_at_processor unexpected_at_processor].freeze
  UnknownDriftKind  = Class.new(KeyError)
  LedgerEntry       = Struct.new(:drift_kind, :invoice_id, :our_amount, :processor_amount, keyword_init: true)

  class Dispatcher
    def initialize
      @recorded_entries = []
      @handlers_by_drift_kind = Hash.new { |handlers, drift_kind| handlers[drift_kind] = [] }
    end

    def on(*drift_kinds, &handler)
      drift_kinds.each do |drift_kind|
        refuse_unknown_kind(drift_kind)
        @handlers_by_drift_kind[drift_kind] << handler
      end
    end

    def record(ledger_entry)
      refuse_unknown_kind(ledger_entry.drift_kind)
      @recorded_entries << ledger_entry
      @handlers_by_drift_kind[ledger_entry.drift_kind].each { |handler| handler.call(ledger_entry) }
    end

    def past_entries_of(drift_kind)
      @recorded_entries.select { |ledger_entry| ledger_entry.drift_kind == drift_kind }
    end

    private

    def refuse_unknown_kind(drift_kind)
      return if KNOWN_DRIFT_KINDS.include?(drift_kind)

      raise UnknownDriftKind, "unknown drift kind: #{drift_kind.inspect}"
    end
  end

  def self.reconcile(our_invoices:, processor_invoices:, dispatcher:)
    every_invoice_id = our_invoices.keys | processor_invoices.keys

    every_invoice_id.each do |invoice_id|
      our_amount       = our_invoices[invoice_id]
      processor_amount = processor_invoices[invoice_id]
      next if our_amount == processor_amount

      drift_kind = classify_drift(our_amount, processor_amount)
      dispatcher.record(LedgerEntry.new(drift_kind:, invoice_id:, our_amount:, processor_amount:))
    end
  end

  def self.classify_drift(our_amount, processor_amount)
    return :unexpected_at_processor if our_amount.nil?
    return :missing_at_processor if processor_amount.nil?

    :amount_mismatch
  end
end
