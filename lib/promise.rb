# encoding: utf-8

require 'promise/version'

require 'promise/observer'
require 'promise/progress'
require 'promise/group'

class Promise
  Error = Class.new(RuntimeError)
  BrokenError = Class.new(Error)

  include Promise::Progress
  include Promise::Observer

  attr_accessor :source
  attr_reader :state, :value, :reason

  def self.resolve(obj = nil)
    return obj if obj.is_a?(self)
    new.tap { |promise| promise.fulfill(obj) }
  end

  def self.all(enumerable)
    # Fast path: if all inputs are non-promise or already fulfilled, skip Group
    all_ready = true
    has_rejected = false
    rejected_reason = nil
    enumerable.each do |obj|
      next unless obj.is_a?(Promise)
      if obj.pending?
        all_ready = false
        break
      elsif obj.rejected?
        has_rejected = true
        rejected_reason = obj.reason
        break
      end
    end

    if has_rejected
      promise = new
      promise.reject(rejected_reason)
      return promise
    end

    if all_ready
      values = enumerable.map { |obj| obj.is_a?(Promise) ? obj.value : obj }
      return resolve(values)
    end

    Group.new(new, enumerable).promise
  end

  if Gem.ruby_version >= Gem::Version.new('2.6.0')
    # @deprecated Use {Object#then} instead
    def self.map_value(obj)
      obj.then { |value| yield value }
    end
  else
    def self.map_value(obj)
      if obj.is_a?(Promise)
        obj.then { |value| yield value }
      else
        yield obj
      end
    end
  end

  def self.sync(obj)
    obj.is_a?(Promise) ? obj.sync : obj
  end

  def initialize
    @state = :pending
  end

  def pending?
    state.equal?(:pending)
  end

  def fulfilled?
    state.equal?(:fulfilled)
  end

  def rejected?
    state.equal?(:rejected)
  end

  def then(on_fulfill = nil, on_reject = nil, &block)
    next_promise = self.class.new

    case state
    when :fulfilled
      if on_fulfill
        defer do
          begin
            next_promise.fulfill(on_fulfill.call(value))
          rescue => ex
            next_promise.reject(ex)
          end
        end
      elsif block_given?
        defer do
          begin
            next_promise.fulfill(yield(value))
          rescue => ex
            next_promise.reject(ex)
          end
        end
      else
        defer { next_promise.fulfill(value) }
      end
    when :rejected
      if on_reject
        defer do
          begin
            next_promise.fulfill(on_reject.call(reason))
          rescue => ex
            next_promise.reject(ex)
          end
        end
      else
        defer { next_promise.reject(reason) }
      end
    else
      on_fulfill ||= block
      next_promise.source = self
      subscribe(next_promise, on_fulfill, on_reject)
    end

    next_promise
  end

  def rescue(&block)
    self.then(nil, block)
  end
  alias_method :catch, :rescue

  def sync
    if pending?
      wait
      raise BrokenError if pending?
    end
    raise reason if rejected?
    value
  end

  def fulfill(value = nil)
    return self unless pending?

    if value.is_a?(Promise)
      case value.state
      when :fulfilled
        fulfill(value.value)
      when :rejected
        reject(value.reason)
      else
        @source = value
        value.subscribe(self, nil, nil)
      end
    else
      @source = nil

      @state = :fulfilled
      @value = value

      notify_fulfillment if defined?(@observer)
    end

    self
  end

  def reject(reason = nil)
    return self unless pending?

    @source = nil
    @state = :rejected
    @reason = reason_coercion(reason || Error)

    notify_rejection if defined?(@observer)

    self
  end

  # Override to support sync on a promise without a source or to wait
  # for deferred callbacks on the source
  def wait
    while source
      saved_source = source
      saved_source.wait
      break if saved_source.equal?(source)
    end
  end

  # Subscribe the given `observer` for status changes of a `Promise`.
  #
  # The observer will be notified about state changes of the promise
  # by calls to its `#promise_fulfilled` or `#promise_rejected` methods.
  #
  # These methods will be called with two arguments,
  # the first being the observed `Promise`, the second being the
  # `on_fulfill_arg` or `on_reject_arg` given to `#subscribe`.
  #
  # @param [Promise::Observer] observer
  # @param [Object] on_fulfill_arg
  # @param [Object] on_reject_arg
  def subscribe(observer, on_fulfill_arg, on_reject_arg)
    raise Error, 'Non-pending promises can not be observed' unless pending?

    unless observer.is_a?(Observer)
      raise ArgumentError, 'Expected `observer` to be a `Promise::Observer`'
    end

    if defined?(@observer)
      # Multiple observers — fall back to array
      @observers ||= [@observer, @on_fulfill_arg, @on_reject_arg]
      @observers.push(observer, on_fulfill_arg, on_reject_arg)
    else
      # Fast path — single observer, no array needed
      @observer = observer
      @on_fulfill_arg = on_fulfill_arg
      @on_reject_arg = on_reject_arg
    end
  end

  protected

  # Override to defer calling the callback for Promises/A+ spec compliance
  def defer
    yield
  end

  def promise_fulfilled(value, on_fulfill)
    if on_fulfill
      settle_from_handler(value, &on_fulfill)
    else
      fulfill(value)
    end
  end

  def promise_rejected(reason, on_reject)
    if on_reject
      settle_from_handler(reason, &on_reject)
    else
      reject(reason)
    end
  end

  private

  def reason_coercion(reason)
    case reason
    when Exception
      unless reason.backtrace
        begin
          raise reason
        rescue Exception
        end
      end
    when Class
      reason = reason_coercion(reason.new) if reason <= Exception
    end
    reason
  end

  def notify_fulfillment
    defer do
      if defined?(@observers)
        observers = @observers
        0.step(observers.length - 1, 3) do |i|
          observers[i].promise_fulfilled(value, observers[i + 1])
        end
        @observers = nil
      else
        @observer.promise_fulfilled(value, @on_fulfill_arg)
      end
      remove_instance_variable(:@observer)
      remove_instance_variable(:@on_fulfill_arg)
      remove_instance_variable(:@on_reject_arg)
    end
  end

  def notify_rejection
    defer do
      if defined?(@observers)
        observers = @observers
        0.step(observers.length - 1, 3) do |i|
          observers[i].promise_rejected(reason, observers[i + 2])
        end
        @observers = nil
      else
        @observer.promise_rejected(reason, @on_reject_arg)
      end
      remove_instance_variable(:@observer)
      remove_instance_variable(:@on_fulfill_arg)
      remove_instance_variable(:@on_reject_arg)
    end
  end

  def settle_from_handler(value)
    fulfill(yield(value))
  rescue => ex
    reject(ex)
  end
end
