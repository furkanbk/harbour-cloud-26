package space.harbour.cloud.orders;

import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Saga;
import io.temporal.workflow.Workflow;
import org.slf4j.Logger;
import space.harbour.cloud.orders.OrderDtos.OrderRequest;
import space.harbour.cloud.orders.OrderDtos.OrderView;
import space.harbour.cloud.orders.OrderDtos.PaymentCommand;
import space.harbour.cloud.orders.OrderDtos.PaymentResult;
import space.harbour.cloud.orders.OrderDtos.PricedOrder;
import space.harbour.cloud.orders.OrderDtos.ReservationResult;
import space.harbour.cloud.orders.OrderDtos.SubstitutionDecision;
import space.harbour.cloud.orders.OrderDtos.SubstitutionOffer;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;

/**
 * The durable state machine for an order-ahead order.
 *
 * <p><b>Determinism:</b> this class contains <em>only</em> orchestration logic.
 * It performs no I/O, reads no clock or RNG directly, and uses
 * {@link Workflow}-provided primitives ({@code await}, {@code newTimer}, logger,
 * activity stubs) so that Temporal can replay it from history and reach the same
 * decisions after a crash (F6). All side effects live in {@link OrderActivities}.
 *
 * <p><b>Compensation:</b> a {@link Saga} accumulates undo actions (release
 * inventory, refund payment) as forward steps succeed. If anything fails or the
 * order is cancelled, the saga is run in reverse — the engine gives us
 * durability, business rollback is our job.
 */
public class OrderWorkflowImpl implements OrderWorkflow {

	private static final Logger log = Workflow.getLogger(OrderWorkflowImpl.class);

	// --- Timers (durable; survive worker restarts) ---
	private static final Duration SUBSTITUTION_DEADLINE = Duration.ofMinutes(2);
	private static final Duration BREW_SLA = Duration.ofMinutes(10);
	private static final Duration PICKUP_EXPIRY = Duration.ofMinutes(30);

	/**
	 * Most steps are quick, idempotent calls: retry forever-ish with backoff so a
	 * flaky network or a slow Payments API (F1) does not fail the order.
	 */
	private final OrderActivities activities = Workflow.newActivityStub(
			OrderActivities.class,
			ActivityOptions.newBuilder()
					.setStartToCloseTimeout(Duration.ofSeconds(30))
					.setRetryOptions(RetryOptions.newBuilder()
							.setInitialInterval(Duration.ofSeconds(1))
							.setBackoffCoefficient(2.0)
							.setMaximumInterval(Duration.ofSeconds(30))
							.setMaximumAttempts(0) // unlimited; non-retryable failures still stop it
							// ApplicationFailures of these types are NOT retried:
							.setDoNotRetry("ValidationFailed", "PaymentDeclined")
							.build())
					.build());

	// --- Mutable workflow state (the source of truth) ---
	private OrderStatus status = OrderStatus.PLACED;
	private String paymentId;
	private String reservationId;
	private boolean cancelRequested;
	private boolean orderReady;
	private boolean baristaStarted;
	private boolean collected;
	private SubstitutionOffer pendingSubstitution;
	private SubstitutionDecision substitutionDecision;
	private String lastCustomerMessage;

	@Override
	public OrderStatus processOrder(OrderRequest request) {
		Saga saga = new Saga(new Saga.Options.Builder()
				.setParallelCompensation(false) // undo in strict reverse order
				.build());

		try {
			// 1. Validate & price -------------------------------------------------
			status = OrderStatus.VALIDATING;
			PricedOrder priced;
			try {
				priced = activities.validateAndPrice(request);
			} catch (ActivityFailure e) {
				// Non-retryable "ValidationFailed": order can never succeed.
				return fail(request, "We couldn't place your order.");
			}

			// 2. Reserve inventory (+ substitution loop, F3) ----------------------
			status = OrderStatus.RESERVING_INVENTORY;
			ReservationResult reservation = reserveWithSubstitution(request, saga);
			if (reservation == null) {
				// Customer declined the substitute, missed the deadline, or cancelled.
				return cancel(request, saga, "Order cancelled — item unavailable.");
			}

			// Cancellation can arrive at any time; check before charging.
			if (cancelRequested) {
				return cancel(request, saga, "Order cancelled before payment.");
			}

			// 3. Take payment (idempotent, retried with backoff, F1/F2) ----------
			status = OrderStatus.PAYMENT_PENDING;
			PaymentResult payment;
			try {
				payment = activities.takePayment(new PaymentCommand(
						request.storeId(),
						priced.total(),
						priced.currency(),
						request.cardToken(),
						request.loyaltyCardId(),
						// Idempotency key = workflow id: a replay or activity retry
						// never produces a second charge (F1, F6).
						Workflow.getInfo().getWorkflowId()));
			} catch (ActivityFailure e) {
				// Non-retryable "PaymentDeclined" (F2): release inventory, notify, FAIL.
				saga.compensate();
				return fail(request, "Your payment was declined. No charge was made.");
			}
			this.paymentId = payment.paymentId();
			// Once captured, a refund is the compensation for everything downstream.
			saga.addCompensation(() ->
					activities.refundPayment(payment.paymentId(), Workflow.getInfo().getWorkflowId()));
			status = OrderStatus.PAID;

			// 4. Barista queue + brew SLA (F4 cancel-before-made, slow-barista) ---
			status = OrderStatus.IN_PREPARATION;
			activities.enqueueBaristaTicket(priced);
			boolean made = awaitBrewWithSla(request);
			if (!made) {
				// Cancelled while still being prepared → full refund + release (F4).
				return cancel(request, saga, "Order cancelled — full refund issued.");
			}

			// 5. Notify ready for pickup -----------------------------------------
			status = OrderStatus.READY_FOR_PICKUP;
			notify(request, "Your order is ready for pickup!");

			// 6. Wait for pickup, else abandon (F5) ------------------------------
			boolean pickedUp = Workflow.await(PICKUP_EXPIRY, () -> collected || cancelRequested);
			if (!pickedUp) {
				// Drinks were made but never collected: no refund, apply waste policy.
				status = OrderStatus.ABANDONED;
				activities.applyWastePolicy(request.orderId(), paymentId);
				notify(request, "Your order expired and was discarded.");
				return OrderStatus.ABANDONED;
			}
			if (cancelRequested && !collected) {
				// Policy: cancelling AFTER drinks are made keeps the charge (waste),
				// so we do NOT run the refund compensation here.
				status = OrderStatus.CANCELLED;
				notify(request, "Order cancelled — drinks already prepared, no refund.");
				return OrderStatus.CANCELLED;
			}
			status = OrderStatus.COLLECTED;

			// 7. Accrue loyalty & close ------------------------------------------
			status = OrderStatus.ACCRUING_LOYALTY;
			activities.accrueLoyalty(request.loyaltyCardId(), loyaltyPointsFor(priced));
			status = OrderStatus.COMPLETED;
			log.info("Order {} completed", request.orderId());
			return OrderStatus.COMPLETED;

		} catch (RuntimeException unexpected) {
			// Any unexpected failure: undo whatever forward progress we made.
			log.error("Order {} failed unexpectedly, compensating", request.orderId(), unexpected);
			saga.compensate();
			status = OrderStatus.FAILED;
			throw unexpected;
		}
	}

	/**
	 * Reserve inventory; if something is out of stock, offer a substitution and
	 * wait (with a deadline) for the customer to accept or decline (F3).
	 *
	 * @return the successful reservation, or {@code null} if the order should be
	 *         cancelled (declined, deadline missed, or cancelled meanwhile).
	 */
	private ReservationResult reserveWithSubstitution(OrderRequest request, Saga saga) {
		ReservationResult reservation = activities.reserveInventory(request);
		if (reservation.fullyReserved()) {
			this.reservationId = reservation.reservationId();
			saga.addCompensation(() -> activities.releaseInventory(reservation.reservationId()));
			return reservation;
		}

		// Out of stock → build and push a substitution offer.
		status = OrderStatus.AWAITING_SUBSTITUTION;
		this.pendingSubstitution = activities.buildSubstitutionOffer(request, reservation);
		notify(request, "An item is out of stock. We can offer " + pendingSubstitution.substitute() + ".");

		boolean answered = Workflow.await(SUBSTITUTION_DEADLINE,
				() -> substitutionDecision != null || cancelRequested);
		if (!answered || cancelRequested || !substitutionDecision.accepted()) {
			return null; // deadline missed, cancelled, or declined
		}

		// Accepted: re-reserve with the substitute.
		ReservationResult substituted = activities.reserveSubstitute(request, pendingSubstitution);
		this.pendingSubstitution = null;
		if (!substituted.fullyReserved()) {
			return null; // substitute also unavailable — give up
		}
		this.reservationId = substituted.reservationId();
		saga.addCompensation(() -> activities.releaseInventory(substituted.reservationId()));
		return substituted;
	}

	/**
	 * Wait for the barista to mark the order ready. If the brew SLA elapses first,
	 * escalate once (comp / refund authorisation / notify manager) and keep
	 * waiting. Returns {@code false} if the order was cancelled before it was made.
	 */
	private boolean awaitBrewWithSla(OrderRequest request) {
		boolean readyInTime = Workflow.await(BREW_SLA, () -> orderReady || cancelRequested);
		if (orderReady) {
			return true;
		}
		if (cancelRequested) {
			return false;
		}
		// SLA breached and still brewing: escalate, then wait indefinitely.
		log.warn("Order {} breached brew SLA, escalating", request.orderId());
		activities.escalateSlowOrder(request.orderId());
		Workflow.await(() -> orderReady || cancelRequested);
		return orderReady;
	}

	// --- Terminal-state helpers ---------------------------------------------

	private OrderStatus cancel(OrderRequest request, Saga saga, String message) {
		saga.compensate(); // refund (if charged) + release inventory
		status = OrderStatus.CANCELLED;
		notify(request, message);
		return OrderStatus.CANCELLED;
	}

	private OrderStatus fail(OrderRequest request, String message) {
		status = OrderStatus.FAILED;
		notify(request, message);
		return OrderStatus.FAILED;
	}

	private void notify(OrderRequest request, String message) {
		this.lastCustomerMessage = message;
		activities.notifyCustomer(request.orderId(), message);
	}

	private int loyaltyPointsFor(PricedOrder priced) {
		// 1 point per whole currency unit spent.
		return priced.total().setScale(0, RoundingMode.DOWN).intValue();
	}

	// --- Signals -------------------------------------------------------------

	@Override
	public void baristaStarted() {
		this.baristaStarted = true;
	}

	@Override
	public void orderReady() {
		this.orderReady = true;
	}

	@Override
	public void customerCollected() {
		this.collected = true;
	}

	@Override
	public void cancelOrder(String reason) {
		log.info("Cancel signal received: {}", reason);
		this.cancelRequested = true;
	}

	@Override
	public void submitSubstitutionDecision(SubstitutionDecision decision) {
		this.substitutionDecision = decision;
	}

	// --- Queries -------------------------------------------------------------

	@Override
	public OrderView getOrder() {
		return new OrderView(
				Workflow.getInfo().getWorkflowId(),
				status,
				paymentId,
				reservationId,
				cancelRequested,
				pendingSubstitution,
				lastCustomerMessage);
	}

	@Override
	public OrderStatus getStatus() {
		return status;
	}
}
