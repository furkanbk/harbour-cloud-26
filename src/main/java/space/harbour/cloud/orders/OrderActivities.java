package space.harbour.cloud.orders;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import space.harbour.cloud.orders.OrderDtos.OrderRequest;
import space.harbour.cloud.orders.OrderDtos.PaymentCommand;
import space.harbour.cloud.orders.OrderDtos.PaymentResult;
import space.harbour.cloud.orders.OrderDtos.PricedOrder;
import space.harbour.cloud.orders.OrderDtos.ReservationResult;
import space.harbour.cloud.orders.OrderDtos.SubstitutionOffer;

/**
 * The side-effecting steps the {@link OrderWorkflow} orchestrates.
 *
 * <p>Everything that talks to the outside world — a database, the hw1 Payments
 * API, the loyalty service, a push gateway — lives <em>here</em>, never in the
 * workflow itself. That separation is the whole point of the determinism
 * constraint: the workflow code only orchestrates; activities do the I/O and
 * can be retried independently by Temporal.
 *
 * <p>Each method is at-least-once: a network timeout may cause Temporal to run
 * it again, so every implementation must be idempotent (e.g. payment is keyed
 * on {@link PaymentCommand#idempotencyKey()}).
 */
@ActivityInterface
public interface OrderActivities {

	/**
	 * Validates the basket (known coffee types, store open) and prices it.
	 *
	 * @throws io.temporal.failure.ApplicationFailure non-retryable
	 *         {@code "ValidationFailed"} when the order can never be valid
	 *         (unknown drink, store closed) — the workflow then ends FAILED.
	 */
	@ActivityMethod
	PricedOrder validateAndPrice(OrderRequest request);

	/** Reserves beans/milk/cups; reports any out-of-stock lines in the result. */
	@ActivityMethod
	ReservationResult reserveInventory(OrderRequest request);

	/**
	 * Re-reserves after the customer accepted a substitution.
	 */
	@ActivityMethod
	ReservationResult reserveSubstitute(OrderRequest request, SubstitutionOffer accepted);

	/** Compensation for {@link #reserveInventory}: releases held stock. Idempotent. */
	@ActivityMethod
	void releaseInventory(String reservationId);

	/** Builds the substitution to offer for the first out-of-stock line. */
	@ActivityMethod
	SubstitutionOffer buildSubstitutionOffer(OrderRequest request, ReservationResult reservation);

	/**
	 * Captures payment via {@code POST /api/v1/payments} on the hw1 service.
	 *
	 * <p>Transient failures (timeout, 5xx, slow) throw retryable exceptions so
	 * Temporal retries with backoff. A hard decline throws non-retryable
	 * {@code ApplicationFailure "PaymentDeclined"}.
	 */
	@ActivityMethod
	PaymentResult takePayment(PaymentCommand command);

	/** Compensation for {@link #takePayment}: refunds the capture. Idempotent. */
	@ActivityMethod
	void refundPayment(String paymentId, String idempotencyKey);

	/** Hands the ticket to the store's barista queue. */
	@ActivityMethod
	void enqueueBaristaTicket(PricedOrder order);

	/** Sends a push notification to the customer's app. */
	@ActivityMethod
	void notifyCustomer(String orderId, String message);

	/** Escalates a slow order (comp / refund authorisation / notify manager). */
	@ActivityMethod
	void escalateSlowOrder(String orderId);

	/** Accrues loyalty points via the hw1 loyalty API. */
	@ActivityMethod
	void accrueLoyalty(String loyaltyCardId, int points);

	/** Applies the waste / refund policy when an order is abandoned. */
	@ActivityMethod
	void applyWastePolicy(String orderId, String paymentId);
}
