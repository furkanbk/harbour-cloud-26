package space.harbour.cloud.orders;

import io.temporal.failure.ApplicationFailure;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import space.harbour.cloud.orders.OrderDtos.OrderLine;
import space.harbour.cloud.orders.OrderDtos.OrderRequest;
import space.harbour.cloud.orders.OrderDtos.PaymentCommand;
import space.harbour.cloud.orders.OrderDtos.PaymentResult;
import space.harbour.cloud.orders.OrderDtos.PricedOrder;
import space.harbour.cloud.orders.OrderDtos.ReservationResult;
import space.harbour.cloud.orders.OrderDtos.SubstitutionOffer;
import space.harbour.cloud.payments.CoffeeType;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/**
 * Reference activity implementation — <b>stubs</b>, not production wiring.
 *
 * <p>The homework focuses on workflow design, so these methods only sketch the
 * I/O: where they would call the hw1 Payments API, the loyalty service or a push
 * gateway, and — crucially — how they signal retryable vs. non-retryable
 * failures back to the workflow:
 *
 * <ul>
 *   <li>throw a plain {@link RuntimeException} → Temporal retries with backoff;</li>
 *   <li>throw {@link ApplicationFailure#newNonRetryableFailure} → Temporal stops
 *       and the workflow's catch handles it (validation, hard decline).</li>
 * </ul>
 *
 * <p>Idempotency lives here too: {@link #takePayment} forwards the workflow's
 * idempotency key as the {@code Idempotency-Key} header, so a retried or
 * replayed call collapses to a single charge.
 */
public class OrderActivitiesImpl implements OrderActivities {

	private static final Logger log = LoggerFactory.getLogger(OrderActivitiesImpl.class);

	@Override
	public PricedOrder validateAndPrice(OrderRequest request) {
		if (request.lines() == null || request.lines().isEmpty()) {
			throw ApplicationFailure.newNonRetryableFailure(
					"Order has no lines", "ValidationFailed");
		}
		// e.g. reject unknown drinks / closed store here with the same failure type.
		BigDecimal total = request.lines().stream()
				.map(l -> priceOf(l.coffeeType()).multiply(BigDecimal.valueOf(l.quantity())))
				.reduce(BigDecimal.ZERO, BigDecimal::add);
		return new PricedOrder(request.orderId(), request.lines(), total, request.currency());
	}

	@Override
	public ReservationResult reserveInventory(OrderRequest request) {
		// Real impl: atomically decrement stock per line at the store.
		return new ReservationResult(reservationId(), true, List.of());
	}

	@Override
	public ReservationResult reserveSubstitute(OrderRequest request, SubstitutionOffer accepted) {
		return new ReservationResult(reservationId(), true, List.of());
	}

	@Override
	public void releaseInventory(String reservationId) {
		// Idempotent: releasing an already-released / unknown reservation is a no-op.
		log.info("Releasing inventory reservation {}", reservationId);
	}

	@Override
	public SubstitutionOffer buildSubstitutionOffer(OrderRequest request, ReservationResult reservation) {
		CoffeeType missing = reservation.outOfStock().isEmpty()
				? CoffeeType.LATTE
				: reservation.outOfStock().get(0).coffeeType();
		return new SubstitutionOffer(missing, CoffeeType.FLAT_WHITE, BigDecimal.ZERO);
	}

	@Override
	public PaymentResult takePayment(PaymentCommand command) {
		// Real impl: POST /api/v1/payments with headers
		//   Store-Id: command.storeId()
		//   Idempotency-Key: command.idempotencyKey()
		// On HTTP 408/429/5xx or timeout: throw RuntimeException  -> Temporal retries.
		// On a hard decline (e.g. 402):
		//   throw ApplicationFailure.newNonRetryableFailure("declined", "PaymentDeclined");
		log.info("Charging {} {} for store {} (idempotency-key={})",
				command.amount(), command.currency(), command.storeId(), command.idempotencyKey());
		return new PaymentResult("pay-" + command.idempotencyKey(), command.amount());
	}

	@Override
	public void refundPayment(String paymentId, String idempotencyKey) {
		// Idempotent refund keyed on the same idempotency key.
		log.info("Refunding payment {}", paymentId);
	}

	@Override
	public void enqueueBaristaTicket(PricedOrder order) {
		log.info("Ticket queued for order {}", order.orderId());
	}

	@Override
	public void notifyCustomer(String orderId, String message) {
		log.info("Push to customer of order {}: {}", orderId, message);
	}

	@Override
	public void escalateSlowOrder(String orderId) {
		log.warn("Escalating slow order {} (comp / notify manager)", orderId);
	}

	@Override
	public void accrueLoyalty(String loyaltyCardId, int points) {
		log.info("Accruing {} loyalty points to card {}", points, loyaltyCardId);
	}

	@Override
	public void applyWastePolicy(String orderId, String paymentId) {
		log.info("Applying waste policy for abandoned order {} (charge retained)", orderId);
	}

	private static String reservationId() {
		return "res-" + UUID.randomUUID();
	}

	private static BigDecimal priceOf(CoffeeType type) {
		return switch (type) {
			case COLD_BREW, MOCHA -> new BigDecimal("4.00");
			case LATTE, CAPPUCCINO, FLAT_WHITE -> new BigDecimal("3.50");
			default -> new BigDecimal("3.00");
		};
	}
}
