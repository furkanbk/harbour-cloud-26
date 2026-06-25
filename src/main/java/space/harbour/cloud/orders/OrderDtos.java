package space.harbour.cloud.orders;

import space.harbour.cloud.payments.CoffeeType;

import java.math.BigDecimal;
import java.util.List;

/**
 * Plain data carried in and out of the {@link OrderWorkflow} and its activities.
 *
 * <p>All of these are simple immutable records so they serialise cleanly into
 * Temporal history. Workflow inputs, activity arguments, signal payloads and
 * query results must all be deterministically (de)serialisable — keeping them
 * as records of primitives/enums avoids accidental non-determinism.
 */
public final class OrderDtos {

	private OrderDtos() {
	}

	/** One line of the order, e.g. {@code 2× LATTE}. */
	public record OrderLine(CoffeeType coffeeType, int quantity) {
	}

	/** What the customer submits when placing the order. */
	public record OrderRequest(
			String orderId,
			String storeId,
			List<OrderLine> lines,
			String cardToken,
			String loyaltyCardId,
			String currency
	) {
	}

	/** Result of {@code validateAndPrice}: a priced, validated basket. */
	public record PricedOrder(
			String orderId,
			List<OrderLine> lines,
			BigDecimal total,
			String currency
	) {
	}

	/**
	 * Result of {@code reserveInventory}.
	 *
	 * @param reservationId handle used later to release the reservation (compensation)
	 * @param fullyReserved true when every line was reserved
	 * @param outOfStock    the lines that could not be reserved (empty when fully reserved)
	 */
	public record ReservationResult(
			String reservationId,
			boolean fullyReserved,
			List<OrderLine> outOfStock
	) {
	}

	/** A substitution the store can offer for an out-of-stock item. */
	public record SubstitutionOffer(
			CoffeeType outOfStock,
			CoffeeType substitute,
			BigDecimal priceDelta
	) {
	}

	/** The customer's answer to a {@link SubstitutionOffer} (delivered by signal). */
	public record SubstitutionDecision(boolean accepted) {
	}

	/** Command sent to the hw1 Payments API. The key makes the charge idempotent. */
	public record PaymentCommand(
			String storeId,
			BigDecimal amount,
			String currency,
			String cardToken,
			String loyaltyCardId,
			String idempotencyKey
	) {
	}

	/** Result of a successful capture. */
	public record PaymentResult(String paymentId, BigDecimal amount) {
	}

	/** Read-model returned by the {@code getOrder} query — what the app/UI shows. */
	public record OrderView(
			String orderId,
			OrderStatus status,
			String paymentId,
			String reservationId,
			boolean cancelRequested,
			SubstitutionOffer pendingSubstitution,
			String lastCustomerMessage
	) {
	}
}
