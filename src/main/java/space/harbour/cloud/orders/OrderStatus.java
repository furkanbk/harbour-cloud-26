package space.harbour.cloud.orders;

/**
 * The lifecycle states of a single order-ahead order.
 *
 * <p>This is the durable state machine the {@link OrderWorkflow} walks through.
 * Because the workflow instance is the single source of truth for "where this
 * order is", every transition here is replayed deterministically by Temporal
 * after a worker crash or deploy (see {@code docs/order-workflow.md}).
 *
 * <p>Terminal states: {@link #COMPLETED}, {@link #CANCELLED}, {@link #FAILED},
 * {@link #ABANDONED}.
 */
public enum OrderStatus {

	/** Workflow started, nothing validated yet. */
	PLACED,

	/** Checking known coffee types and that the store is open / priced. */
	VALIDATING,

	/** Reserving beans, milk and cups at the store. */
	RESERVING_INVENTORY,

	/** An item is out of stock; a substitution offer is pending the customer. */
	AWAITING_SUBSTITUTION,

	/** Charging the saved card via the hw1 Payments API. */
	PAYMENT_PENDING,

	/** Payment captured; inventory reserved. */
	PAID,

	/** Ticket handed to the barista queue; drinks are being made. */
	IN_PREPARATION,

	/** Barista marked the order ready; customer notified. */
	READY_FOR_PICKUP,

	/** Customer physically collected the drinks. */
	COLLECTED,

	/** Loyalty points being accrued via the hw1 Loyalty API. */
	ACCRUING_LOYALTY,

	// ---- terminal states ----

	/** Happy path complete: collected and loyalty accrued. */
	COMPLETED,

	/** Customer (or a deadline) cancelled before completion; refunded + released. */
	CANCELLED,

	/** Could not proceed (validation failed, payment permanently declined). */
	FAILED,

	/** Drinks were made but never collected before the pickup-expiry timer. */
	ABANDONED
}
