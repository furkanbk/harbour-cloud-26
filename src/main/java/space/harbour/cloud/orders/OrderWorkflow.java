package space.harbour.cloud.orders;

import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import space.harbour.cloud.orders.OrderDtos.OrderRequest;
import space.harbour.cloud.orders.OrderDtos.OrderView;
import space.harbour.cloud.orders.OrderDtos.SubstitutionDecision;

/**
 * The durable Order-Ahead workflow: one running instance per order, alive from
 * "placed" until "collected" / "cancelled" / "abandoned" (possibly 30+ minutes).
 *
 * <p><b>Workflow method</b> drives the happy path and compensations.
 * <b>Signals</b> are the external, asynchronous events the order reacts to
 * (barista, customer, store). <b>Queries</b> are read-only snapshots used by the
 * app/UI without disturbing the workflow.
 *
 * <p>The instance is the single source of truth for the order's state; Temporal
 * persists its progress so it survives worker restarts and deploys (F6).
 */
@WorkflowInterface
public interface OrderWorkflow {

	/** Entry point. Returns the terminal {@link OrderStatus}. */
	@WorkflowMethod
	OrderStatus processOrder(OrderRequest request);

	// ---- Signals: external events that arrive minutes after the call started ----

	/** Barista pressed "start" — used to detect a stalled queue. */
	@SignalMethod
	void baristaStarted();

	/** Barista marked every drink ready — moves the order to READY_FOR_PICKUP. */
	@SignalMethod
	void orderReady();

	/** Customer scanned/collected the order at the counter. */
	@SignalMethod
	void customerCollected();

	/** Customer cancels — behaviour differs before vs. after drinks are made. */
	@SignalMethod
	void cancelOrder(String reason);

	/** Customer's answer to a pending substitution offer (F3). */
	@SignalMethod
	void submitSubstitutionDecision(SubstitutionDecision decision);

	// ---- Queries: read-only, never mutate workflow state ----

	/** Current state snapshot for the app/UI. */
	@QueryMethod
	OrderView getOrder();

	/** Convenience query: just the status enum. */
	@QueryMethod
	OrderStatus getStatus();
}
