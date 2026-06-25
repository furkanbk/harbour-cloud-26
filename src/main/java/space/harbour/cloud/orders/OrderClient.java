package space.harbour.cloud.orders;

import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.serviceclient.WorkflowServiceStubs;
import space.harbour.cloud.orders.OrderDtos.OrderLine;
import space.harbour.cloud.orders.OrderDtos.OrderRequest;
import space.harbour.cloud.orders.OrderDtos.SubstitutionDecision;
import space.harbour.cloud.payments.CoffeeType;

import java.util.List;

/**
 * Tiny CLI to start an order and drive the external signals for the graded demo.
 *
 * <pre>{@code
 *   place   <orderId>            start the workflow (2x LATTE, 1x COLD_BREW)
 *   ready   <orderId>            barista marks the order ready
 *   collect <orderId>            customer collects
 *   cancel  <orderId>            customer cancels
 *   sub     <orderId> yes|no     answer a substitution offer
 *   status  <orderId>            query the current state
 * }</pre>
 *
 * The order id is reused as the Temporal workflow id, which gives us
 * start-level idempotency: re-running {@code place} with the same id attaches to
 * the existing run rather than creating a duplicate order.
 */
public final class OrderClient {

	private OrderClient() {
	}

	public static void main(String[] args) {
		if (args.length < 2) {
			System.err.println("usage: <place|ready|collect|cancel|sub|status> <orderId> [arg]");
			return;
		}
		String action = args[0];
		String orderId = args[1];

		WorkflowServiceStubs service = WorkflowServiceStubs.newLocalServiceStubs();
		WorkflowClient client = WorkflowClient.newInstance(service);

		switch (action) {
			case "place" -> {
				OrderWorkflow stub = client.newWorkflowStub(OrderWorkflow.class,
						WorkflowOptions.newBuilder()
								.setTaskQueue(OrderWorker.TASK_QUEUE)
								.setWorkflowId(orderId) // idempotent start
								.build());
				OrderRequest request = new OrderRequest(
						orderId,
						"store-london-01",
						List.of(new OrderLine(CoffeeType.LATTE, 2), new OrderLine(CoffeeType.COLD_BREW, 1)),
						"card-tok-saved",
						"loyalty-card-123",
						"EUR");
				WorkflowClient.start(stub::processOrder, request);
				System.out.println("Placed order " + orderId);
			}
			case "ready" -> signal(client, orderId).orderReady();
			case "collect" -> signal(client, orderId).customerCollected();
			case "cancel" -> signal(client, orderId).cancelOrder("customer requested");
			case "sub" -> {
				boolean accept = args.length > 2 && args[2].equalsIgnoreCase("yes");
				signal(client, orderId).submitSubstitutionDecision(new SubstitutionDecision(accept));
			}
			case "status" -> {
				OrderWorkflow stub = client.newWorkflowStub(OrderWorkflow.class, orderId);
				System.out.println(stub.getOrder());
			}
			default -> System.err.println("unknown action: " + action);
		}
	}

	private static OrderWorkflow signal(WorkflowClient client, String orderId) {
		// Stub bound to an existing run by workflow id — used to send signals.
		return client.newWorkflowStub(OrderWorkflow.class, orderId);
	}
}
